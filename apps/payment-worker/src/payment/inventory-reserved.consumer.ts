import { Inject, Injectable, type OnApplicationShutdown } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { Channel, ChannelModel } from 'amqplib';
import { runWithContext, type Boundary } from '@shopflow/boundary';
import {
  InventoryReserved,
  type EventEnvelope,
  type InventoryReservedData,
} from '@shopflow/contracts';
import {
  assertTopology,
  closeRabbit,
  connectRabbit,
  consumeEvent,
  INVENTORY_RESERVED_QUEUE,
  onConnectionLoss,
  readPrefetch,
  readRabbitOptions,
} from '@shopflow/messaging';
import type { Logger } from 'pino';
import { BOUNDARY, PINO_LOGGER } from '../observability/tokens.js';
import { PaymentRepository } from './payment.repository.js';
import {
  SimulatedPayment,
  SimulatedPaymentError,
} from './simulated-payment.js';

/**
 * InventoryReservedConsumer owns the worker's broker lifecycle. It
 * connects, declares the topology, consumes inventory.reserved events and
 * closes channel and connection again on shutdown. Each delivery runs
 * inside a log context keyed by the envelope id, the same id the
 * inventory worker logged when it published the event.
 */
@Injectable()
export class InventoryReservedConsumer implements OnApplicationShutdown {
  private connection: ChannelModel | undefined;
  private channel: Channel | undefined;

  constructor(
    private readonly repository: PaymentRepository,
    private readonly payment: SimulatedPayment,
    private readonly config: ConfigService,
    @Inject(PINO_LOGGER) private readonly logger: Logger,
    @Inject(BOUNDARY) private readonly boundary: Boundary,
  ) {}

  async start(): Promise<void> {
    const options = readRabbitOptions((key) =>
      this.config.getOrThrow<string>(key),
    );
    this.connection = await connectRabbit(options);
    onConnectionLoss(this.connection, this.logger, (code) =>
      process.exit(code),
    );
    this.channel = await this.connection.createChannel();
    await assertTopology(this.channel);
    const prefetch = readPrefetch(
      (key) => this.config.get<string>(key),
      'PAYMENT_PREFETCH',
    );
    await consumeEvent(
      this.channel,
      INVENTORY_RESERVED_QUEUE,
      InventoryReserved,
      (envelope) => this.settle(envelope),
      this.logger,
      { prefetch },
    );
  }

  private settle(
    envelope: EventEnvelope<'inventory.reserved', InventoryReservedData>,
  ): Promise<void> {
    const { orderId, sku, quantity } = envelope.data;
    return runWithContext({ reqId: envelope.id }, async () => {
      // The charge runs before the transaction opens. Holding the order
      // row's lock while the gateway call sleeps would pin one pool
      // connection per in-flight delivery for the whole delay.
      let declined = false;
      try {
        await this.boundary.call('payment.charge', { orderId }, () =>
          this.payment.charge(orderId),
        );
      } catch (error) {
        // A decline is an expected answer of the simulation, not a broken
        // delivery. The boundary already logged it in this delivery's
        // context, and the settlement below records it. Any other failure
        // keeps bubbling up and the messaging layer rejects the delivery.
        if (!(error instanceof SimulatedPaymentError)) {
          throw error;
        }
        declined = true;
      }

      const status = declined ? 'PAYMENT_FAILED' : 'CONFIRMED';
      await this.boundary.call(
        'payment.settle',
        { orderId, sku, quantity, status },
        () => this.repository.settle(orderId, sku, quantity, status),
        { summarize: (outcome) => ({ outcome: outcome.kind }) },
      );
    });
  }

  async onApplicationShutdown(): Promise<void> {
    // Closing the channel first stops new deliveries. A delivery whose
    // handler is still running has no ack yet. The broker returns it to the
    // queue for the next consumer once the channel closes.
    if (this.channel !== undefined) {
      await this.channel.close();
    }
    if (this.connection !== undefined) {
      await closeRabbit(this.connection);
    }
  }
}
