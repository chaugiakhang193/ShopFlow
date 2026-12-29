import {
  Inject,
  Injectable,
  type BeforeApplicationShutdown,
  type OnApplicationShutdown,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { Channel, ChannelModel, ConfirmChannel } from 'amqplib';
import { getContext, runWithContext, type Boundary } from '@shopflow/boundary';
import {
  InventoryReserved,
  OrderStatusChanged,
  type EventEnvelope,
  type InventoryReservedData,
  type OrderStatusChangedData,
} from '@shopflow/contracts';
import {
  assertTopology,
  closeRabbit,
  connectRabbit,
  consumeEvent,
  type StopConsumer,
  INVENTORY_RESERVED_QUEUE,
  onConnectionLoss,
  onPublisherBlocked,
  publishEvent,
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
 * connects, declares the topology, consumes inventory.reserved events,
 * publishes the settled order status, and closes channels and connection
 * again on shutdown. Each delivery runs inside a log context keyed by the
 * envelope id, the same id the inventory worker logged when it published
 * the event.
 */
@Injectable()
export class InventoryReservedConsumer
  implements BeforeApplicationShutdown, OnApplicationShutdown
{
  private stopConsumer: StopConsumer | undefined;
  private connection: ChannelModel | undefined;
  private channel: Channel | undefined;
  private publishChannel: ConfirmChannel | undefined;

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
    onPublisherBlocked(this.connection, this.logger);
    this.channel = await this.connection.createChannel();
    await assertTopology(this.channel);
    // Status publishes run on their own confirm channel, the same split
    // the inventory worker keeps between consuming and publishing.
    this.publishChannel = await this.connection.createConfirmChannel();
    const prefetch = readPrefetch(
      (key) => this.config.get<string>(key),
      'PAYMENT_PREFETCH',
    );
    this.stopConsumer = await consumeEvent(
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
      const outcome = await this.boundary.call(
        'payment.settle',
        { orderId, sku, quantity, status },
        () => this.repository.settle(orderId, sku, quantity, status),
        { summarize: (settled) => ({ outcome: settled.kind }) },
      );
      if (outcome.kind !== 'skipped' && outcome.userId !== null) {
        await this.notifyStatus(orderId, outcome.userId, status);
      }
    });
  }

  /**
   * notifyStatus publishes one order.status-changed event. The owner id
   * comes from the database, and a value outside the contract, such as an
   * empty string, produces no event. That failure is logged once here. A
   * failed publish is logged by boundary.call. Neither failure rejects
   * the delivery. The settlement is already committed.
   */
  private async notifyStatus(
    orderId: string,
    userId: string,
    status: OrderStatusChangedData['status'],
  ): Promise<void> {
    let event: EventEnvelope<'order.status-changed', OrderStatusChangedData>;
    try {
      event = OrderStatusChanged.envelope({ orderId, userId, status });
    } catch (error) {
      this.logger.error(
        { reqId: getContext()?.reqId, orderId, userId, err: error },
        'order status event invalid, not published',
      );
      return;
    }
    try {
      await this.boundary.call(
        'payment.publish-status',
        { orderId, eventId: event.id },
        () => this.publishStatus(event),
      );
    } catch {
      // boundary.call has already logged the failure with its stack.
    }
  }

  private publishStatus(
    envelope: EventEnvelope<'order.status-changed', OrderStatusChangedData>,
  ): Promise<void> {
    if (this.publishChannel === undefined) {
      throw new Error('InventoryReservedConsumer.settle ran before start');
    }
    return publishEvent(this.publishChannel, envelope);
  }

  async beforeApplicationShutdown(): Promise<void> {
    await this.stopConsumer?.();
  }

  async onApplicationShutdown(): Promise<void> {
    await this.stopConsumer?.();
    for (const channel of [this.channel, this.publishChannel]) {
      try {
        await channel?.close();
      } catch (error) {
        this.logger.warn({ err: error }, 'rabbit channel close failed');
      }
    }
    if (this.connection !== undefined) {
      await closeRabbit(this.connection);
    }
  }
}
