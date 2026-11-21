import { Inject, Injectable, type OnApplicationShutdown } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { Channel, ChannelModel, ConfirmChannel } from 'amqplib';
import { runWithContext, type Boundary } from '@shopflow/boundary';
import {
  InventoryReserved,
  type EventEnvelope,
  type InventoryReservedData,
  type OrderCreatedData,
  OrderCreated,
} from '@shopflow/contracts';
import {
  assertTopology,
  closeRabbit,
  connectRabbit,
  consumeEvent,
  ORDER_CREATED_QUEUE,
  onConnectionLoss,
  publishEvent,
  readPrefetch,
  readRabbitOptions,
} from '@shopflow/messaging';
import type { Logger } from 'pino';
import { BOUNDARY, PINO_LOGGER } from '../observability/tokens.js';
import { InventoryRepository } from './inventory.repository.js';

/**
 * OrderCreatedConsumer owns the worker's broker lifecycle. It connects,
 * declares the topology, consumes order.created events, publishes an
 * inventory.reserved event for every committed reservation, and closes
 * channel and connection again on shutdown. Each delivery runs inside a
 * log context keyed by the envelope id, and a reserve line can be matched
 * with the publisher's event id by hand.
 */
@Injectable()
export class OrderCreatedConsumer implements OnApplicationShutdown {
  private connection: ChannelModel | undefined;
  private channel: Channel | undefined;
  private publishChannel: ConfirmChannel | undefined;

  constructor(
    private readonly repository: InventoryRepository,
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
    // Publishes run on their own confirm channel. A confirm for one
    // message and a delivery error on the consume channel have separate
    // error lifecycles, and one channel per job keeps them apart.
    this.publishChannel = await this.connection.createConfirmChannel();
    await assertTopology(this.channel);
    const prefetch = readPrefetch(
      (key) => this.config.get<string>(key),
      'INVENTORY_PREFETCH',
    );
    await consumeEvent(
      this.channel,
      ORDER_CREATED_QUEUE,
      OrderCreated,
      (envelope) => this.reserve(envelope),
      this.logger,
      { prefetch },
    );
  }

  private reserve(
    envelope: EventEnvelope<'order.created', OrderCreatedData>,
  ): Promise<void> {
    const { orderId, sku, quantity } = envelope.data;
    return runWithContext({ reqId: envelope.id }, async () => {
      const outcome = await this.boundary.call(
        'inventory.reserve',
        { orderId, sku, quantity },
        () => this.repository.reserve(orderId, sku, quantity),
        { summarize: (reserved) => ({ outcome: reserved.kind }) },
      );
      // The event leaves only after the transaction committed. A delivery
      // that comes back later finds the order no longer PENDING and skips.
      // The publish does not repeat.
      if (outcome.kind !== 'reserved') {
        return;
      }
      const event = InventoryReserved.envelope({ orderId, sku, quantity });
      await this.boundary.call(
        'inventory.publish-reserved',
        { orderId, eventId: event.id },
        () => this.publishReserved(event),
      );
    });
  }

  private publishReserved(
    envelope: EventEnvelope<'inventory.reserved', InventoryReservedData>,
  ): Promise<void> {
    if (this.publishChannel === undefined) {
      throw new Error('OrderCreatedConsumer.reserve ran before start');
    }
    return publishEvent(this.publishChannel, envelope);
  }

  async onApplicationShutdown(): Promise<void> {
    // Closing the channels first stops new deliveries and publishes. A
    // delivery whose handler is still running has no ack yet. The broker
    // returns it to the queue for the next consumer once the channel
    // closes.
    if (this.channel !== undefined) {
      await this.channel.close();
    }
    if (this.publishChannel !== undefined) {
      await this.publishChannel.close();
    }
    if (this.connection !== undefined) {
      await closeRabbit(this.connection);
    }
  }
}
