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
  type OrderCreatedData,
  type OrderStatusChangedData,
  OrderCreated,
} from '@shopflow/contracts';
import {
  assertTopology,
  closeRabbit,
  connectRabbit,
  consumeEvent,
  type StopConsumer,
  ORDER_CREATED_QUEUE,
  onConnectionLoss,
  onPublisherBlocked,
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
export class OrderCreatedConsumer
  implements BeforeApplicationShutdown, OnApplicationShutdown
{
  private stopConsumer: StopConsumer | undefined;
  private connection: ChannelModel | undefined;
  private channel: Channel | undefined;
  private publishChannel: ConfirmChannel | undefined;
  private statusChannel: ConfirmChannel | undefined;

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
    onPublisherBlocked(this.connection, this.logger);
    this.channel = await this.connection.createChannel();
    this.publishChannel = await this.connection.createConfirmChannel();
    // A closed status channel must leave the payment event publisher usable.
    const statusChannel = await this.connection.createConfirmChannel();
    this.statusChannel = statusChannel;
    statusChannel.on('error', (error: Error) => {
      this.logger.warn({ err: error }, 'inventory status channel error');
    });
    statusChannel.once('close', () => {
      this.statusChannel = undefined;
    });
    await assertTopology(this.channel);
    const prefetch = readPrefetch(
      (key) => this.config.get<string>(key),
      'INVENTORY_PREFETCH',
    );
    this.stopConsumer = await consumeEvent(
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
      // Both events leave only after the transaction committed. A delivery
      // that comes back later finds the order no longer PENDING and skips.
      // The publishes do not repeat. The status goes out first: a gateway
      // that joins mid-order then sees CONFIRMED never ahead of RESERVED.
      if (outcome.kind !== 'skipped' && outcome.userId !== null) {
        const status =
          outcome.kind === 'reserved'
            ? ('RESERVED' as const)
            : ('OUT_OF_STOCK' as const);
        await this.notifyStatus(orderId, outcome.userId, status);
      }
      if (outcome.kind === 'reserved') {
        const event = InventoryReserved.envelope({ orderId, sku, quantity });
        await this.boundary.call(
          'inventory.publish-reserved',
          { orderId, eventId: event.id },
          () => this.publishReserved(event),
        );
      }
    });
  }

  /**
   * notifyStatus publishes one order.status-changed event. The owner id
   * comes from the database, and a value outside the contract, such as an
   * empty string, produces no event. That failure is logged once here. A
   * failed publish is logged by boundary.call. Neither failure rejects
   * the delivery. The reservation is already committed, and
   * inventory.reserved still has to go out.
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
        'inventory.publish-status',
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
    if (this.statusChannel === undefined) {
      throw new Error('inventory status publish channel is unavailable');
    }
    return publishEvent(this.statusChannel, envelope);
  }

  private publishReserved(
    envelope: EventEnvelope<'inventory.reserved', InventoryReservedData>,
  ): Promise<void> {
    if (this.publishChannel === undefined) {
      throw new Error('OrderCreatedConsumer.reserve ran before start');
    }
    return publishEvent(this.publishChannel, envelope);
  }

  async beforeApplicationShutdown(): Promise<void> {
    await this.stopConsumer?.();
  }

  async onApplicationShutdown(): Promise<void> {
    await this.stopConsumer?.();
    for (const channel of [
      this.channel,
      this.statusChannel,
      this.publishChannel,
    ]) {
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
