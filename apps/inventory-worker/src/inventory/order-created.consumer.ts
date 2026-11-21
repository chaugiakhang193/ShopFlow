import { Inject, Injectable, type OnApplicationShutdown } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { Channel, ChannelModel } from 'amqplib';
import { runWithContext, type Boundary } from '@shopflow/boundary';
import {
  OrderCreated,
  type EventEnvelope,
  type OrderCreatedData,
} from '@shopflow/contracts';
import {
  assertTopology,
  closeRabbit,
  connectRabbit,
  consumeEvent,
  ORDER_CREATED_QUEUE,
  onConnectionLoss,
  readPrefetch,
  readRabbitOptions,
} from '@shopflow/messaging';
import type { Logger } from 'pino';
import { BOUNDARY, PINO_LOGGER } from '../observability/tokens.js';
import { InventoryRepository } from './inventory.repository.js';

/**
 * OrderCreatedConsumer owns the worker's broker lifecycle. It connects,
 * declares the topology, consumes order.created events and closes channel
 * and connection again on shutdown. Each delivery runs inside a log
 * context keyed by the envelope id, and a reserve line can be matched
 * with the publisher's event id by hand.
 */
@Injectable()
export class OrderCreatedConsumer implements OnApplicationShutdown {
  private connection: ChannelModel | undefined;
  private channel: Channel | undefined;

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
      await this.boundary.call(
        'inventory.reserve',
        { orderId, sku, quantity },
        () => this.repository.reserve(orderId, sku, quantity),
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
