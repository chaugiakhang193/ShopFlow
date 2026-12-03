import {
  Inject,
  Injectable,
  type BeforeApplicationShutdown,
  type OnApplicationShutdown,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { Channel, ChannelModel } from 'amqplib';
import type {
  EventEnvelope,
  OrderStatusChangedData,
} from '@shopflow/contracts';
import { OrderStatusChanged } from '@shopflow/contracts';
import {
  closeRabbit,
  connectRabbit,
  consumeEvent,
  onConnectionLoss,
  ORDERS_EXCHANGE,
  readPrefetch,
  readRabbitOptions,
} from '@shopflow/messaging';
import type { Logger } from 'pino';
import { PINO_LOGGER } from '../observability/tokens.js';
import { OrderStatusGateway } from './order-status.gateway.js';

/**
 * OrderStatusConsumer consumes order.status-changed events from a queue
 * that lives exactly as long as this gateway. The queue is exclusive and
 * auto-delete: the broker removes it when the connection closes, so a
 * gateway that is down simply has no queue, and no backlog can grow for
 * clients that are away.
 */
@Injectable()
export class OrderStatusConsumer
  implements BeforeApplicationShutdown, OnApplicationShutdown
{
  private connection: ChannelModel | undefined;
  private channel: Channel | undefined;

  constructor(
    private readonly gateway: OrderStatusGateway,
    private readonly config: ConfigService,
    @Inject(PINO_LOGGER) private readonly logger: Logger,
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
    await this.channel.assertExchange(ORDERS_EXCHANGE, 'topic', {
      durable: true,
    });
    // The server generates the queue name. An empty name is how a client
    // asks for one, and the reply carries it.
    const declared = await this.channel.assertQueue('', {
      exclusive: true,
      autoDelete: true,
    });
    await this.channel.bindQueue(
      declared.queue,
      ORDERS_EXCHANGE,
      OrderStatusChanged.event,
    );
    const prefetch = readPrefetch(
      (key) => this.config.get<string>(key),
      'NOTIFICATION_PREFETCH',
    );
    await consumeEvent(
      this.channel,
      declared.queue,
      OrderStatusChanged,
      (envelope) => this.onStatus(envelope),
      this.logger,
      { prefetch },
    );
    this.logger.info(
      { queue: declared.queue, prefetch },
      'gateway consuming order.status-changed events',
    );
  }

  private onStatus(
    envelope: EventEnvelope<'order.status-changed', OrderStatusChangedData>,
  ): void {
    // The emit is an in-memory call. Running it before any await keeps the
    // delivery order the queue handed over, and the messaging layer acks
    // the delivery when this returns, whether or not a client was in the
    // room to receive the payload.
    this.gateway.emitOrderStatus(envelope.data, envelope.occurredAt);
  }

  /**
   * beforeApplicationShutdown runs while the sockets are still open.
   * Closing the consume channel here stops new deliveries, and any
   * delivery without an ack goes back to a queue that dies with the
   * connection below. A delivery whose emit already ran has nothing left
   * to wait for.
   */
  async beforeApplicationShutdown(): Promise<void> {
    if (this.channel !== undefined) {
      await this.channel.close();
    }
  }

  async onApplicationShutdown(): Promise<void> {
    if (this.connection !== undefined) {
      await closeRabbit(this.connection);
    }
  }
}
