import { Inject, Injectable, type OnApplicationShutdown } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type {
  ChannelModel,
  ConfirmChannel,
  RecoveringChannelModel,
} from 'amqplib';
import type { EventEnvelope, OrderCreatedData } from '@shopflow/contracts';
import {
  assertTopology,
  connectRabbitWithRecovery,
  publishEvent,
  readRabbitOptions,
  type BrokerState,
} from '@shopflow/messaging';
import type { Logger } from 'pino';
import { PINO_LOGGER } from '../observability/tokens.js';

/**
 * OrderEventPublisher owns the HTTP app's broker lifecycle. It publishes
 * order.created events on a confirm channel, connects again after the
 * broker went away, and closes the connection on shutdown. Reading orders
 * needs no broker, and the app keeps running without one.
 */
@Injectable()
export class OrderEventPublisher implements OnApplicationShutdown {
  private connection: RecoveringChannelModel | undefined;
  private channel: ConfirmChannel | undefined;
  private state: BrokerState = 'down';

  constructor(
    private readonly config: ConfigService,
    @Inject(PINO_LOGGER) private readonly logger: Logger,
  ) {}

  /** Orders are accepted only while this is 'up'. */
  get brokerState(): BrokerState {
    return this.state;
  }

  /**
   * start resolves after the first connection attempt. A broker that is
   * down does not fail the boot. A missing or invalid setting does.
   */
  async start(): Promise<void> {
    const options = readRabbitOptions((key) =>
      this.config.getOrThrow<string>(key),
    );
    this.connection = await connectRabbitWithRecovery(options, this.logger, {
      setup: (connection) => this.openChannel(connection),
      changed: (state) => {
        this.state = state;
      },
    });
  }

  /**
   * openChannel declares the topology before the first publish on a new
   * connection. An exchange with no bound queue would drop the message.
   */
  private async openChannel(connection: ChannelModel): Promise<void> {
    const channel = await connection.createConfirmChannel();
    channel.on('error', (error: Error) => {
      this.logger.warn({ err: error }, 'rabbit publish channel error');
    });
    channel.once('close', () => {
      // The broker can close a channel alone, for example after a publish
      // to an exchange that was deleted. Closing the connection too starts
      // the recovery, which declares the topology again. setImmediate lets
      // amqplib finish with the channel first.
      setImmediate(() => {
        // Rejects when the connection is the one that closed first.
        connection.close().catch(() => undefined);
      });
    });
    await assertTopology(channel);
    this.channel = channel;
  }

  async publish(
    envelope: EventEnvelope<'order.created', OrderCreatedData>,
  ): Promise<void> {
    if (this.channel === undefined || this.state !== 'up') {
      throw new Error('RabbitMQ is not available');
    }
    await publishEvent(this.channel, envelope);
  }

  async onApplicationShutdown(): Promise<void> {
    await this.connection?.close();
  }
}
