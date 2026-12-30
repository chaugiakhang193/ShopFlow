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

const CONFIRM_TIMEOUT_MS = 5_000;

/**
 * OrderEventPublisher owns the HTTP app's broker lifecycle. It publishes
 * order.created events on a confirm channel, connects again after the
 * broker went away, and closes the connection on shutdown. Reading orders
 * needs no broker, and the app keeps running without one.
 */
@Injectable()
export class OrderEventPublisher implements OnApplicationShutdown {
  private connection: RecoveringChannelModel | undefined;
  /** The open publish channel. It can close before its connection does. */
  private channel: ConfirmChannel | undefined;
  private connectionState: BrokerState = 'down';

  constructor(
    private readonly config: ConfigService,
    @Inject(PINO_LOGGER) private readonly logger: Logger,
  ) {}

  /**
   * Orders are accepted only while this is 'up'. An open connection without
   * a publish channel takes no events and counts as 'down'.
   */
  get brokerState(): BrokerState {
    return this.channel === undefined ? 'down' : this.connectionState;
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
        this.connectionState = state;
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
      if (this.channel === channel) {
        this.channel = undefined;
      }
      // The broker can close a channel alone, for example after a publish
      // to an exchange that was deleted. Closing the connection too starts
      // the recovery, which declares the topology again. setImmediate lets
      // amqplib finish with the channel first.
      setImmediate(() => {
        // Rejects when the connection is the one that closed first.
        connection.close().catch(() => undefined);
      });
    });
    // Stored before the topology is declared. The channel can close right
    // after the last answer, and the handler above has to find it then.
    this.channel = channel;
    await assertTopology(channel);
  }

  /**
   * publish rejects when no confirm arrives within five seconds. The first
   * publish of a connection can run into an alarm that RabbitMQ has not
   * reported to it, and the request would wait until the alarm ends. The
   * broker may still deliver the event then. An order can be stored just
   * before the block is reported. Its event is sent all the same, and
   * RabbitMQ takes it when the alarm ends.
   */
  async publish(
    envelope: EventEnvelope<'order.created', OrderCreatedData>,
  ): Promise<void> {
    if (this.channel === undefined || this.connectionState === 'down') {
      throw new Error('RabbitMQ is not available');
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    const expired = new Promise<never>((_, reject) => {
      timer = setTimeout(
        () => reject(new Error('RabbitMQ sent no confirm in time')),
        CONFIRM_TIMEOUT_MS,
      );
    });
    try {
      await Promise.race([publishEvent(this.channel, envelope), expired]);
    } finally {
      clearTimeout(timer);
    }
  }

  async onApplicationShutdown(): Promise<void> {
    await this.connection?.close();
  }
}
