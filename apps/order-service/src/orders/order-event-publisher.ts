import { Inject, Injectable, type OnApplicationShutdown } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { ChannelModel, ConfirmChannel } from 'amqplib';
import type { EventEnvelope, OrderCreatedData } from '@shopflow/contracts';
import {
  assertTopology,
  closeRabbit,
  connectRabbit,
  onConnectionLoss,
  publishEvent,
  readRabbitOptions,
} from '@shopflow/messaging';
import type { Logger } from 'pino';
import { PINO_LOGGER } from '../observability/tokens.js';

/**
 * OrderEventPublisher owns the HTTP app's broker lifecycle. It connects
 * and declares the topology at boot, publishes order.created events on a
 * confirm channel, and closes channel and connection again on shutdown.
 */
@Injectable()
export class OrderEventPublisher implements OnApplicationShutdown {
  private connection: ChannelModel | undefined;
  private channel: ConfirmChannel | undefined;

  constructor(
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
    this.channel = await this.connection.createConfirmChannel();
    await assertTopology(this.channel);
  }

  async publish(
    envelope: EventEnvelope<'order.created', OrderCreatedData>,
  ): Promise<void> {
    if (this.channel === undefined) {
      throw new Error('OrderEventPublisher.publish ran before start');
    }
    await publishEvent(this.channel, envelope);
  }

  async onApplicationShutdown(): Promise<void> {
    if (this.channel !== undefined) {
      await this.channel.close();
    }
    if (this.connection !== undefined) {
      await closeRabbit(this.connection);
    }
  }
}
