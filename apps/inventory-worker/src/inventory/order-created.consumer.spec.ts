import { ConfigService } from '@nestjs/config';
import type { ChannelModel, ConfirmChannel, ConsumeMessage } from 'amqplib';
import { createBoundary } from '@shopflow/boundary';
import { createPinoLogger } from '@shopflow/common';
import {
  InventoryReserved,
  OrderCreated,
  OrderStatusChanged,
} from '@shopflow/contracts';
import * as messaging from '@shopflow/messaging';
import { randomUUID } from 'node:crypto';
import { EventEmitter } from 'node:events';
import { DataSource } from 'typeorm';
import { InventoryRepository } from './inventory.repository.js';
import { OrderCreatedConsumer } from './order-created.consumer.js';

function makePublisher(statusFault: 'nack' | 'close', routes: string[]) {
  let open = true;
  const channel = new EventEmitter();
  const close = vi.fn(async () => {
    if (!open) throw new Error('channel already closed');
    open = false;
    channel.emit('close');
  });
  const publish = vi.fn<ConfirmChannel['publish']>(
    (_exchange, routingKey, _content, _options, confirm) => {
      if (!open) throw new Error('Channel closed');
      routes.push(routingKey);
      if (routingKey === OrderStatusChanged.event) {
        const error = new Error('status confirm failed');
        if (statusFault === 'close') {
          open = false;
          try {
            channel.emit('error', error);
          } finally {
            channel.emit('close');
          }
        }
        confirm?.(error, {});
      } else {
        confirm?.(null, {});
      }
      return true;
    },
  );
  return Object.assign(channel, { close, publish });
}

describe('OrderCreatedConsumer notification failures', () => {
  afterEach(() => vi.restoreAllMocks());

  it.each(['nack', 'close'] as const)(
    'publishes inventory.reserved and acks after a status %s',
    async (statusFault) => {
      let deliver!: (message: ConsumeMessage) => void;
      const channel = {
        assertExchange: vi.fn(),
        assertQueue: vi.fn(),
        bindQueue: vi.fn(),
        prefetch: vi.fn(),
        consume: vi.fn(async (_queue: string, handler: typeof deliver) => {
          deliver = handler;
          return { consumerTag: 'inventory' };
        }),
        cancel: vi.fn(),
        ack: vi.fn(),
        nack: vi.fn(),
        close: vi.fn(),
      };
      const routes: string[] = [];
      const reservedPublisher = makePublisher(statusFault, routes);
      const statusPublisher = makePublisher(statusFault, routes);
      const connection = Object.assign(new EventEmitter(), {
        createChannel: vi.fn().mockResolvedValue(channel),
        createConfirmChannel: vi
          .fn()
          .mockResolvedValueOnce(reservedPublisher)
          .mockResolvedValueOnce(statusPublisher),
        close: vi.fn(),
      });
      vi.spyOn(messaging, 'connectRabbit').mockResolvedValue(
        connection as unknown as ChannelModel,
      );

      const logger = createPinoLogger('inventory-worker', 'silent');
      const repository = new InventoryRepository(
        new DataSource({ type: 'postgres' }),
      );
      vi.spyOn(repository, 'reserve').mockResolvedValue({
        kind: 'reserved',
        userId: 'alice',
      });
      const consumer = new OrderCreatedConsumer(
        repository,
        new ConfigService({
          RABBITMQ_HOST: '127.0.0.1',
          RABBITMQ_PORT: '5672',
          RABBITMQ_USER: 'test',
          RABBITMQ_PASSWORD: 'test',
        }),
        logger,
        createBoundary({ logger }),
      );
      const order = OrderCreated.envelope({
        orderId: randomUUID(),
        sku: 'MUG-01',
        quantity: 1,
      });
      const message = {
        content: Buffer.from(JSON.stringify(order)),
        properties: { messageId: order.id },
      } as ConsumeMessage;

      await consumer.start();
      deliver(message);
      await vi.waitFor(() =>
        expect(
          channel.ack.mock.calls.length + channel.nack.mock.calls.length,
        ).toBe(1),
      );

      expect(channel.ack).toHaveBeenCalledWith(message);
      expect(channel.nack).not.toHaveBeenCalled();
      expect(routes).toEqual([
        OrderStatusChanged.event,
        InventoryReserved.event,
      ]);

      await consumer.onApplicationShutdown();
      expect(reservedPublisher.close).toHaveBeenCalledOnce();
      expect(statusPublisher.close).toHaveBeenCalledTimes(
        statusFault === 'close' ? 0 : 1,
      );
      expect(connection.close).toHaveBeenCalledOnce();
    },
  );
});
