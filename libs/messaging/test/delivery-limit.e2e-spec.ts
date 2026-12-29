import type { ConfirmChannel, ChannelModel } from 'amqplib';
import { randomUUID } from 'node:crypto';
import { OrderCreated } from '@shopflow/contracts';
import {
  closeRabbit,
  connectRabbit,
  consumeEvent,
  readRabbitOptions,
  type MessagingLogger,
} from '@shopflow/messaging';

const noLog = () => undefined;

describe('the delivery limit of a quorum queue', () => {
  const queue = `delivery-limit-test.${randomUUID()}`;
  let connection: ChannelModel;
  let channel: ConfirmChannel;

  beforeAll(async () => {
    process.loadEnvFile('.env');
    connection = await connectRabbit(
      readRabbitOptions((key) => process.env[key]),
    );
    channel = await connection.createConfirmChannel();
    // The arguments of the worker queues.
    await channel.assertQueue(queue, {
      durable: true,
      arguments: { 'x-queue-type': 'quorum' },
    });
  });

  afterAll(async () => {
    await channel.deleteQueue(queue);
    await closeRabbit(connection);
  });

  it('warns before RabbitMQ drops a message that no consumer survives', async () => {
    const envelope = OrderCreated.envelope({
      orderId: randomUUID(),
      sku: 'MUG-01',
      quantity: 1,
    });
    channel.sendToQueue(queue, Buffer.from(JSON.stringify(envelope)), {
      messageId: envelope.id,
      type: envelope.event,
    });
    await channel.waitForConfirms();

    const warnings: Record<string, unknown>[] = [];
    const logger: MessagingLogger = {
      info: noLog,
      warn: (obj, msg) => {
        if (msg.startsWith('message keeps returning')) {
          warnings.push({ ...obj });
        }
      },
      error: noLog,
    };

    // Every round takes the message and closes the channel before the ack.
    // RabbitMQ counts it like the death of a worker.
    const deliveries = 21;
    for (let round = 0; round < deliveries; round++) {
      const worker = await connection.createChannel();
      await new Promise<void>((resolve, reject) => {
        consumeEvent(
          worker,
          queue,
          OrderCreated,
          () => {
            resolve();
            return new Promise<void>(noLog);
          },
          logger,
        ).catch(reject);
      });
      await worker.close();
    }

    expect(warnings.map((line) => line.deliveryCount)).toEqual([
      10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
    ]);
    expect(warnings[0]).toMatchObject({
      event: 'order.created',
      messageId: envelope.id,
      defaultLimit: 20,
    });
    await vi.waitFor(async () => {
      expect((await channel.checkQueue(queue)).messageCount).toBe(0);
    });
    expect(await channel.get(queue, { noAck: true })).toBe(false);
  }, 20_000);
});
