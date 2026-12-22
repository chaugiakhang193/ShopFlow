import type { ChannelModel, ConfirmChannel } from 'amqplib';
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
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
  ORDERS_EXCHANGE,
  ORDER_CREATED_QUEUE,
  onConnectionLoss,
  publishEvent,
  readRabbitOptions,
  type MessagingLogger,
} from '@shopflow/messaging';

const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

// Each test gets its own sink. Consumers registered by earlier tests stay
// bound to their exclusive queues until the channel closes, and their
// lines must not blur into another test's assertions.
function makeLogger() {
  const lines: Record<string, unknown>[] = [];
  const logger: MessagingLogger = {
    info: (obj, msg) => lines.push({ ...obj, msg }),
    warn: (obj, msg) => lines.push({ ...obj, msg }),
    error: (obj, msg) => lines.push({ ...obj, msg }),
  };
  return { lines, logger };
}

describe('messaging against the compose RabbitMQ', () => {
  let connection: ChannelModel;
  // One confirm channel drives asserts, consumes and publishes. The real
  // publisher runs its topology asserts on the confirm channel too.
  let channel: ConfirmChannel;

  beforeAll(async () => {
    // The suite talks to the same broker the compose stack runs with and
    // reads the same .env instead of duplicating connection settings.
    process.loadEnvFile('.env');
    connection = await connectRabbit(
      readRabbitOptions((key) => process.env[key]),
    );
    channel = await connection.createConfirmChannel();
    await assertTopology(channel);
  });

  afterAll(async () => {
    // Test events share the exchange with the real queue. Clearing it
    // keeps them from reaching a worker started later.
    await channel.purgeQueue(ORDER_CREATED_QUEUE);
    await closeRabbit(connection);
  });

  it('publishes an event and consumes the same envelope through a bound queue', async () => {
    const { lines, logger } = makeLogger();
    const queue = await channel.assertQueue('', { exclusive: true });
    await channel.bindQueue(queue.queue, ORDERS_EXCHANGE, OrderCreated.event);
    const received: EventEnvelope<'order.created', OrderCreatedData>[] = [];
    await consumeEvent(
      channel,
      queue.queue,
      OrderCreated,
      (envelope) => {
        received.push(envelope);
      },
      logger,
    );

    const data: OrderCreatedData = {
      orderId: randomUUID(),
      sku: 'MUG-01',
      quantity: 2,
    };
    await publishEvent(channel, OrderCreated.envelope(data));

    await vi.waitFor(() => expect(received).toHaveLength(1));
    expect(received[0]).toMatchObject({
      event: 'order.created',
      version: 1,
      data,
    });
    expect(received[0].id).toMatch(UUID_PATTERN);
    expect(Number.isNaN(Date.parse(received[0].occurredAt))).toBe(false);
    expect(
      lines.some((line) => line.msg === 'invalid event envelope dropped'),
    ).toBe(false);
  });

  it('stores a published event with its type and content type', async () => {
    const queue = await channel.assertQueue('', { exclusive: true });
    await channel.bindQueue(queue.queue, ORDERS_EXCHANGE, OrderCreated.event);

    await publishEvent(
      channel,
      OrderCreated.envelope({
        orderId: randomUUID(),
        sku: 'MUG-01',
        quantity: 1,
      }),
    );

    // get reads the message back with the AMQP properties publishEvent
    // sets. The nack test below covers the wait for the broker's answer.
    const fetched = await channel.get(queue.queue, { noAck: true });
    expect(fetched).not.toBe(false);
    if (fetched !== false) {
      expect(fetched.properties.type).toBe('order.created');
      expect(fetched.properties.contentType).toBe('application/json');
    }
  });

  it('resolves a concurrent publish when the broker nacks another message on the same channel', async () => {
    // x-max-length 0 with reject-publish makes the broker nack every
    // message routed to the sink queue instead of storing it. A message
    // routed to several queues is nacked when any one of them rejects it.
    // Each message below has its own routing key, bound to exactly one
    // queue.
    const sinkQueue = await channel.assertQueue('', {
      exclusive: true,
      arguments: { 'x-max-length': 0, 'x-overflow': 'reject-publish' },
    });
    const sinkKey = `order.nack-test.${randomUUID()}`;
    await channel.bindQueue(sinkQueue.queue, ORDERS_EXCHANGE, sinkKey);
    const goodQueue = await channel.assertQueue('', { exclusive: true });
    const goodKey = `order.confirm-test.${randomUUID()}`;
    await channel.bindQueue(goodQueue.queue, ORDERS_EXCHANGE, goodKey);

    // publishEvent routes by the envelope's event name. The test names
    // each event after the routing key it bound.
    const envelope = (event: string) => ({
      event,
      version: 1,
      id: randomUUID(),
      occurredAt: new Date().toISOString(),
      data: { orderId: randomUUID(), sku: 'MUG-01', quantity: 1 },
    });

    // Both messages must be unconfirmed at the same time. Neither promise
    // is awaited before the second publish call returns.
    const nacked = publishEvent(channel, envelope(sinkKey));
    const delivered = publishEvent(channel, envelope(goodKey));

    await expect(nacked).rejects.toThrow();
    await expect(delivered).resolves.toBeUndefined();

    const stored = await channel.get(goodQueue.queue, { noAck: true });
    expect(stored).not.toBe(false);

    await channel.unbindQueue(sinkQueue.queue, ORDERS_EXCHANGE, sinkKey);
    await channel.unbindQueue(goodQueue.queue, ORDERS_EXCHANGE, goodKey);
    await channel.deleteQueue(sinkQueue.queue);
    await channel.deleteQueue(goodQueue.queue);
  });

  it('drops payloads that break the contract and keeps consuming', async () => {
    const { lines, logger } = makeLogger();
    const queue = await channel.assertQueue('', { exclusive: true });
    await channel.bindQueue(queue.queue, ORDERS_EXCHANGE, OrderCreated.event);
    const received: EventEnvelope<'order.created', OrderCreatedData>[] = [];
    await consumeEvent(
      channel,
      queue.queue,
      OrderCreated,
      (envelope) => {
        received.push(envelope);
      },
      logger,
    );

    const notJsonId = 'broken-message-1';
    const brokenEnvelopeId = 'broken-message-2';
    channel.publish(
      ORDERS_EXCHANGE,
      OrderCreated.event,
      Buffer.from('this is not json', 'utf8'),
      {
        contentType: 'application/json',
        messageId: notJsonId,
        type: 'order.created',
      },
    );
    // JSON the parser accepts but the contract rejects. It carries no id,
    // no occurredAt and no data. parseEnvelope is what stands between
    // this and the handler.
    channel.publish(
      ORDERS_EXCHANGE,
      OrderCreated.event,
      Buffer.from(
        JSON.stringify({ event: 'order.created', version: 1 }),
        'utf8',
      ),
      {
        contentType: 'application/json',
        messageId: brokenEnvelopeId,
        type: 'order.created',
      },
    );

    const data: OrderCreatedData = {
      orderId: randomUUID(),
      sku: 'MUG-01',
      quantity: 3,
    };
    await publishEvent(channel, OrderCreated.envelope(data));

    await vi.waitFor(() => expect(received).toHaveLength(1));
    expect(received[0].data.orderId).toBe(data.orderId);

    const dropped = lines.filter(
      (line) => line.msg === 'invalid event envelope dropped',
    );
    expect(dropped).toHaveLength(2);
    expect(dropped[0]).toMatchObject({ messageId: notJsonId });
    expect((dropped[0].err as Error).name).toBe('SyntaxError');
    expect(dropped[1]).toMatchObject({ messageId: brokenEnvelopeId });
    expect((dropped[1].err as Error).name).toBe('ZodError');
  });

  it('does not report a normal close as connection loss', async () => {
    const { lines, logger } = makeLogger();
    const second = await connectRabbit(
      readRabbitOptions((key) => process.env[key]),
    );
    const exit = vi.fn();
    onConnectionLoss(second, logger, exit);

    await closeRabbit(second);
    await sleep(100);

    expect(exit).not.toHaveBeenCalled();
    expect(lines.some((line) => line.msg === 'rabbit connection lost')).toBe(
      false,
    );
  });

  it('returns an unacked delivery to the queue when the channel closes', async () => {
    const queue = await channel.assertQueue('', { exclusive: true });
    await channel.bindQueue(queue.queue, ORDERS_EXCHANGE, OrderCreated.event);
    const data: OrderCreatedData = {
      orderId: randomUUID(),
      sku: 'MUG-01',
      quantity: 1,
    };
    const envelope = OrderCreated.envelope(data);
    await publishEvent(channel, envelope);

    // The first consumer holds the delivery open until the test releases
    // it. Its channel is a plain one so the test can close it mid-handler.
    let release!: () => void;
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const started: string[] = [];
    const { lines, logger } = makeLogger();
    const first = await connection.createChannel();
    await consumeEvent(
      first,
      queue.queue,
      OrderCreated,
      async (received) => {
        started.push(received.id);
        await held;
      },
      logger,
    );
    await vi.waitFor(() => expect(started).toHaveLength(1));

    // Closing the channel takes the unacked delivery back. The handler
    // still finishes afterwards, and its late ack is skipped with a warn.
    await first.close();
    release();
    await vi.waitFor(() =>
      expect(
        lines.some((line) => line.msg === 'ack skipped, channel closed'),
      ).toBe(true),
    );

    const redeliveredFields: unknown[] = [];
    const redeliveredIds: string[] = [];
    const second = await connection.createChannel();
    await second.consume(
      queue.queue,
      (message) => {
        if (message === null) return;
        redeliveredFields.push(message.fields);
        const parsed = JSON.parse(message.content.toString('utf8')) as {
          id: string;
        };
        redeliveredIds.push(parsed.id);
        second.ack(message);
      },
      { noAck: false },
    );
    await vi.waitFor(() => expect(redeliveredIds).toHaveLength(1));
    expect(redeliveredIds[0]).toBe(envelope.id);
    expect(redeliveredFields[0]).toMatchObject({ redelivered: true });
    await second.close();
  });

  it('keeps a prefetch of 2 while five deliveries wait', async () => {
    const queue = await channel.assertQueue('', { exclusive: true });
    await channel.bindQueue(queue.queue, ORDERS_EXCHANGE, OrderCreated.event);
    for (let i = 0; i < 5; i++) {
      await publishEvent(
        channel,
        OrderCreated.envelope({
          orderId: randomUUID(),
          sku: 'MUG-01',
          quantity: 1,
        }),
      );
    }

    const gates: Array<() => void> = [];
    const started: string[] = [];
    const { logger } = makeLogger();
    await consumeEvent(
      channel,
      queue.queue,
      OrderCreated,
      async (received) => {
        started.push(received.id);
        await new Promise<void>((resolve) => {
          gates.push(resolve);
        });
      },
      logger,
      { prefetch: 2 },
    );

    // Two deliveries may be in flight at most. The remaining three stay in
    // the queue until an ack frees a slot.
    await vi.waitFor(() => expect(started).toHaveLength(2));
    await sleep(300);
    expect(started).toHaveLength(2);

    // Each release wave starts the next pair. The fifth delivery arrives
    // alone because only three were waiting.
    gates.splice(0).forEach((release) => release());
    await vi.waitFor(() => expect(started).toHaveLength(4));
    gates.splice(0).forEach((release) => release());
    await vi.waitFor(() => expect(started).toHaveLength(5));
    gates.splice(0).forEach((release) => release());

    await vi.waitFor(async () => {
      const reply = await channel.checkQueue(queue.queue);
      expect(reply.messageCount).toBe(0);
    });
    // Consumers of later tests on this channel must not inherit the cap.
    await channel.prefetch(0);
  });
  it('reports broker cancellation once when a queue is deleted', async () => {
    const queue = await channel.assertQueue('', { exclusive: true });
    const { lines, logger } = makeLogger();
    const exit = vi.fn();
    await consumeEvent(
      channel,
      queue.queue,
      OrderCreated,
      () => undefined,
      logger,
      { exit },
    );
    await channel.deleteQueue(queue.queue);
    await vi.waitFor(() => expect(exit).toHaveBeenCalledExactlyOnceWith(1));
    expect(
      lines.filter((line) => line.msg === 'rabbit consumer cancelled'),
    ).toHaveLength(1);
  });

  it('does not exit when the application cancels its consumer', async () => {
    const queue = await channel.assertQueue('', { exclusive: true });
    const { lines, logger } = makeLogger();
    const exit = vi.fn();
    const stop = await consumeEvent(
      channel,
      queue.queue,
      OrderCreated,
      () => undefined,
      logger,
      { exit },
    );
    await stop();
    expect((await channel.checkQueue(queue.queue)).consumerCount).toBe(0);
    expect(exit).not.toHaveBeenCalled();
    expect(lines).toHaveLength(0);
  });
});
