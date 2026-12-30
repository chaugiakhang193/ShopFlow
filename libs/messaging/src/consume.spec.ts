import type { Channel, ConsumeMessage } from 'amqplib';
import { OrderCreated } from '@shopflow/contracts';
import { randomUUID } from 'node:crypto';
import { consumeEvent } from './consume.js';

it('limits the wait for active deliveries to ten seconds', async () => {
  vi.useFakeTimers();
  let deliver!: (message: ConsumeMessage | null) => void;
  const channel = {
    consume: vi.fn(async (_queue: string, callback: typeof deliver) => {
      deliver = callback;
      return { consumerTag: 'test' };
    }),
    cancel: vi.fn(async () => undefined),
    ack: vi.fn(),
  };
  const exit = vi.fn();
  const logger = { info: vi.fn(), warn: vi.fn(), error: vi.fn() };
  let release!: () => void;
  const held = new Promise<void>((resolve) => {
    release = resolve;
  });
  try {
    const stop = await consumeEvent(
      channel as unknown as Channel,
      'test',
      OrderCreated,
      () => held,
      logger,
      { exit },
    );
    const envelope = OrderCreated.envelope({
      orderId: randomUUID(),
      sku: 'MUG-01',
      quantity: 1,
    });
    deliver({
      content: Buffer.from(JSON.stringify(envelope)),
      properties: {},
    } as ConsumeMessage);
    let finished = false;
    const stopping = stop().then(() => {
      finished = true;
    });
    // A queue deleted during the drain cancels the consumer from the broker side.
    deliver(null);
    expect(exit).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(9999);
    expect(finished).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    await stopping;
    expect(channel.cancel).toHaveBeenCalledExactlyOnceWith('test');
    expect(logger.warn).toHaveBeenCalledOnce();
    expect(channel.ack).not.toHaveBeenCalled();
    release();
    await vi.advanceTimersByTimeAsync(0);
    expect(channel.ack).toHaveBeenCalledOnce();
  } finally {
    release();
    vi.useRealTimers();
  }
});

it('limits the wait for the answer to its cancel to ten seconds', async () => {
  vi.useFakeTimers();
  const channel = {
    consume: vi.fn(async () => ({ consumerTag: 'test' })),
    // RabbitMQ sends no answer on a connection that it blocks.
    cancel: vi.fn(() => new Promise(() => undefined)),
  };
  const logger = { info: vi.fn(), warn: vi.fn(), error: vi.fn() };
  try {
    const stop = await consumeEvent(
      channel as unknown as Channel,
      'test',
      OrderCreated,
      () => undefined,
      logger,
    );
    let finished = false;
    void stop().then(() => {
      finished = true;
    });
    await vi.advanceTimersByTimeAsync(9999);
    expect(finished).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    expect(finished).toBe(true);
    expect(logger.warn).toHaveBeenCalledExactlyOnceWith(
      { queue: 'test', active: 0 },
      'rabbit consumer drain timed out',
    );
  } finally {
    vi.useRealTimers();
  }
});
