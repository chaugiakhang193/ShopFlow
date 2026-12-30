import type { Channel, ConsumeMessage } from 'amqplib';
import {
  parseEnvelope,
  type EventContract,
  type EventEnvelope,
} from '@shopflow/contracts';
import type { z } from 'zod';
import type { MessagingLogger } from './rabbit.js';
import { warnOnRepeatedDelivery } from './delivery-limit.js';

export interface ConsumeOptions {
  /** Deliveries the broker may hand this consumer before one is acked. */
  prefetch?: number;
  exit?: (code: number) => void;
}

const DRAIN_TIMEOUT_MS = 10_000;

export type StopConsumer = () => Promise<void>;

/**
 * consumeEvent registers a consumer that acknowledges a delivery after
 * its handler resolves, under an optional prefetch ceiling. A payload
 * that fails the contract is logged once with the event name and message
 * id and rejected without requeue. A delivery whose handler throws is
 * rejected the same way. Its warn line carries only the event and the
 * message id, because boundary.call already logged the failure with its
 * stack in the message's log context. An ack or nack on a channel that
 * closed while the handler ran is skipped with a warning. The broker has
 * already returned the unacked delivery to the queue. The returned stop
 * function cancels the consumer and waits for active deliveries. It gives
 * up after ten seconds, and the caller closes its channels then. RabbitMQ
 * returns the deliveries that are still active to the queue.
 */
export async function consumeEvent<
  TEvent extends string,
  TSchema extends z.ZodType,
>(
  channel: Channel,
  queue: string,
  contract: EventContract<TEvent, TSchema>,
  handler: (
    envelope: EventEnvelope<TEvent, z.output<TSchema>>,
  ) => void | Promise<void>,
  logger: MessagingLogger,
  options: ConsumeOptions = {},
): Promise<StopConsumer> {
  if (options.prefetch !== undefined) {
    await channel.prefetch(options.prefetch);
  }
  const active = new Set<Promise<void>>();
  let cancelled = false;
  let stopping: Promise<void> | undefined;
  const exit = options.exit ?? ((code: number) => process.exit(code));
  const reply = await channel.consume(
    queue,
    (message) => {
      if (message === null) {
        if (!cancelled) {
          cancelled = true;
          logger.error({ queue }, 'rabbit consumer cancelled');
          exit(1);
        }
        return;
      }
      const delivery = run(channel, message, contract, handler, logger);
      active.add(delivery);
      void delivery.finally(() => active.delete(delivery));
    },
    // amqplib consumes in ack mode unless noAck says otherwise. Stating it
    // keeps the ack contract of this function visible at the call site.
    { noAck: false },
  );
  async function drain(): Promise<void> {
    cancelled = true;
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        cancelAndFinish(),
        new Promise<void>((resolve) => {
          timer = setTimeout(() => {
            logger.warn(
              { queue, active: active.size },
              'rabbit consumer drain timed out',
            );
            resolve();
          }, DRAIN_TIMEOUT_MS);
        }),
      ]);
    } finally {
      clearTimeout(timer);
    }
  }

  // RabbitMQ does not answer the cancel while it blocks the connection.
  // The limit in drain ends that wait too.
  async function cancelAndFinish(): Promise<void> {
    try {
      await channel.cancel(reply.consumerTag);
    } catch (error) {
      logger.warn({ queue, err: error }, 'rabbit consumer cancel failed');
    }
    await Promise.allSettled(active);
  }

  return () => (stopping ??= drain());
}

async function run<TEvent extends string, TSchema extends z.ZodType>(
  channel: Channel,
  message: ConsumeMessage,
  contract: EventContract<TEvent, TSchema>,
  handler: (
    envelope: EventEnvelope<TEvent, z.output<TSchema>>,
  ) => void | Promise<void>,
  logger: MessagingLogger,
): Promise<void> {
  let envelope: EventEnvelope<TEvent, z.output<TSchema>>;
  warnOnRepeatedDelivery(message, logger);
  try {
    envelope = parseEnvelope(
      JSON.parse(message.content.toString('utf8')),
      contract,
    );
  } catch (error) {
    // The event name and id come from the message properties, because the
    // payload itself is what failed validation.
    logger.error(
      {
        event: message.properties.type,
        messageId: message.properties.messageId,
        err: error,
      },
      'invalid event envelope dropped',
    );
    rejectDelivery(channel, message, logger);
    return;
  }
  try {
    await handler(envelope);
  } catch {
    logger.warn(
      { event: envelope.event, messageId: message.properties.messageId },
      'delivery rejected',
    );
    rejectDelivery(channel, message, logger);
    return;
  }
  confirmDelivery(channel, message, logger);
}

// amqplib throws IllegalOperationError synchronously from ack and nack on
// a channel that has closed. The broker has already returned every
// unacked delivery of that channel to the queue. A warning line is all
// the skip needs.
function confirmDelivery(
  channel: Channel,
  message: ConsumeMessage,
  logger: MessagingLogger,
): void {
  try {
    channel.ack(message);
  } catch {
    logger.warn(
      { messageId: message.properties.messageId },
      'ack skipped, channel closed',
    );
  }
}

function rejectDelivery(
  channel: Channel,
  message: ConsumeMessage,
  logger: MessagingLogger,
): void {
  try {
    channel.nack(message, false, false);
  } catch {
    logger.warn(
      { messageId: message.properties.messageId },
      'nack skipped, channel closed',
    );
  }
}
