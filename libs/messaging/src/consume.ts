import type { Channel, ConsumeMessage } from 'amqplib';
import {
  parseEnvelope,
  type EventContract,
  type EventEnvelope,
} from '@shopflow/contracts';
import type { z } from 'zod';
import type { MessagingLogger } from './rabbit.js';

/**
 * consumeEvent registers a noAck consumer on one queue and hands every
 * message it validates to the handler. A payload that fails the contract
 * is logged once with the event name and message id and dropped. Under
 * noAck the broker already considers the delivery done, and there is
 * nothing to reject or requeue.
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
): Promise<string> {
  const reply = await channel.consume(
    queue,
    (message) => {
      if (message === null) {
        // A null delivery means the consumer was cancelled (queue deleted).
        return;
      }
      void run(message, contract, handler, logger);
    },
    { noAck: true },
  );
  return reply.consumerTag;
}

async function run<TEvent extends string, TSchema extends z.ZodType>(
  message: ConsumeMessage,
  contract: EventContract<TEvent, TSchema>,
  handler: (
    envelope: EventEnvelope<TEvent, z.output<TSchema>>,
  ) => void | Promise<void>,
  logger: MessagingLogger,
): Promise<void> {
  let envelope: EventEnvelope<TEvent, z.output<TSchema>>;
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
    return;
  }
  try {
    await handler(envelope);
  } catch {
    // A failure inside the handler crossed boundary.call's error line in the
    // message's own log context. The delivery is gone under noAck, and the
    // consumer stays alive for the next message.
  }
}
