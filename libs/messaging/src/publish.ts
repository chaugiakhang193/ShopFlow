import type { ConfirmChannel } from 'amqplib';
import type { EventEnvelope } from '@shopflow/contracts';
import { ORDERS_EXCHANGE } from './topology.js';

/**
 * publishEvent sends one envelope on a confirm channel and resolves only
 * after the broker confirmed that message. The confirm callback of
 * ConfirmChannel.publish belongs to one message. A nack of an unrelated
 * message on the same channel does not fail this publish. The promise
 * rejects when the broker nacks the message or the channel dies before
 * the confirm, and the caller maps that rejection to its own failure
 * answer. The routing key is the event name. A later event only needs
 * its own binding.
 */
export function publishEvent<TEvent extends string, TData>(
  channel: ConfirmChannel,
  envelope: EventEnvelope<TEvent, TData>,
): Promise<void> {
  const payload = Buffer.from(JSON.stringify(envelope), 'utf8');
  return new Promise((resolve, reject) => {
    // A false return only says the write buffer is full. The confirm for
    // this message still arrives through the callback below.
    channel.publish(
      ORDERS_EXCHANGE,
      envelope.event,
      payload,
      {
        contentType: 'application/json',
        persistent: true,
        messageId: envelope.id,
        type: envelope.event,
      },
      (error) => {
        if (error === null) {
          resolve();
        } else {
          reject(error);
        }
      },
    );
  });
}
