import type { ConsumeMessage } from 'amqplib';
import type { MessagingLogger } from './rabbit.js';

/**
 * A quorum queue drops a message that came back more often than this, or
 * moves it to the dead letter exchange if one is set. This is the default
 * since RabbitMQ 4.0, and a policy can change it.
 */
export const DEFAULT_DELIVERY_LIMIT = 20;

const WARN_FROM_DELIVERY_COUNT = 10;

/**
 * warnOnRepeatedDelivery logs a message that keeps coming back because its
 * consumer dies or loses the connection before the ack. RabbitMQ counts
 * those returns in the x-delivery-count header and writes nothing when it
 * drops the message. This line is the only trace in the logs of the app.
 */
export function warnOnRepeatedDelivery(
  message: ConsumeMessage,
  logger: MessagingLogger,
): void {
  const deliveryCount: unknown =
    message.properties.headers?.['x-delivery-count'];
  if (
    typeof deliveryCount !== 'number' ||
    deliveryCount < WARN_FROM_DELIVERY_COUNT
  ) {
    return;
  }
  logger.warn(
    {
      event: message.properties.type,
      messageId: message.properties.messageId,
      deliveryCount,
      defaultLimit: DEFAULT_DELIVERY_LIMIT,
    },
    'message keeps returning to the queue and is close to the delivery limit',
  );
}
