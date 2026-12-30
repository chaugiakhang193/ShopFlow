import { connect, type Channel, type ChannelModel } from 'amqplib';
import type { EventEmitter } from 'node:events';
import { rabbitUrl, type RabbitOptions } from './rabbit-options.js';

/**
 * MessagingLogger is the slice of the pino interface the messaging helpers
 * need. The app passes its own logger. Every broker line then lands in
 * the same JSON stream as the rest of the service.
 */
export interface MessagingLogger {
  info(obj: object, msg: string): void;
  warn(obj: object, msg: string): void;
  error(obj: object, msg: string): void;
}

export async function connectRabbit(
  options: RabbitOptions,
): Promise<ChannelModel> {
  return connect(rabbitUrl(options));
}

// closing marks connections the app is shutting down on purpose. Their
// 'close' event then does not count as a connection loss.
const closing = new WeakSet<ChannelModel>();

// blocked holds the connections that RabbitMQ blocks at the moment.
const blocked = new WeakSet<EventEmitter>();

/**
 * closeChannels closes the channels one after the other and waits for each
 * answer. The last acks of a channel have reached RabbitMQ then. RabbitMQ
 * answers no request on a connection that it blocks. The wait ends when a
 * block starts, and the channels that are left close with the connection.
 * The connection has to be known to onPublisherBlocked.
 */
export async function closeChannels(
  connection: ChannelModel,
  channels: (Channel | undefined)[],
  logger: MessagingLogger,
): Promise<void> {
  const blockStarted = new Promise<void>((resolve) => {
    connection.once('blocked', () => resolve());
  });
  for (const channel of channels) {
    if (blocked.has(connection)) {
      return;
    }
    try {
      await Promise.race([channel?.close(), blockStarted]);
    } catch (error) {
      logger.warn({ err: error }, 'rabbit channel close failed');
    }
  }
}

/**
 * closeRabbit closes a connection on purpose. amqplib 2.2 waits for the
 * answer of the broker, except on a blocked connection. RabbitMQ would not
 * answer there before the block ends.
 */
export async function closeRabbit(connection: ChannelModel): Promise<void> {
  closing.add(connection);
  await connection.close();
}

/**
 * onConnectionLoss logs the first error or abnormal close of a connection
 * exactly once and hands the outcome to exit. The workers and the gateway
 * have nothing to do without a broker. The supervisor restarts them when
 * the broker returns.
 */
export function onConnectionLoss(
  connection: ChannelModel,
  logger: MessagingLogger,
  exit: (code: number) => void,
): void {
  let reported = false;
  const lost = (error?: Error): void => {
    if (reported || closing.has(connection)) {
      return;
    }
    reported = true;
    logger.error({ err: error }, 'rabbit connection lost');
    exit(1);
  };
  connection.on('error', (error) => lost(error));
  connection.on('close', (error?: Error) => lost(error));
}

/**
 * onPublisherBlocked logs when RabbitMQ stops reading from this connection
 * and when it reads again. RabbitMQ does that to connections that publish
 * while its node is low on memory or disk space. A publish waits for its
 * confirm the whole time. changed receives true at the start of the block
 * and false at its end. A connection that breaks while it is blocked
 * reports no end.
 */
export function onPublisherBlocked(
  connection: EventEmitter,
  logger: MessagingLogger,
  changed?: (blocked: boolean) => void,
): void {
  connection.on('blocked', (reason: string) => {
    blocked.add(connection);
    logger.warn({ reason }, 'rabbit blocked publishing');
    changed?.(true);
  });
  connection.on('unblocked', () => {
    blocked.delete(connection);
    logger.warn({}, 'rabbit unblocked publishing');
    changed?.(false);
  });
  // A connection with recovery stays the same object after it broke, and
  // its next connection starts without a block.
  connection.on('disconnect', () => blocked.delete(connection));
}
