import { connect, type ChannelModel } from 'amqplib';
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
    logger.warn({ reason }, 'rabbit blocked publishing');
    changed?.(true);
  });
  connection.on('unblocked', () => {
    logger.warn({}, 'rabbit unblocked publishing');
    changed?.(false);
  });
}
