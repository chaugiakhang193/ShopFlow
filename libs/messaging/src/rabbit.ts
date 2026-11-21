import { connect, type ChannelModel } from 'amqplib';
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
 * exactly once and hands the outcome to exit. A process that stays up
 * with a dead broker answers every request with failures, and exiting is
 * the honest answer to that. The supervisor restarts the app when the
 * broker returns.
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
