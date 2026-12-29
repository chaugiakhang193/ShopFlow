import {
  connect,
  type ChannelModel,
  type RecoveringChannelModel,
} from 'amqplib';
import { rabbitUrl, type RabbitOptions } from './rabbit-options.js';
import { onPublisherBlocked, type MessagingLogger } from './rabbit.js';

const FIRST_RETRY_DELAY_MS = 500;
const MAX_RETRY_DELAY_MS = 10_000;
const CONNECT_TIMEOUT_MS = 5_000;
const FIRST_ATTEMPT_WAIT_MS = 10_000;
const HEARTBEAT_SECONDS = 10;

/**
 * 'blocked' means that RabbitMQ is reachable and takes no messages. It
 * tells a connection at the first publish after the alarm started. The
 * state stays 'up' until then.
 */
export type BrokerState = 'up' | 'down' | 'blocked';

export interface RecoveryHandlers {
  /**
   * Runs on every new connection, before the state becomes 'up'. Channels
   * die with their connection. This is the place to open them again and to
   * declare the topology. A rejection counts as a failed attempt.
   */
  setup(connection: ChannelModel): Promise<void>;
  changed(state: BrokerState): void;
}

/**
 * connectRabbitWithRecovery keeps one connection to the broker alive. It
 * uses the recovery built into amqplib 2.2 and retries without a limit.
 * The delay between two attempts doubles up to ten seconds. The promise
 * resolves after the first attempt, whether it succeeded or not, or after
 * ten seconds. An app can start while the broker is down or does not
 * answer. close() on the returned connection also ends the retries.
 *
 * The heartbeat finds a broker that went silent without closing the
 * connection. With ten seconds, amqplib gives such a connection up after
 * about half a minute. The default of RabbitMQ takes about three minutes.
 */
export async function connectRabbitWithRecovery(
  options: RabbitOptions,
  logger: MessagingLogger,
  handlers: RecoveryHandlers,
): Promise<RecoveringChannelModel> {
  const connection = await connect(
    `${rabbitUrl(options)}?heartbeat=${HEARTBEAT_SECONDS}`,
    {
      timeout: CONNECT_TIMEOUT_MS,
      recovery: {
        initialDelay: FIRST_RETRY_DELAY_MS,
        maxDelay: MAX_RETRY_DELAY_MS,
        waitForConnect: false,
        setup: (opened: ChannelModel) => setUpConnection(opened, handlers),
      },
    },
  );

  connection.on('connect', () => {
    logger.info({}, 'rabbit connected');
    handlers.changed('up');
  });
  connection.on('disconnect', (error) => {
    logger.error({ err: error }, 'rabbit connection lost');
    handlers.changed('down');
  });
  connection.on('connect-failed', (error) => {
    logger.warn({ err: error }, 'rabbit connect failed, retrying');
  });
  onPublisherBlocked(connection, logger, (blocked) => {
    handlers.changed(blocked ? 'blocked' : 'up');
  });
  // An 'error' event without a listener would end the process. The
  // 'disconnect' that follows carries the same error.
  connection.on('error', () => undefined);

  await new Promise<void>((resolve) => {
    const timer = setTimeout(resolve, FIRST_ATTEMPT_WAIT_MS);
    const finish = () => {
      clearTimeout(timer);
      resolve();
    };
    connection.once('connect', finish);
    connection.once('connect-failed', finish);
  });
  return connection;
}

/**
 * setUpConnection runs the setup of the app and rejects when the
 * connection closed in the meantime. amqplib 2.2 listens to the events of
 * a new connection only after its setup has finished.
 */
async function setUpConnection(
  connection: ChannelModel,
  handlers: RecoveryHandlers,
): Promise<void> {
  let closed = false;
  connection.on('error', () => undefined);
  connection.once('close', () => {
    closed = true;
  });
  await handlers.setup(connection);
  if (closed) {
    throw new Error('rabbit connection closed during its setup');
  }
}
