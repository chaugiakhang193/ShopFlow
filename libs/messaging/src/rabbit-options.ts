export interface RabbitOptions {
  host: string;
  port: number;
  username: string;
  password: string;
}

const LOOPBACK_HOSTS = new Set(['127.0.0.1', 'localhost']);

/**
 * readRabbitOptions turns the four RABBITMQ_* variables into connection
 * options and validates them at boot. A mistyped .env then stops the app
 * instead of failing the first publish. The host must be loopback. The
 * compose services bind to 127.0.0.1 only, and anything else would
 * quietly wait on a broker that is not reachable.
 */
export function readRabbitOptions(
  get: (key: string) => string | undefined,
): RabbitOptions {
  const host = required(get, 'RABBITMQ_HOST');
  if (!LOOPBACK_HOSTS.has(host)) {
    throw new Error(
      `RABBITMQ_HOST must be loopback (127.0.0.1 or localhost), got ${host}`,
    );
  }

  const rawPort = required(get, 'RABBITMQ_PORT');
  const port = Number(rawPort);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error(`RABBITMQ_PORT must be an integer from 1 to 65535`);
  }

  return {
    host,
    port,
    username: required(get, 'RABBITMQ_USER'),
    password: required(get, 'RABBITMQ_PASSWORD'),
  };
}

/**
 * rabbitUrl builds the amqp:// URL. User and password go through
 * encodeURIComponent. AMQP credentials can contain @ or :, and a raw one
 * would cut the URL apart.
 */
export function rabbitUrl(options: RabbitOptions): string {
  const username = encodeURIComponent(options.username);
  const password = encodeURIComponent(options.password);
  return `amqp://${username}:${password}@${options.host}:${options.port}`;
}

function required(
  get: (key: string) => string | undefined,
  key: string,
): string {
  const value = get(key);
  if (value === undefined || value === '') {
    throw new Error(`${key} must be set to connect to RabbitMQ`);
  }
  return value;
}
