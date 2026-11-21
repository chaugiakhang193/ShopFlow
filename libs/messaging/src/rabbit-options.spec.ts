import { rabbitUrl, readRabbitOptions } from './rabbit-options.js';

const BASE_VARS: Record<string, string> = {
  RABBITMQ_HOST: '127.0.0.1',
  RABBITMQ_PORT: '5674',
  RABBITMQ_USER: 'shopflow',
  RABBITMQ_PASSWORD: 'shopflow-dev',
};

const from = (vars: Record<string, string | undefined>) => (key: string) =>
  vars[key];

describe('readRabbitOptions', () => {
  it('maps the four RABBITMQ variables', () => {
    expect(readRabbitOptions(from(BASE_VARS))).toEqual({
      host: '127.0.0.1',
      port: 5674,
      username: 'shopflow',
      password: 'shopflow-dev',
    });
  });

  it('throws naming the variable when one is missing or empty', () => {
    for (const key of Object.keys(BASE_VARS)) {
      expect(() =>
        readRabbitOptions(from({ ...BASE_VARS, [key]: '' })),
      ).toThrow(`${key} must be set to connect to RabbitMQ`);
      expect(() =>
        readRabbitOptions(from({ ...BASE_VARS, [key]: undefined })),
      ).toThrow(`${key} must be set to connect to RabbitMQ`);
    }
  });

  it('refuses a host outside loopback', () => {
    expect(() =>
      readRabbitOptions(from({ ...BASE_VARS, RABBITMQ_HOST: '10.0.0.5' })),
    ).toThrow(/loopback/);
  });

  it('refuses a port that is not an integer from 1 to 65535', () => {
    expect(() =>
      readRabbitOptions(from({ ...BASE_VARS, RABBITMQ_PORT: 'not-a-port' })),
    ).toThrow(/RABBITMQ_PORT/);
    expect(() =>
      readRabbitOptions(from({ ...BASE_VARS, RABBITMQ_PORT: '70000' })),
    ).toThrow(/RABBITMQ_PORT/);
    expect(() =>
      readRabbitOptions(from({ ...BASE_VARS, RABBITMQ_PORT: '0' })),
    ).toThrow(/RABBITMQ_PORT/);
  });
});

describe('rabbitUrl', () => {
  it('percent-encodes the username and password', () => {
    const url = rabbitUrl({
      host: '127.0.0.1',
      port: 5674,
      username: 'sh@op',
      password: 'p@ss:word',
    });
    expect(url).toBe('amqp://sh%40op:p%40ss%3Aword@127.0.0.1:5674');
  });

  it('keeps plain credentials readable in the url', () => {
    const url = rabbitUrl({
      host: 'localhost',
      port: 5672,
      username: 'guest',
      password: 'guest',
    });
    expect(url).toBe('amqp://guest:guest@localhost:5672');
  });
});
