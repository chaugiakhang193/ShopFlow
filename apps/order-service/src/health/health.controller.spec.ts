import { ServiceUnavailableException } from '@nestjs/common';
import { createBoundary, type BoundaryLogger } from '@shopflow/boundary';
import type { BrokerState } from '@shopflow/messaging';
import { DataSource } from 'typeorm';
import type { OrderEventPublisher } from '../orders/order-event-publisher.js';
import { HealthController } from './health.controller.js';

function setup(query: () => Promise<unknown>, brokerState: BrokerState = 'up') {
  const errors: object[] = [];
  const logger: BoundaryLogger = {
    debug: () => {},
    info: () => {},
    warn: () => {},
    error: (obj) => errors.push(obj),
  };
  const dataSource = { query } as unknown as DataSource;
  const controller = new HealthController(
    dataSource,
    { brokerState } as OrderEventPublisher,
    createBoundary({ logger }),
  );
  return { controller, errors };
}

describe('HealthController', () => {
  it('reports the database as up when SELECT 1 succeeds', async () => {
    const { controller, errors } = setup(() =>
      Promise.resolve([{ '?column?': 1 }]),
    );

    await expect(controller.check()).resolves.toEqual({
      status: 'ok',
      database: 'up',
      broker: 'up',
    });
    expect(errors).toHaveLength(0);
  });

  it('reports degraded without failing when only the broker is down', async () => {
    const { controller } = setup(() => Promise.resolve([]), 'down');

    await expect(controller.check()).resolves.toEqual({
      status: 'degraded',
      database: 'up',
      broker: 'down',
    });
  });

  it('answers 503 and logs the failure once when the query fails', async () => {
    const { controller, errors } = setup(() =>
      Promise.reject(new Error('connection refused')),
    );

    await expect(controller.check()).rejects.toBeInstanceOf(
      ServiceUnavailableException,
    );
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ op: 'postgres.ping', phase: 'error' });
  });
});
