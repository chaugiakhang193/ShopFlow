import { ServiceUnavailableException } from '@nestjs/common';
import { createBoundary, type BoundaryLogger } from '@shopflow/boundary';
import { DataSource } from 'typeorm';
import { HealthController } from './health.controller.js';

function setup(query: () => Promise<unknown>) {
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
    });
    expect(errors).toHaveLength(0);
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
