import { DataSource } from 'typeorm';
import { CreateOrders1794700000000 } from './migrations/1794700000000-create-orders.js';
import { readPostgresOptions } from './postgres-options.js';

/**
 * The migration CLI loads this file by path after the build, so the options
 * cannot come from ConfigService. process.env carries the same POSTGRES_*
 * variables the app reads, filled by `node --env-file=.env`.
 */
export const dataSource = new DataSource({
  ...readPostgresOptions((key) => {
    const value = process.env[key];
    if (value === undefined || value === '') {
      throw new Error(`${key} must be set to connect to Postgres`);
    }
    return value;
  }),
  entities: [],
  migrations: [CreateOrders1794700000000],
});
