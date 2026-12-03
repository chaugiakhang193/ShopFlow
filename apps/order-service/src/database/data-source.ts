import { readPostgresOptions } from '@shopflow/common';
import { DataSource } from 'typeorm';
import { CreateOrders1794700000000 } from './migrations/1794700000000-create-orders.js';
import { WidenOrderStatus1795300000000 } from './migrations/1795300000000-widen-order-status.js';
import { AddOrderUser1795500000000 } from './migrations/1795500000000-add-order-user.js';

/**
 * The migration CLI loads this file by path after the build. The options
 * cannot come from ConfigService. process.env carries the same
 * POSTGRES_* variables the app reads, filled by `node --env-file=.env`.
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
  migrations: [
    CreateOrders1794700000000,
    WidenOrderStatus1795300000000,
    AddOrderUser1795500000000,
  ],
});
