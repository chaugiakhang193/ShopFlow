import { Injectable } from '@nestjs/common';
import { DataSource } from 'typeorm';

/**
 * The outcome of one reservation attempt. skipped covers both a delivery
 * the worker has already handled (status moved on) and an order id that
 * does not exist. Both are logged through the boundary summary and need
 * no retry.
 */
export type ReserveOutcome =
  { kind: 'reserved' } | { kind: 'out-of-stock' } | { kind: 'skipped' };

@Injectable()
export class InventoryRepository {
  constructor(private readonly dataSource: DataSource) {}

  /**
   * reserve moves one PENDING order to RESERVED or OUT_OF_STOCK and takes
   * the stock in one Postgres transaction. The FOR UPDATE row lock keeps
   * two deliveries of the same order from acting at once. The second
   * transaction waits, then finds the status moved and skips. The
   * conditional UPDATE holds the stock row's lock while it runs and
   * re-checks available against the committed value. Two orders racing
   * for the same SKU cannot both take stock that is no longer there.
   */
  async reserve(
    orderId: string,
    sku: string,
    quantity: number,
  ): Promise<ReserveOutcome> {
    return this.dataSource.transaction('READ COMMITTED', async (manager) => {
      const locked: { id: string }[] = await manager.query(
        `SELECT id FROM orders WHERE id = $1 AND status = 'PENDING' FOR UPDATE`,
        [orderId],
      );
      if (locked.length === 0) {
        return { kind: 'skipped' };
      }

      // The UPDATE is wrapped in a SELECT because TypeORM's Postgres
      // runner returns [rows, rowCount] for UPDATE commands. Reading the
      // rows directly needs the CTE to turn them back into a plain
      // result set.
      const taken: { available: number }[] = await manager.query(
        `WITH taken_item AS (
             UPDATE stock_items SET available = available - $2
             WHERE sku = $1 AND available >= $2
             RETURNING available
         )
         SELECT available FROM taken_item;`,
        [sku, quantity],
      );
      if (taken.length === 0) {
        await manager.query(
          `UPDATE orders SET status = 'OUT_OF_STOCK' WHERE id = $1;`,
          [orderId],
        );
        return { kind: 'out-of-stock' };
      }

      await manager.query(
        `UPDATE orders SET status = 'RESERVED' WHERE id = $1;`,
        [orderId],
      );
      return { kind: 'reserved' };
    });
  }
}
