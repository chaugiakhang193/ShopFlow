import { Injectable } from '@nestjs/common';
import { DataSource } from 'typeorm';

/**
 * The outcome of one settlement attempt. skipped covers a delivery the
 * worker has already handled (the order moved on) and an order id that
 * does not exist. Both are logged through the boundary summary and need
 * no retry. userId is the owner the order row stores, null for rows
 * written before orders carried an owner.
 */
export type SettleOutcome =
  | { kind: 'confirmed'; userId: string | null }
  | { kind: 'declined'; userId: string | null }
  | { kind: 'skipped' };

@Injectable()
export class PaymentRepository {
  constructor(private readonly dataSource: DataSource) {}

  /**
   * settle moves one RESERVED order to CONFIRMED or PAYMENT_FAILED. The
   * status condition on the UPDATE makes a redelivery harmless. A second
   * transaction finds no RESERVED row and updates nothing. A declined
   * charge returns the stock inside the same transaction. No reader sees
   * the PAYMENT_FAILED status without the returned stock.
   */
  async settle(
    orderId: string,
    sku: string,
    quantity: number,
    status: 'CONFIRMED' | 'PAYMENT_FAILED',
  ): Promise<SettleOutcome> {
    return this.dataSource.transaction('READ COMMITTED', async (manager) => {
      // The UPDATE is wrapped in a SELECT because TypeORM's Postgres
      // runner returns [rows, rowCount] for UPDATE commands. Reading the
      // rows directly needs the CTE to turn them back into a plain
      // result set.
      const updated: { id: string; user_id: string | null }[] =
        await manager.query(
          `WITH settled AS (
               UPDATE orders SET status = $2 WHERE id = $1 AND status = 'RESERVED' RETURNING id, user_id
           )
           SELECT id, user_id FROM settled;`,
          [orderId, status],
        );
      if (updated.length === 0) {
        return { kind: 'skipped' };
      }
      const userId = updated[0].user_id;
      if (status === 'PAYMENT_FAILED') {
        await manager.query(
          `UPDATE stock_items SET available = available + $2 WHERE sku = $1`,
          [sku, quantity],
        );
      }
      return {
        kind: status === 'CONFIRMED' ? 'confirmed' : 'declined',
        userId,
      };
    });
  }
}
