import { Injectable } from '@nestjs/common';
import { DataSource } from 'typeorm';

/**
 * The outcome of a reservation attempt. The two rejections are legitimate
 * business answers; a query failure throws instead of appearing here.
 */
export type ReserveOutcome =
  | { kind: 'reserved' }
  | { kind: 'sku-not-found' }
  | { kind: 'insufficient-stock' };

/** The only statuses an order can reach after it was created as PENDING. */
export type FinalOrderStatus = 'CONFIRMED' | 'PAYMENT_FAILED';

@Injectable()
export class OrdersRepository {
  constructor(private readonly dataSource: DataSource) {}

  /**
   * reserve books one order and takes the stock in one Postgres transaction.
   * The SELECT FOR UPDATE holds the stock row's lock until the commit, so two
   * orders racing for the same SKU cannot both see enough stock.
   */
  async reserve(
    orderId: string,
    sku: string,
    quantity: number,
  ): Promise<ReserveOutcome> {
    return this.dataSource.transaction('READ COMMITTED', async (manager) => {
      const locked: { available: number }[] = await manager.query(
        'SELECT available FROM stock_items WHERE sku = $1 FOR UPDATE',
        [sku],
      );
      if (locked.length === 0) {
        return { kind: 'sku-not-found' };
      }
      if (locked[0].available < quantity) {
        return { kind: 'insufficient-stock' };
      }
      await manager.query(
        `INSERT INTO orders (id, sku, quantity, status)
             VALUES ($1, $2, $3, 'PENDING');`,
        [orderId, sku, quantity],
      );
      await manager.query(
        'UPDATE stock_items SET available = available - $2 WHERE sku = $1;',
        [sku, quantity],
      );
      return { kind: 'reserved' };
    });
  }

  /**
   * setStatus moves an order out of PENDING. The SELECT around the UPDATE
   * RETURNING makes the affected row readable through TypeORM; an empty
   * result means the order was not waiting in PENDING state.
   */
  async setStatus(orderId: string, status: FinalOrderStatus): Promise<void> {
    const updated: { id: string }[] = await this.dataSource.query(
      `WITH updated_order AS (
             UPDATE orders
             SET status = $2
             WHERE id = $1 AND status = 'PENDING'
             RETURNING id
         )
         SELECT id FROM updated_order;`,
      [orderId, status],
    );
    if (updated.length !== 1) {
      throw new Error(
        `order ${orderId} was not in PENDING state when setting status ${status}`,
      );
    }
  }
}
