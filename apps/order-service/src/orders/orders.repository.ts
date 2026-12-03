import { Injectable } from '@nestjs/common';
import { DataSource } from 'typeorm';

/**
 * The outcome of recording an order row. sku-not-found is a legitimate
 * business answer. A query failure throws instead of appearing here.
 */
export type RecordOutcome = { kind: 'recorded' } | { kind: 'sku-not-found' };

export interface OrderRow {
  id: string;
  sku: string;
  quantity: number;
  status: string;
}

@Injectable()
export class OrdersRepository {
  constructor(private readonly dataSource: DataSource) {}

  /**
   * recordPending stores one PENDING order without touching the stock.
   * The worker owns the stock from OrderCreated on. EXISTS against
   * stock_items answers the SKU question in the same statement that
   * writes the row, and an unknown SKU leaves no row behind and no second
   * query. The explicit CAST pins the type of the sku parameter. Postgres
   * would otherwise deduce the type twice, once for the inserted column
   * and once for the subquery, and refuse it as inconsistent.
   */
  async recordPending(
    orderId: string,
    sku: string,
    quantity: number,
    userId: string,
  ): Promise<RecordOutcome> {
    const inserted: { id: string }[] = await this.dataSource.query(
      `INSERT INTO orders (id, sku, quantity, user_id, status)
       SELECT $1, CAST($2 AS varchar), $3, $4, 'PENDING'
       WHERE EXISTS (
           SELECT 1 FROM stock_items WHERE sku = CAST($2 AS varchar)
       )
       RETURNING id;`,
      [orderId, sku, quantity, userId],
    );
    return inserted.length === 1
      ? { kind: 'recorded' }
      : { kind: 'sku-not-found' };
  }

  /**
   * find returns the order row, or undefined when the id is unknown or
   * belongs to another user. Filtering by user_id inside the query keeps
   * a foreign order indistinguishable from a missing one, so the response
   * is 404 either way. Rows with a NULL user_id predate ownership and no
   * token matches them.
   */
  async find(orderId: string, userId: string): Promise<OrderRow | undefined> {
    const rows: OrderRow[] = await this.dataSource.query(
      'SELECT id, sku, quantity, status FROM orders WHERE id = $1 AND user_id = $2;',
      [orderId, userId],
    );
    return rows[0];
  }
}
