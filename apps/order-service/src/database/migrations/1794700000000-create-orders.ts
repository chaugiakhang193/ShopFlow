import type { MigrationInterface, QueryRunner } from 'typeorm';

export class CreateOrders1794700000000 implements MigrationInterface {
  name = 'CreateOrders1794700000000';

  async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
            CREATE TABLE stock_items (
                sku varchar(32) PRIMARY KEY,
                available integer NOT NULL CHECK (available >= 0)
            );
        `);
    await queryRunner.query(`
            CREATE TABLE orders (
                id uuid PRIMARY KEY,
                sku varchar(32) NOT NULL REFERENCES stock_items (sku),
                quantity integer NOT NULL CHECK (quantity BETWEEN 1 AND 100),
                status varchar(16) NOT NULL CHECK (status IN ('PENDING', 'CONFIRMED', 'PAYMENT_FAILED')),
                created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
        `);
    await queryRunner.query(
      `INSERT INTO stock_items (sku, available) VALUES ('MUG-01', 10);`,
    );
  }

  async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`DROP TABLE orders;`);
    await queryRunner.query(`DROP TABLE stock_items;`);
  }
}
