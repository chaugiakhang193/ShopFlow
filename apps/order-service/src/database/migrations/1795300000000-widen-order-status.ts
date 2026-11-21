import type { MigrationInterface, QueryRunner } from 'typeorm';

export class WidenOrderStatus1795300000000 implements MigrationInterface {
  name = 'WidenOrderStatus1795300000000';

  async up(queryRunner: QueryRunner): Promise<void> {
    // The name is the one Postgres gave the inline CHECK in
    // CreateOrders1794700000000. Replacing it in place keeps every later
    // migration able to refer to it.
    await queryRunner.query(
      `ALTER TABLE orders DROP CONSTRAINT orders_status_check;`,
    );
    await queryRunner.query(`
            ALTER TABLE orders
            ADD CONSTRAINT orders_status_check
            CHECK (status IN ('PENDING', 'RESERVED', 'OUT_OF_STOCK', 'CONFIRMED', 'PAYMENT_FAILED'));
        `);
  }

  async down(queryRunner: QueryRunner): Promise<void> {
    // Restoring the narrower constraint only works while no order carries
    // RESERVED or OUT_OF_STOCK. The migration narrows the check back
    // without touching those rows.
    await queryRunner.query(
      `ALTER TABLE orders DROP CONSTRAINT orders_status_check;`,
    );
    await queryRunner.query(`
            ALTER TABLE orders
            ADD CONSTRAINT orders_status_check
            CHECK (status IN ('PENDING', 'CONFIRMED', 'PAYMENT_FAILED'));
        `);
  }
}
