import type { MigrationInterface, QueryRunner } from 'typeorm';

export class AddOrderUser1795500000000 implements MigrationInterface {
  name = 'AddOrderUser1795500000000';

  async up(queryRunner: QueryRunner): Promise<void> {
    // Nullable without a default: orders written before user identities
    // existed keep reading, and every new insert fills the column.
    await queryRunner.query(
      `ALTER TABLE orders ADD COLUMN user_id varchar(64) NULL;`,
    );
  }

  async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`ALTER TABLE orders DROP COLUMN user_id;`);
  }
}
