import { Module } from '@nestjs/common';
import { InventoryRepository } from './inventory.repository.js';
import { OrderCreatedConsumer } from './order-created.consumer.js';

@Module({
  providers: [InventoryRepository, OrderCreatedConsumer],
  exports: [OrderCreatedConsumer],
})
export class InventoryModule {}
