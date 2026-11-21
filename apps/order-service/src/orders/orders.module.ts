import { Module } from '@nestjs/common';
import { OrderEventPublisher } from './order-event-publisher.js';
import { OrdersController } from './orders.controller.js';
import { OrdersRepository } from './orders.repository.js';
import { OrdersService } from './orders.service.js';

@Module({
  controllers: [OrdersController],
  providers: [OrdersRepository, OrderEventPublisher, OrdersService],
})
export class OrdersModule {}
