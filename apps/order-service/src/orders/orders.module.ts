import { Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { OrdersController } from './orders.controller.js';
import { OrdersRepository } from './orders.repository.js';
import {
  readSimulatedPaymentConfig,
  SimulatedPayment,
} from './simulated-payment.js';
import { SimulatedNotification } from './simulated-notification.js';
import { OrdersService } from './orders.service.js';

@Module({
  controllers: [OrdersController],
  providers: [
    OrdersRepository,
    {
      provide: SimulatedPayment,
      inject: [ConfigService],
      useFactory: (config: ConfigService) =>
        new SimulatedPayment(
          readSimulatedPaymentConfig((key) => config.get<string>(key)),
        ),
    },
    SimulatedNotification,
    OrdersService,
  ],
})
export class OrdersModule {}
