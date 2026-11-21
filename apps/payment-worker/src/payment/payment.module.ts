import { Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { InventoryReservedConsumer } from './inventory-reserved.consumer.js';
import { PaymentRepository } from './payment.repository.js';
import {
  readSimulatedPaymentConfig,
  SimulatedPayment,
} from './simulated-payment.js';

@Module({
  providers: [
    PaymentRepository,
    {
      provide: SimulatedPayment,
      inject: [ConfigService],
      useFactory: (config: ConfigService) =>
        new SimulatedPayment(
          readSimulatedPaymentConfig((key) => config.get<string>(key)),
        ),
    },
    InventoryReservedConsumer,
  ],
  exports: [InventoryReservedConsumer],
})
export class PaymentModule {}
