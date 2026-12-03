import { Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { JwtOptions } from '@shopflow/auth';
import { readJwtOptions } from '@shopflow/auth';
import { JWT_OPTIONS } from './auth-tokens.js';
import { DemoPageController } from './demo-page.controller.js';
import { OrderStatusConsumer } from './order-status.consumer.js';
import { OrderStatusGateway } from './order-status.gateway.js';

@Module({
  controllers: [DemoPageController],
  providers: [
    OrderStatusGateway,
    OrderStatusConsumer,
    {
      provide: JWT_OPTIONS,
      inject: [ConfigService],
      useFactory: (config: ConfigService): JwtOptions =>
        readJwtOptions((key) => config.getOrThrow<string>(key)),
    },
  ],
  exports: [OrderStatusConsumer, OrderStatusGateway],
})
export class NotificationModule {}
