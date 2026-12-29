import { Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { JwtOptions } from '@shopflow/auth';
import { readJwtOptions } from '@shopflow/auth';
import { JWT_OPTIONS } from './auth-tokens.js';
import { OrderEventPublisher } from './order-event-publisher.js';
import { OrdersController } from './orders.controller.js';
import { OrdersRepository } from './orders.repository.js';
import { OrdersService } from './orders.service.js';
import { UserTokenGuard } from './user-token.guard.js';

@Module({
  controllers: [OrdersController],
  providers: [
    OrdersRepository,
    OrderEventPublisher,
    OrdersService,
    // The controller references UserTokenGuard by class. Listing it as a
    // provider keeps one instance and lets the unit spec resolve it.
    UserTokenGuard,
    {
      provide: JWT_OPTIONS,
      inject: [ConfigService],
      useFactory: (config: ConfigService): JwtOptions =>
        readJwtOptions((key) => config.getOrThrow<string>(key)),
    },
  ],
  // The health check reports the state of the broker connection.
  exports: [OrderEventPublisher],
})
export class OrdersModule {}
