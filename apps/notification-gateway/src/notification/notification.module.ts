import { Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { JwtOptions } from '@shopflow/auth';
import { readJwtOptions } from '@shopflow/auth';
import { JWT_OPTIONS } from './auth-tokens.js';
import { OrderStatusGateway } from './order-status.gateway.js';

@Module({
  providers: [
    OrderStatusGateway,
    {
      provide: JWT_OPTIONS,
      inject: [ConfigService],
      useFactory: (config: ConfigService): JwtOptions =>
        readJwtOptions((key) => config.getOrThrow<string>(key)),
    },
  ],
})
export class NotificationModule {}
