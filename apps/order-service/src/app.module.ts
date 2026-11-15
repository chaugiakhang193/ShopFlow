import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { TypeOrmModule } from '@nestjs/typeorm';
import { readPostgresOptions } from './database/postgres-options.js';
import { HealthController } from './health/health.controller.js';
import { ObservabilityModule } from './observability/observability.module.js';
import { OrdersModule } from './orders/orders.module.js';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true, envFilePath: '.env' }),
    ObservabilityModule,
    TypeOrmModule.forRootAsync({
      inject: [ConfigService],
      useFactory: (config: ConfigService) =>
        readPostgresOptions((key) => config.getOrThrow<string>(key)),
    }),
    OrdersModule,
  ],
  controllers: [HealthController],
})
export class AppModule {}
