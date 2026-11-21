import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { TypeOrmModule } from '@nestjs/typeorm';
import { readPostgresOptions } from '@shopflow/common';
import { ObservabilityModule } from './observability/observability.module.js';
import { PaymentModule } from './payment/payment.module.js';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true, envFilePath: '.env' }),
    ObservabilityModule,
    TypeOrmModule.forRootAsync({
      inject: [ConfigService],
      useFactory: (config: ConfigService) =>
        readPostgresOptions((key) => config.getOrThrow<string>(key)),
    }),
    PaymentModule,
  ],
})
export class AppModule {}
