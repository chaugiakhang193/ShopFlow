import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { TypeOrmModule } from '@nestjs/typeorm';
import { readPostgresOptions } from '@shopflow/common';
import { InventoryModule } from './inventory/inventory.module.js';
import { ObservabilityModule } from './observability/observability.module.js';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true, envFilePath: '.env' }),
    ObservabilityModule,
    TypeOrmModule.forRootAsync({
      inject: [ConfigService],
      useFactory: (config: ConfigService) =>
        readPostgresOptions((key) => config.getOrThrow<string>(key)),
    }),
    InventoryModule,
  ],
})
export class AppModule {}
