import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { PinoNestLogger } from '@shopflow/common';
import { AppModule } from './app.module.js';
import { InventoryReservedConsumer } from './payment/inventory-reserved.consumer.js';

async function bootstrap(): Promise<void> {
  // bufferLogs holds the lines Nest writes while the module graph is built
  // and replays them through pino once useLogger runs.
  const app = await NestFactory.createApplicationContext(AppModule, {
    bufferLogs: true,
  });
  app.useLogger(app.get(PinoNestLogger));
  app.enableShutdownHooks();
  try {
    await app.get(InventoryReservedConsumer).start();
  } catch (error) {
    // The worker has nothing to do without a broker connection. A failed
    // boot exits non-zero, and the supervisor decides when to retry.
    app.get(PinoNestLogger).error(error, 'payment-worker boot failed');
    await app.close();
    process.exit(1);
  }
  Logger.log('payment-worker consuming inventory.reserved events', 'Bootstrap');
}

await bootstrap();
