import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { createStartupLogger } from '@shopflow/common';
import { AppModule } from './app.module.js';
import { OrderCreatedConsumer } from './inventory/order-created.consumer.js';

async function bootstrap(): Promise<void> {
  const logger = await createStartupLogger('inventory-worker');
  const app = await NestFactory.createApplicationContext(AppModule, {
    logger,
  });
  app.enableShutdownHooks();
  try {
    await app.get(OrderCreatedConsumer).start();
  } catch (error) {
    // The worker has nothing to do without a broker connection. A failed
    // boot exits non-zero, and the supervisor decides when to retry.
    logger.error(error, 'inventory-worker boot failed');
    await app.close();
    process.exit(1);
  }
  Logger.log('inventory-worker consuming order.created events', 'Bootstrap');
}

await bootstrap();
