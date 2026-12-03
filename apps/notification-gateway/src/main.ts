import { Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { NestFactory } from '@nestjs/core';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { PinoNestLogger } from '@shopflow/common';
import { AppModule } from './app.module.js';
import { OrderStatusConsumer } from './notification/order-status.consumer.js';

async function bootstrap(): Promise<void> {
  // bufferLogs holds the lines Nest writes while the module graph is built
  // and replays them through pino once useLogger runs.
  const app = await NestFactory.create<NestExpressApplication>(AppModule, {
    bufferLogs: true,
    bodyParser: false,
  });
  app.useLogger(app.get(PinoNestLogger));
  app.enableShutdownHooks();
  try {
    // init attaches the Socket.IO server; the consumer starts against it.
    // Without a broker the gateway cannot deliver anything. A failed boot
    // exits non-zero, and the supervisor decides when to retry.
    await app.init();
    await app.get(OrderStatusConsumer).start();
  } catch (error) {
    app.get(PinoNestLogger).error(error, 'notification-gateway boot failed');
    await app.close();
    process.exit(1);
  }
  // The Socket.IO server attaches to this HTTP server when the gateway
  // decorator carries no port of its own. GET / serves the demo page.
  const port = Number(
    app.get(ConfigService).getOrThrow<string>('NOTIFICATION_GATEWAY_PORT'),
  );
  await app.listen(port, '127.0.0.1');
  Logger.log(
    `notification-gateway listening on http://127.0.0.1:${port}`,
    'Bootstrap',
  );
}

await bootstrap();
