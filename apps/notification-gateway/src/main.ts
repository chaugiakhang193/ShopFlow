import { Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { NestFactory } from '@nestjs/core';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { PinoNestLogger } from '@shopflow/common';
import { AppModule } from './app.module.js';

async function bootstrap(): Promise<void> {
  // bufferLogs holds the lines Nest writes while the module graph is built
  // and replays them through pino once useLogger runs.
  const app = await NestFactory.create<NestExpressApplication>(AppModule, {
    bufferLogs: true,
    bodyParser: false,
  });
  app.useLogger(app.get(PinoNestLogger));
  app.enableShutdownHooks();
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
