import { Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { NestFactory } from '@nestjs/core';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { AppModule } from './app.module.js';
import { configureHttp } from './http/configure-http.js';
import { PinoNestLogger } from './observability/pino-nest-logger.js';

async function bootstrap(): Promise<void> {
  // bufferLogs holds the lines Nest writes while the module graph is built
  // and replays them through pino once useLogger runs.
  const app = await NestFactory.create<NestExpressApplication>(AppModule, {
    bufferLogs: true,
    bodyParser: false,
  });
  app.useLogger(app.get(PinoNestLogger));
  app.enableShutdownHooks();
  configureHttp(app);

  const port = Number(
    app.get(ConfigService).getOrThrow<string>('ORDER_SERVICE_PORT'),
  );
  await app.listen(port, '127.0.0.1');
  Logger.log(
    `order-service listening on http://127.0.0.1:${port}`,
    'Bootstrap',
  );
}

await bootstrap();
