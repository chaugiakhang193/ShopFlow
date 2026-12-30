import { ConfigModule } from '@nestjs/config';
import type { DestinationStream } from 'pino';
import { createPinoLogger } from './pino-logger.js';
import { PinoNestLogger } from './pino-nest-logger.js';

const DEFAULT_LOG_LEVEL = 'info';

/**
 * createStartupLogger builds the logger that main.ts hands to NestFactory.
 * The logger exists before the first module, and a boot that waits for a
 * server or fails writes its lines at once, as JSON.
 *
 * The level comes from process.env because no ConfigService exists yet.
 * ConfigModule.forRoot runs when main.ts imports AppModule. It copies .env
 * into process.env, and envVariablesLoaded resolves after that.
 */
export async function createStartupLogger(
  service: string,
  destination?: DestinationStream,
): Promise<PinoNestLogger> {
  await ConfigModule.envVariablesLoaded;
  const level = process.env.LOG_LEVEL ?? DEFAULT_LOG_LEVEL;
  return new PinoNestLogger(createPinoLogger(service, level, destination));
}
