import { Global, Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { createBoundary, type Boundary } from '@shopflow/boundary';
import { createPinoLogger, PinoNestLogger } from '@shopflow/common';
import type { Logger } from 'pino';
import { BOUNDARY, PINO_LOGGER } from './tokens.js';

const DEFAULT_LOG_LEVEL = 'info';
const SERVICE_NAME = 'notification-gateway';

/**
 * ObservabilityModule owns the gateway's single pino logger and the
 * boundary built on it. It is global so any provider can inject BOUNDARY.
 */
@Global()
@Module({
  providers: [
    {
      provide: PINO_LOGGER,
      inject: [ConfigService],
      useFactory: (config: ConfigService): Logger =>
        createPinoLogger(
          SERVICE_NAME,
          config.get<string>('LOG_LEVEL') ?? DEFAULT_LOG_LEVEL,
        ),
    },
    {
      provide: BOUNDARY,
      inject: [PINO_LOGGER],
      useFactory: (logger: Logger): Boundary => createBoundary({ logger }),
    },
    {
      provide: PinoNestLogger,
      inject: [PINO_LOGGER],
      useFactory: (logger: Logger) => new PinoNestLogger(logger),
    },
  ],
  exports: [PINO_LOGGER, BOUNDARY, PinoNestLogger],
})
export class ObservabilityModule {}
