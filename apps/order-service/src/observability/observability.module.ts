import { Global, Module } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { createBoundary, type Boundary } from '@shopflow/boundary';
import type { Logger } from 'pino';
import { createPinoLogger } from './pino-logger.js';
import { PinoNestLogger } from './pino-nest-logger.js';
import { RequestContextMiddleware } from './request-context.middleware.js';
import { BOUNDARY, PINO_LOGGER } from './tokens.js';

const DEFAULT_LOG_LEVEL = 'info';

/**
 * ObservabilityModule owns the service's single pino logger and the
 * boundary built on it. It is global so any provider can inject BOUNDARY.
 * RequestContextMiddleware is registered as a provider so the HTTP setup
 * can fetch it and place it ahead of the body parsers.
 */
@Global()
@Module({
  providers: [
    {
      provide: PINO_LOGGER,
      inject: [ConfigService],
      useFactory: (config: ConfigService): Logger =>
        createPinoLogger(config.get<string>('LOG_LEVEL') ?? DEFAULT_LOG_LEVEL),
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
    RequestContextMiddleware,
  ],
  exports: [PINO_LOGGER, BOUNDARY, PinoNestLogger, RequestContextMiddleware],
})
export class ObservabilityModule {}
