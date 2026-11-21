import { ValidationPipe } from '@nestjs/common';
import type { NestExpressApplication } from '@nestjs/platform-express';
import type { NextFunction, Request, Response } from 'express';
import { RequestContextMiddleware } from '../observability/request-context.middleware.js';

/**
 * configureHttp wires the request pipeline in one place for the real app
 * and the e2e suites. The suites create their apps with bodyParser:
 * false. The request context middleware is registered ahead of the body
 * parsers, and even a request whose JSON the parser rejects carries a
 * request id in its response header and in its start and end log lines.
 */
export function configureHttp(app: NestExpressApplication): void {
  const requestContext = app.get(RequestContextMiddleware);
  app.use((req: Request, res: Response, next: NextFunction) => {
    requestContext.use(req, res, next);
  });
  app.useBodyParser('json');
  app.useBodyParser('urlencoded', { extended: true });
  app.useGlobalPipes(
    new ValidationPipe({
      transform: false,
      whitelist: true,
      forbidNonWhitelisted: true,
      validationError: { target: false, value: false },
    }),
  );
}
