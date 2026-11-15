import { randomUUID } from 'node:crypto';
import { Inject, Injectable, type NestMiddleware } from '@nestjs/common';
import { runWithContext } from '@shopflow/boundary';
import type { NextFunction, Request, Response } from 'express';
import type { Logger } from 'pino';
import { PINO_LOGGER } from './tokens.js';

export const REQUEST_ID_HEADER = 'x-request-id';

// The header comes from the client. Only short ids made of URL-safe
// characters are reused, anything else gets a fresh UUID.
const REQUEST_ID_PATTERN = /^[A-Za-z0-9._-]{1,64}$/;

/**
 * RequestContextMiddleware gives each HTTP request a request id and echoes
 * it in the response header. The rest of the request runs inside a boundary
 * context, and log lines written meanwhile carry the id. One line marks the
 * start of the request and one its end, with the status code and duration.
 */
@Injectable()
export class RequestContextMiddleware implements NestMiddleware {
  constructor(@Inject(PINO_LOGGER) private readonly logger: Logger) {}

  use(req: Request, res: Response, next: NextFunction): void {
    const reqId = pickRequestId(req.header(REQUEST_ID_HEADER));
    res.setHeader(REQUEST_ID_HEADER, reqId);

    const request = {
      reqId,
      method: req.method,
      path: pathOf(req.originalUrl),
    };
    const startedAt = performance.now();
    this.logger.info(request, 'request started');

    // close fires for every response. writableFinished tells a response that
    // was sent in full from a client that hung up first.
    res.once('close', () => {
      const end = {
        ...request,
        status: res.statusCode,
        ms: elapsedMs(startedAt),
      };
      if (res.writableFinished) {
        this.logger.info(end, 'request completed');
      } else {
        this.logger.warn({ ...end, aborted: true }, 'request aborted');
      }
    });

    runWithContext({ reqId }, () => next());
  }
}

function pickRequestId(incoming: string | undefined): string {
  if (incoming !== undefined && REQUEST_ID_PATTERN.test(incoming)) {
    return incoming;
  }
  return randomUUID();
}

// pathOf drops the query string. Query parameters can carry ids or emails
// that do not belong in a log line.
function pathOf(url: string): string {
  const query = url.indexOf('?');
  return query === -1 ? url : url.slice(0, query);
}

function elapsedMs(startedAt: number): number {
  return Math.round((performance.now() - startedAt) * 10) / 10;
}
