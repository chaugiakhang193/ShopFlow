import type { LoggerService } from '@nestjs/common';
import { getContext } from '@shopflow/boundary';
import type { Level, Logger } from 'pino';

// STACK_FORMAT matches a first line followed by an "at file:line:column"
// frame. Nest's ConsoleLogger tells stacks apart with the same test.
const STACK_FORMAT = /^(.)+\n\s+at .+:\d+:\d+/;

/**
 * PinoNestLogger sends the framework's own log lines (bootstrap, route
 * mapping, unhandled exceptions) to pino. Every line of the service is then
 * JSON and carries the request id of the request that produced it.
 */
export class PinoNestLogger implements LoggerService {
  constructor(private readonly logger: Logger) {}

  log(message: unknown, ...params: unknown[]): void {
    this.write('info', message, contextOf(params));
  }

  warn(message: unknown, ...params: unknown[]): void {
    this.write('warn', message, contextOf(params));
  }

  debug(message: unknown, ...params: unknown[]): void {
    this.write('debug', message, contextOf(params));
  }

  verbose(message: unknown, ...params: unknown[]): void {
    this.write('trace', message, contextOf(params));
  }

  error(message: unknown, ...params: unknown[]): void {
    this.write('error', message, contextAndStackOf(params));
  }

  fatal(message: unknown, ...params: unknown[]): void {
    this.write('fatal', message, contextAndStackOf(params));
  }

  private write(
    level: Level,
    message: unknown,
    extra: { context?: string; stack?: string },
  ): void {
    const obj = { reqId: getContext()?.reqId, ...extra };
    if (message instanceof Error) {
      this.logger[level]({ ...obj, err: message }, message.message);
    } else if (typeof message === 'string') {
      this.logger[level](obj, message);
    } else {
      this.logger[level]({ ...obj, data: message }, 'log');
    }
  }
}

// Nest passes the context name as the last argument.
function contextOf(params: unknown[]): { context?: string } {
  const last = params.at(-1);
  return typeof last === 'string' ? { context: last } : {};
}

// error and fatal receive (message, stack, context), (message, stack) or
// (message, context). A lone argument counts as a stack only when it looks
// like one.
function contextAndStackOf(params: unknown[]): {
  context?: string;
  stack?: string;
} {
  if (params.length === 1) {
    const only = params[0];
    if (typeof only === 'string' && STACK_FORMAT.test(only)) {
      return { stack: only };
    }
    return contextOf(params);
  }
  const first = params[0];
  return {
    ...contextOf(params),
    ...(typeof first === 'string' ? { stack: first } : {}),
  };
}
