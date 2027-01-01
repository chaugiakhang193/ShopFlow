import { Logger } from '@nestjs/common';
import type { ConfigService } from '@nestjs/config';
import type { TypeOrmModuleOptions } from '@nestjs/typeorm';
import { readPostgresOptions } from './postgres-options.js';

/**
 * nameTheReason gives an AggregateError without a message the messages of
 * its errors. Node 24 throws one when a host name has several addresses and
 * none of them answers. localhost is such a name on most machines.
 */
function nameTheReason(error: unknown): void {
  if (error instanceof AggregateError && error.message === '') {
    error.message = error.errors
      .map((cause: unknown) =>
        cause instanceof Error ? cause.message : String(cause),
      )
      .join(', ');
  }
}

/**
 * postgresModuleOptions builds the options of TypeOrmModule in the apps and
 * logs which server the boot is about to wait for. Nest connects right
 * after this call. It tries ten times with three seconds in between, and
 * then the boot fails.
 */
export function postgresModuleOptions(
  config: ConfigService,
): TypeOrmModuleOptions {
  const options = readPostgresOptions((key) => config.getOrThrow<string>(key));
  Logger.log(
    `connecting to Postgres at ${options.host}:${options.port}, database ${options.database}`,
    'Bootstrap',
  );
  // verboseRetryLog adds the reason to the message of every failed attempt.
  // Nest calls toRetry before it writes that message.
  return {
    ...options,
    verboseRetryLog: true,
    toRetry: (error: unknown) => {
      nameTheReason(error);
      return true;
    },
  };
}
