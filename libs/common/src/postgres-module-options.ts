import { Logger } from '@nestjs/common';
import type { ConfigService } from '@nestjs/config';
import type { TypeOrmModuleOptions } from '@nestjs/typeorm';
import { readPostgresOptions } from './postgres-options.js';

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
  return { ...options, verboseRetryLog: true };
}
