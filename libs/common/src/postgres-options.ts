export interface PostgresOptions {
  type: 'postgres';
  host: string;
  port: number;
  username: string;
  password: string;
  database: string;
  synchronize: false;
}

/**
 * readPostgresOptions turns the five POSTGRES_* variables into the connection
 * options shared by the running app and the migration CLI. The getter decides
 * where each value comes from. ConfigService fills it in the app, and
 * process.env fills it in the CLI data source.
 */
export function readPostgresOptions(
  get: (key: string) => string,
): PostgresOptions {
  return {
    type: 'postgres',
    host: get('POSTGRES_HOST'),
    port: Number(get('POSTGRES_PORT')),
    username: get('POSTGRES_USER'),
    password: get('POSTGRES_PASSWORD'),
    database: get('POSTGRES_DB'),
    synchronize: false,
  };
}
