import { readPostgresOptions } from './postgres-options.js';

describe('readPostgresOptions', () => {
  it('maps the five POSTGRES variables and keeps synchronize off', () => {
    const vars: Record<string, string> = {
      POSTGRES_HOST: '127.0.0.1',
      POSTGRES_PORT: '5437',
      POSTGRES_USER: 'shopflow',
      POSTGRES_PASSWORD: 'shopflow-dev',
      POSTGRES_DB: 'shopflow',
    };

    const options = readPostgresOptions((key) => {
      const value = vars[key];
      if (value === undefined) {
        throw new Error(`${key} must be set`);
      }
      return value;
    });

    expect(options).toEqual({
      type: 'postgres',
      host: '127.0.0.1',
      port: 5437,
      username: 'shopflow',
      password: 'shopflow-dev',
      database: 'shopflow',
      synchronize: false,
    });
  });

  it('reads every value through the getter, so the getter decides the source', () => {
    // The CLI data source throws from its getter on a missing variable.
    // The error must travel up instead of being replaced by a default.
    expect(() =>
      readPostgresOptions((key) => {
        if (key === 'POSTGRES_DB') {
          throw new Error('POSTGRES_DB must be set to connect to Postgres');
        }
        return 'x';
      }),
    ).toThrow('POSTGRES_DB must be set to connect to Postgres');
  });
});
