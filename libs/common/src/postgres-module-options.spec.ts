import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { NestFactory } from '@nestjs/core';
import { TypeOrmModule } from '@nestjs/typeorm';
import { once } from 'node:events';
import { createServer, type AddressInfo } from 'node:net';
import { postgresModuleOptions } from './postgres-module-options.js';
import { createStartupLogger } from './startup-logger.js';

const PASSWORD = 'secret-7f3a';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true, ignoreEnvFile: true }),
    TypeOrmModule.forRootAsync({
      inject: [ConfigService],
      // Two attempts keep the test short. The apps keep the ten of Nest.
      useFactory: (config: ConfigService) => ({
        ...postgresModuleOptions(config),
        retryAttempts: 2,
        retryDelay: 1000,
      }),
    }),
  ],
})
class PostgresOnlyModule {}

// A port that was free a moment ago refuses the connection, like a
// Postgres that is not running.
async function findClosedPort(): Promise<number> {
  const server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address() as AddressInfo;
  server.close();
  await once(server, 'close');
  return port;
}

describe('postgresModuleOptions', () => {
  afterEach(() => {
    vi.unstubAllEnvs();
  });

  // Node tries every address of localhost and reports one error for all.
  it.each(['127.0.0.1', 'localhost'])(
    'names %s and the reason in the log while the boot still waits',
    async (host) => {
      const port = await findClosedPort();
      vi.stubEnv('LOG_LEVEL', 'info');
      vi.stubEnv('POSTGRES_HOST', host);
      vi.stubEnv('POSTGRES_PORT', String(port));
      vi.stubEnv('POSTGRES_USER', 'shopflow');
      vi.stubEnv('POSTGRES_PASSWORD', PASSWORD);
      vi.stubEnv('POSTGRES_DB', 'orders');
      const output: string[] = [];
      const logger = await createStartupLogger('order-service', {
        write: (line: string) => output.push(line),
      });

      let bootEnded = false;
      const boot = NestFactory.createApplicationContext(PostgresOnlyModule, {
        logger,
        abortOnError: false,
      }).finally(() => {
        bootEnded = true;
      });
      // The rejection is asserted at the end of the test.
      boot.catch(() => undefined);

      // Every line has to be JSON, and JSON.parse throws on any other.
      const lines = () =>
        output.map((line) => JSON.parse(line) as Record<string, unknown>);
      await vi.waitFor(
        () =>
          expect(lines()).toContainEqual(
            expect.objectContaining({
              level: 50,
              context: 'TypeOrmModule',
              msg: expect.stringContaining(`ECONNREFUSED 127.0.0.1:${port}`),
            }),
          ),
        // The boot takes seconds on a loaded machine.
        { timeout: 10_000 },
      );
      expect(bootEnded).toBe(false);
      expect(lines()).toContainEqual(
        expect.objectContaining({
          level: 30,
          msg: `connecting to Postgres at ${host}:${port}, database orders`,
        }),
      );

      await expect(boot).rejects.toThrow('ECONNREFUSED');
      expect(output.join('')).not.toContain(PASSWORD);
    },
    20_000,
  );
});
