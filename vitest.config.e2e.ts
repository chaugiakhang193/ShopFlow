import { defineConfig } from 'vitest/config';

export default defineConfig({
  resolve: { tsconfigPaths: true },
  test: {
    globals: true,
    root: './',
    include: ['**/*.e2e-spec.ts'],
    // The RabbitMQ queue and the dev database are shared state across
    // suites. The files run one at a time, and a purge or a get in one
    // suite never races a consumer in another.
    fileParallelism: false,
    // Some tests boot a whole app, which takes seconds on a loaded machine.
    // Vitest gives a hook ten seconds and a test five. The limit must not
    // grow past DRAIN_TIMEOUT_MS in libs/messaging/src/consume.ts. A test
    // that closes an app with a stuck handler would pass then.
    testTimeout: 10_000,
  },
});
