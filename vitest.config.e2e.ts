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
  },
});
