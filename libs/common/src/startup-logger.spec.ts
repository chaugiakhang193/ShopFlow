import { ConfigModule } from '@nestjs/config';
import { createStartupLogger } from './startup-logger.js';

describe('createStartupLogger', () => {
  afterEach(() => {
    vi.unstubAllEnvs();
  });

  it('takes the level from LOG_LEVEL once ConfigModule has loaded the environment', async () => {
    vi.stubEnv('LOG_LEVEL', 'warn');
    await ConfigModule.forRoot({ ignoreEnvFile: true });
    const lines: string[] = [];

    const logger = await createStartupLogger('order-service', {
      write: (line: string) => lines.push(line),
    });
    logger.log('hidden');
    logger.warn('shown', 'Bootstrap');

    expect(lines).toHaveLength(1);
    expect(JSON.parse(lines[0])).toMatchObject({
      service: 'order-service',
      msg: 'shown',
      context: 'Bootstrap',
    });
  });
});
