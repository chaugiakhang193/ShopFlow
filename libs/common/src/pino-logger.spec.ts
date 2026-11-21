import { createBoundary } from '@shopflow/boundary';
import { createPinoLogger } from './pino-logger.js';

function setup(service = 'test-service') {
  const lines: Record<string, unknown>[] = [];
  const sink = {
    write: (line: string) => {
      lines.push(JSON.parse(line) as Record<string, unknown>);
    },
  };
  return { logger: createPinoLogger(service, 'debug', sink), lines };
}

describe('createPinoLogger', () => {
  it('tags lines with the service passed in and leaves out pid and hostname', () => {
    const { logger, lines } = setup('inventory-worker');

    logger.info('hello');

    expect(lines[0]).toMatchObject({
      service: 'inventory-worker',
      msg: 'hello',
    });
    expect(lines[0]).not.toHaveProperty('pid');
    expect(lines[0]).not.toHaveProperty('hostname');
  });

  it('keeps the err object written by boundary.call as it is', async () => {
    const { logger, lines } = setup();
    const b = createBoundary({ logger });

    await expect(
      b.call('postgres.ping', {}, () =>
        Promise.reject(new Error('connect ECONNREFUSED')),
      ),
    ).rejects.toThrow('connect ECONNREFUSED');

    const errorLine = lines.find((line) => line.phase === 'error');
    expect(errorLine?.err).toEqual({
      name: 'Error',
      message: 'connect ECONNREFUSED',
      stack: expect.stringContaining('connect ECONNREFUSED'),
    });
  });

  it('still serializes a real Error passed as err', () => {
    const { logger, lines } = setup();

    logger.error({ err: new Error('boom') }, 'failed');

    expect(lines[0].err).toMatchObject({
      type: 'Error',
      message: 'boom',
      stack: expect.stringContaining('boom'),
    });
  });
});
