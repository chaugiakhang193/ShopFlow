import { runWithContext } from '@shopflow/boundary';
import { pino } from 'pino';
import { PinoNestLogger } from './pino-nest-logger.js';

const STACK = 'Error: boom\n    at handler (/app/main.js:10:5)';

function setup() {
  const lines: Record<string, unknown>[] = [];
  const sink = {
    write: (line: string) => {
      lines.push(JSON.parse(line) as Record<string, unknown>);
    },
  };
  const logger = new PinoNestLogger(pino({ level: 'trace' }, sink));
  return { logger, lines };
}

describe('PinoNestLogger', () => {
  it('writes log(message, context) at info with the request id', () => {
    const { logger, lines } = setup();

    runWithContext({ reqId: 'r-1' }, () => logger.log('started', 'Bootstrap'));

    expect(lines[0]).toMatchObject({
      level: 30,
      msg: 'started',
      context: 'Bootstrap',
      reqId: 'r-1',
    });
  });

  it('splits error(message, stack, context)', () => {
    const { logger, lines } = setup();

    logger.error('failed', STACK, 'ExceptionsHandler');

    expect(lines[0]).toMatchObject({
      level: 50,
      stack: STACK,
      context: 'ExceptionsHandler',
    });
  });

  it('reads a lone error argument as a stack only when it looks like one', () => {
    const { logger, lines } = setup();

    logger.error('failed', STACK);
    logger.error('failed', 'OrdersController');

    expect(lines[0]).toMatchObject({ stack: STACK });
    expect(lines[0]).not.toHaveProperty('context');
    expect(lines[1]).toMatchObject({ context: 'OrdersController' });
    expect(lines[1]).not.toHaveProperty('stack');
  });

  it('maps verbose to trace', () => {
    const { logger, lines } = setup();

    logger.verbose('detail', 'RouterExplorer');

    expect(lines[0]).toMatchObject({ level: 10, msg: 'detail' });
  });
});
