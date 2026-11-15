import { pino, type DestinationStream, type Logger } from 'pino';

/**
 * createPinoLogger builds the service's pino logger. base drops pid and
 * hostname from every line. Logs end up in articles and bug reports, where the
 * machine name has no use.
 */
export function createPinoLogger(
  level: string,
  destination?: DestinationStream,
): Logger {
  const options = {
    level,
    base: { service: 'order-service' },
    timestamp: pino.stdTimeFunctions.isoTime,
    serializers: { err: serializeErr },
  };
  return destination ? pino(options, destination) : pino(options);
}

// serializeErr hands real Error objects to pino's standard serializer and
// leaves anything else untouched. libs/boundary logs err as a plain
// { name, message, stack } object, which the standard serializer would label
// "type": "Object".
function serializeErr(value: unknown): unknown {
  return value instanceof Error ? pino.stdSerializers.err(value) : value;
}
