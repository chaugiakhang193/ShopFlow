import { pino, type DestinationStream, type Logger } from 'pino';

/**
 * createPinoLogger builds the service's pino logger. The service name is the
 * first argument because every process sharing this library tags its own
 * lines. base drops pid and hostname from every line. Logs end up in
 * articles and bug reports, where the machine name has no use.
 */
export function createPinoLogger(
  service: string,
  level: string,
  destination?: DestinationStream,
): Logger {
  const options = {
    level,
    base: { service },
    timestamp: pino.stdTimeFunctions.isoTime,
    serializers: { err: serializeErr },
  };
  return destination ? pino(options, destination) : pino(options);
}

// serializeErr hands real Error objects to pino's standard serializer and
// leaves anything else untouched. libs/boundary logs err as a plain
// { name, message, stack } object. The standard serializer would label
// such an object "type": "Object".
function serializeErr(value: unknown): unknown {
  return value instanceof Error ? pino.stdSerializers.err(value) : value;
}
