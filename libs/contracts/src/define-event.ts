import { randomUUID } from 'node:crypto';
import type { z } from 'zod';
import type { EventEnvelope } from './envelope.js';

/**
 * An EventContract is the single source of truth for one event name. It
 * carries the version, the data schema and the envelope a producer sends.
 * Consumers use the same contract to reject anything that does not match.
 * The data type is derived from the schema and cannot drift away from it.
 */
export interface EventContract<
  TEvent extends string,
  TSchema extends z.ZodType,
> {
  readonly event: TEvent;
  readonly version: number;
  readonly dataSchema: TSchema;
  envelope(data: z.output<TSchema>): EventEnvelope<TEvent, z.output<TSchema>>;
}

export function defineEvent<TEvent extends string, TSchema extends z.ZodType>(
  event: TEvent,
  version: number,
  dataSchema: TSchema,
): EventContract<TEvent, TSchema> {
  return {
    event,
    version,
    dataSchema,
    envelope(data) {
      // The schema check runs before sending. An invalid payload throws
      // and never reaches the broker.
      const validated = dataSchema.parse(data);
      return {
        event,
        version,
        id: randomUUID(),
        occurredAt: new Date().toISOString(),
        data: validated,
      };
    },
  };
}
