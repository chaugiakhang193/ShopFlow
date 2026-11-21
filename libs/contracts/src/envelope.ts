import { z } from 'zod';
import type { EventContract } from './define-event.js';

/**
 * Every event travels as one envelope. The schema checks the wrapper.
 * parseEnvelope validates the data inside against the contract's own
 * schema.
 */
export const EnvelopeSchema = z.object({
  event: z.string().min(1),
  version: z.number().int().min(1),
  id: z.uuid(),
  occurredAt: z.iso.datetime(),
  data: z.unknown(),
});

export interface EventEnvelope<
  TEvent extends string = string,
  TData = unknown,
> {
  event: TEvent;
  version: number;
  id: string;
  occurredAt: string;
  data: TData;
}

/**
 * parseEnvelope validates an unknown payload against one contract. The
 * checks cover the envelope wrapper, the exact event name and version,
 * and the data schema. Every mismatch throws a ZodError, and the consumer
 * logs and drops the message without branching on error kinds.
 */
export function parseEnvelope<TEvent extends string, TSchema extends z.ZodType>(
  payload: unknown,
  contract: EventContract<TEvent, TSchema>,
): EventEnvelope<TEvent, z.output<TSchema>> {
  const wrapper = EnvelopeSchema.extend({
    event: z.literal<TEvent>(contract.event),
    version: z.literal<number>(contract.version),
  }).parse(payload);
  // The data schema accepted or rejected the value above, and its result
  // is the schema's output type. TypeScript cannot name that type through
  // the generic schema parameter, and the cast only reattaches it.
  const data = contract.dataSchema.parse(wrapper.data) as z.output<TSchema>;
  return {
    event: wrapper.event,
    version: wrapper.version,
    id: wrapper.id,
    occurredAt: wrapper.occurredAt,
    data,
  };
}
