import { z } from 'zod';
import { defineEvent } from './define-event.js';

// The bounds mirror the order.created contract, because both events carry
// the same reservation. A publisher emits this event only after its
// transaction committed. The data describes a reservation that exists.
export const InventoryReservedDataSchema = z.object({
  orderId: z.uuid(),
  sku: z.string().min(1).max(32),
  quantity: z.number().int().min(1).max(100),
});

export type InventoryReservedData = z.infer<typeof InventoryReservedDataSchema>;

export const InventoryReserved = defineEvent(
  'inventory.reserved',
  1,
  InventoryReservedDataSchema,
);
