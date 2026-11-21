import { z } from 'zod';
import { defineEvent } from './define-event.js';

// The bounds mirror the orders table. sku is varchar(32) and quantity is
// checked between 1 and 100. An event the schema rejects never becomes a
// row.
export const OrderCreatedDataSchema = z.object({
  orderId: z.uuid(),
  sku: z.string().min(1).max(32),
  quantity: z.number().int().min(1).max(100),
});

export type OrderCreatedData = z.infer<typeof OrderCreatedDataSchema>;

export const OrderCreated = defineEvent(
  'order.created',
  1,
  OrderCreatedDataSchema,
);
