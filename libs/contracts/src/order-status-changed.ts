import { z } from 'zod';
import { defineEvent } from './define-event.js';

// PENDING is absent on purpose: the 202 answer already told the client
// the order was accepted, and an event would only repeat it.
export const OrderStatusChangedStatusSchema = z.enum([
  'RESERVED',
  'OUT_OF_STOCK',
  'CONFIRMED',
  'PAYMENT_FAILED',
]);

// The bounds mirror the orders.user_id column, which stores the token
// subject this event carries.
export const OrderStatusChangedDataSchema = z.object({
  orderId: z.uuid(),
  userId: z.string().min(1).max(64),
  status: OrderStatusChangedStatusSchema,
});

export type OrderStatusChangedData = z.infer<
  typeof OrderStatusChangedDataSchema
>;

export const OrderStatusChanged = defineEvent(
  'order.status-changed',
  1,
  OrderStatusChangedDataSchema,
);
