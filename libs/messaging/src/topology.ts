import type { Channel } from 'amqplib';

// Repo-owned names, independent of any outside naming scheme. Every app
// declares them at boot through assertTopology, and the management UI
// lists them under these names.
export const ORDERS_EXCHANGE = 'shopflow.orders';
export const ORDER_CREATED_QUEUE = 'inventory-worker.order-created';
export const ORDER_CREATED_ROUTING_KEY = 'order.created';
export const INVENTORY_RESERVED_QUEUE = 'payment-worker.inventory-reserved';
export const INVENTORY_RESERVED_ROUTING_KEY = 'inventory.reserved';

/**
 * assertTopology declares the exchange, every queue and their bindings,
 * and is safe to run from every app at boot. All publishers and workers
 * run it because a message published while no queue is bound is dropped
 * as unroutable. The publisher must not depend on a worker having started
 * first. Re-declaring an existing queue with the same arguments is a
 * no-op.
 */
export async function assertTopology(channel: Channel): Promise<void> {
  await channel.assertExchange(ORDERS_EXCHANGE, 'topic', { durable: true });
  // The RabbitMQ docs name quorum as the default choice for a replicated,
  // highly available queue. The queue type is fixed when the queue is
  // declared. A quorum queue on one node can gain members on new nodes
  // later without being recreated.
  await channel.assertQueue(ORDER_CREATED_QUEUE, {
    durable: true,
    arguments: { 'x-queue-type': 'quorum' },
  });
  await channel.bindQueue(
    ORDER_CREATED_QUEUE,
    ORDERS_EXCHANGE,
    ORDER_CREATED_ROUTING_KEY,
  );
  await channel.assertQueue(INVENTORY_RESERVED_QUEUE, {
    durable: true,
    arguments: { 'x-queue-type': 'quorum' },
  });
  await channel.bindQueue(
    INVENTORY_RESERVED_QUEUE,
    ORDERS_EXCHANGE,
    INVENTORY_RESERVED_ROUTING_KEY,
  );
}
