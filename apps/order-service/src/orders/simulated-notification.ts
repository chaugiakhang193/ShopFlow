import { setTimeout as sleep } from 'node:timers/promises';

const DELAY_MS = 25;

/**
 * SimulatedNotification stands in for pushing an order confirmation. It
 * finishes after a fixed delay and never touches the network.
 */
export class SimulatedNotification {
  async send(_orderId: string): Promise<void> {
    await sleep(DELAY_MS);
  }
}
