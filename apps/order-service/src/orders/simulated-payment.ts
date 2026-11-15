import { setTimeout as sleep } from 'node:timers/promises';

export const DEFAULT_DELAY_MS = 150;
export const MAX_DELAY_MS = 5000;

/**
 * Raised when the simulation is configured to decline a payment. The name is
 * set by hand because a bare `extends Error` keeps the inherited
 * Error.prototype.name, which would label every log line "Error".
 */
export class SimulatedPaymentError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'SimulatedPaymentError';
  }
}

export interface SimulatedPaymentConfig {
  delayMs: number;
  fails: boolean;
}

/**
 * readSimulatedPaymentConfig validates the two PAYMENT_* variables at boot.
 * A mistyped value in .env stops startup instead of failing the first
 * checkout.
 */
export function readSimulatedPaymentConfig(
  get: (key: string) => string | undefined,
): SimulatedPaymentConfig {
  const rawDelay = get('PAYMENT_DELAY_MS');
  const delayMs =
    rawDelay === undefined || rawDelay === ''
      ? DEFAULT_DELAY_MS
      : Number(rawDelay);
  if (!Number.isInteger(delayMs) || delayMs < 0 || delayMs > MAX_DELAY_MS) {
    throw new Error(
      `PAYMENT_DELAY_MS must be an integer from 0 to ${MAX_DELAY_MS}`,
    );
  }

  const rawFail = get('PAYMENT_FAIL');
  let fails = false;
  if (rawFail !== undefined && rawFail !== '') {
    if (rawFail === 'true') {
      fails = true;
    } else if (rawFail !== 'false') {
      throw new Error('PAYMENT_FAIL must be "true" or "false"');
    }
  }

  return { delayMs, fails };
}

/**
 * SimulatedPayment stands in for a gateway call. It resolves after the
 * configured delay, or rejects with SimulatedPaymentError when the
 * simulation is set to decline. It never touches the network.
 */
export class SimulatedPayment {
  constructor(private readonly config: SimulatedPaymentConfig) {}

  async charge(orderId: string): Promise<void> {
    await sleep(this.config.delayMs);
    if (this.config.fails) {
      throw new SimulatedPaymentError(
        `simulated payment declined for order ${orderId}`,
      );
    }
  }
}
