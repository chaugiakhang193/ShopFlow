import { Inject, Injectable } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import type { Boundary } from '@shopflow/boundary';
import { BOUNDARY } from '../observability/tokens.js';
import type { CreateOrderDto } from './create-order.dto.js';
import type { FinalOrderStatus } from './orders.repository.js';
import { OrdersRepository } from './orders.repository.js';
import { SimulatedNotification } from './simulated-notification.js';
import { SimulatedPaymentError } from './simulated-payment.js';
import { SimulatedPayment } from './simulated-payment.js';

export interface ConfirmedOrder {
  id: string;
  sku: string;
  quantity: number;
  status: 'CONFIRMED';
}

/**
 * The outcome of one checkout. The controller turns each kind into its HTTP
 * answer; unexpected failures throw and never appear here.
 */
export type CreateOrderOutcome =
  | { kind: 'created'; order: ConfirmedOrder }
  | { kind: 'sku-not-found' }
  | { kind: 'insufficient-stock' }
  | { kind: 'payment-failed'; orderId: string };

@Injectable()
export class OrdersService {
  constructor(
    private readonly repository: OrdersRepository,
    private readonly payment: SimulatedPayment,
    private readonly notification: SimulatedNotification,
    @Inject(BOUNDARY) private readonly boundary: Boundary,
  ) {}

  /**
   * create wraps the whole checkout in one boundary call. A failure from any
   * nested step crosses this call last, and the boundary logs it once for
   * the request.
   */
  async create(dto: CreateOrderDto): Promise<CreateOrderOutcome> {
    return this.boundary.call(
      'orders.create',
      { sku: dto.sku, quantity: dto.quantity },
      () => this.checkout(dto),
    );
  }

  private async checkout(dto: CreateOrderDto): Promise<CreateOrderOutcome> {
    const orderId = randomUUID();
    const reserve = await this.boundary.call(
      'orders.reserve',
      { orderId, sku: dto.sku, quantity: dto.quantity },
      () => this.repository.reserve(orderId, dto.sku, dto.quantity),
    );
    if (reserve.kind === 'sku-not-found') {
      return { kind: 'sku-not-found' };
    }
    if (reserve.kind === 'insufficient-stock') {
      return { kind: 'insufficient-stock' };
    }

    // Only a payment decline moves the order to PAYMENT_FAILED. Any other
    // charge failure is unexpected: the order stays PENDING and the reserved
    // stock stays deducted, both visible when tracing by request id.
    try {
      await this.boundary.call('payment.charge', { orderId }, () =>
        this.payment.charge(orderId),
      );
    } catch (error) {
      if (error instanceof SimulatedPaymentError) {
        await this.setStatus(orderId, 'PAYMENT_FAILED');
        return { kind: 'payment-failed', orderId };
      }
      throw error;
    }

    await this.setStatus(orderId, 'CONFIRMED');
    await this.boundary.call('notification.send', { orderId }, () =>
      this.notification.send(orderId),
    );
    return {
      kind: 'created',
      order: {
        id: orderId,
        sku: dto.sku,
        quantity: dto.quantity,
        status: 'CONFIRMED',
      },
    };
  }

  private async setStatus(
    orderId: string,
    status: FinalOrderStatus,
  ): Promise<void> {
    await this.boundary.call('orders.setStatus', { orderId, status }, () =>
      this.repository.setStatus(orderId, status),
    );
  }
}
