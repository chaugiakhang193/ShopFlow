import { Inject, Injectable } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import type { Boundary } from '@shopflow/boundary';
import { OrderCreated } from '@shopflow/contracts';
import { BOUNDARY } from '../observability/tokens.js';
import type { CreateOrderDto } from './create-order.dto.js';
import { OrderEventPublisher } from './order-event-publisher.js';
import type { OrderRow } from './orders.repository.js';
import { OrdersRepository } from './orders.repository.js';

/** The body returned while the order waits for the worker. */
export interface AcceptedOrder {
  id: string;
  sku: string;
  quantity: number;
  status: 'PENDING';
}

/**
 * The outcome of one create call. The controller turns each kind into its
 * HTTP answer. Unexpected failures throw and never appear here.
 */
export type CreateOrderOutcome =
  | { kind: 'accepted'; order: AcceptedOrder }
  | { kind: 'broker-unavailable' }
  | { kind: 'sku-not-found' }
  | { kind: 'publish-failed'; orderId: string };

@Injectable()
export class OrdersService {
  constructor(
    private readonly repository: OrdersRepository,
    private readonly publisher: OrderEventPublisher,
    @Inject(BOUNDARY) private readonly boundary: Boundary,
  ) {}

  /**
   * create wraps the whole call in one boundary op. A failure from any
   * nested step crosses this call last, and the boundary logs it once for
   * the request. The userId argument is the token subject the guard
   * verified, and the row stores it as the order owner.
   */
  async create(
    dto: CreateOrderDto,
    userId: string,
  ): Promise<CreateOrderOutcome> {
    return this.boundary.call(
      'orders.create',
      { sku: dto.sku, quantity: dto.quantity, userId },
      () => this.accept(dto, userId),
    );
  }

  async find(orderId: string, userId: string): Promise<OrderRow | undefined> {
    return this.boundary.call('orders.find', { orderId, userId }, () =>
      this.repository.find(orderId, userId),
    );
  }

  private async accept(
    dto: CreateOrderDto,
    userId: string,
  ): Promise<CreateOrderOutcome> {
    // The event of an order stored now would be lost, and the order would
    // stay PENDING. Without a row the client can safely send it again.
    if (this.publisher.brokerState !== 'up') {
      return { kind: 'broker-unavailable' };
    }

    const orderId = randomUUID();
    const recorded = await this.boundary.call(
      'orders.record',
      { orderId, sku: dto.sku, quantity: dto.quantity, userId },
      () =>
        this.repository.recordPending(orderId, dto.sku, dto.quantity, userId),
    );
    if (recorded.kind === 'sku-not-found') {
      return { kind: 'sku-not-found' };
    }

    const envelope = OrderCreated.envelope({
      orderId,
      sku: dto.sku,
      quantity: dto.quantity,
    });
    try {
      // The event id in the params is what ties this request's log lines to
      // the worker's reserve lines by hand.
      await this.boundary.call(
        'orders.publish',
        { orderId, eventId: envelope.id },
        () => this.publisher.publish(envelope),
      );
    } catch {
      // boundary.call has already logged the publish failure with its stack.
      // The row stays PENDING and stays readable through GET /orders/:id.
      return { kind: 'publish-failed', orderId };
    }
    return {
      kind: 'accepted',
      order: {
        id: orderId,
        sku: dto.sku,
        quantity: dto.quantity,
        status: 'PENDING',
      },
    };
  }
}
