import { ZodError } from 'zod';
import {
  OrderStatusChanged,
  type OrderStatusChangedData,
} from './order-status-changed.js';

const ORDER_ID = '3f2b8c4a-1111-4222-8333-444455556666';

const data: OrderStatusChangedData = {
  orderId: ORDER_ID,
  userId: 'alice',
  status: 'RESERVED',
};

describe('OrderStatusChanged.envelope', () => {
  it('builds a version 1 envelope with the status and the owner', () => {
    const envelope = OrderStatusChanged.envelope(data);

    expect(envelope).toMatchObject({
      event: 'order.status-changed',
      version: 1,
      data,
    });
    expect(Number.isNaN(Date.parse(envelope.occurredAt))).toBe(false);
  });

  it('accepts every status an order can move to after it is accepted', () => {
    for (const status of [
      'RESERVED',
      'OUT_OF_STOCK',
      'CONFIRMED',
      'PAYMENT_FAILED',
    ] as const) {
      expect(() =>
        OrderStatusChanged.envelope({ ...data, status }),
      ).not.toThrow();
    }
  });

  it('throws for PENDING, whose answer the 202 already gave', () => {
    expect(() =>
      OrderStatusChanged.envelope({
        ...data,
        status: 'PENDING' as OrderStatusChangedData['status'],
      }),
    ).toThrow(ZodError);
  });

  it('throws for a userId longer than the column stores', () => {
    expect(() =>
      OrderStatusChanged.envelope({ ...data, userId: 'a'.repeat(65) }),
    ).toThrow(ZodError);
  });

  it('throws for an empty userId', () => {
    expect(() => OrderStatusChanged.envelope({ ...data, userId: '' })).toThrow(
      ZodError,
    );
  });
});
