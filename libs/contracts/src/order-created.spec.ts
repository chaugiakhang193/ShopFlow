import { ZodError } from 'zod';
import { parseEnvelope } from './envelope.js';
import { OrderCreated, type OrderCreatedData } from './order-created.js';

const ORDER_ID = '3f2b8c4a-1111-4222-8333-444455556666';
const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

const data: OrderCreatedData = {
  orderId: ORDER_ID,
  sku: 'MUG-01',
  quantity: 2,
};

describe('OrderCreated.envelope', () => {
  it('builds a version 1 envelope with a fresh id and ISO occurredAt', () => {
    const envelope = OrderCreated.envelope(data);

    expect(envelope).toMatchObject({
      event: 'order.created',
      version: 1,
      data,
    });
    expect(envelope.id).toMatch(UUID_PATTERN);
    expect(Number.isNaN(Date.parse(envelope.occurredAt))).toBe(false);
  });

  it('gives every envelope its own id', () => {
    const first = OrderCreated.envelope(data);
    const second = OrderCreated.envelope(data);

    expect(first.id).not.toBe(second.id);
  });

  it('throws for a quantity outside 1 to 100', () => {
    expect(() => OrderCreated.envelope({ ...data, quantity: 0 })).toThrow(
      ZodError,
    );
    expect(() => OrderCreated.envelope({ ...data, quantity: 101 })).toThrow(
      ZodError,
    );
  });

  it('throws for a sku longer than 32 characters or empty', () => {
    expect(() =>
      OrderCreated.envelope({ ...data, sku: 'S'.repeat(33) }),
    ).toThrow(ZodError);
    expect(() => OrderCreated.envelope({ ...data, sku: '' })).toThrow(ZodError);
  });

  it('throws for an orderId that is not a uuid', () => {
    expect(() =>
      OrderCreated.envelope({ ...data, orderId: 'order-42' }),
    ).toThrow(ZodError);
  });
});

describe('parseEnvelope', () => {
  it('returns the same envelope after a round trip through JSON', () => {
    const built = OrderCreated.envelope(data);
    const wire = JSON.parse(JSON.stringify(built)) as unknown;

    expect(parseEnvelope(wire, OrderCreated)).toEqual(built);
  });

  it('rejects an envelope carrying another event name or version', () => {
    const built = OrderCreated.envelope(data);

    expect(() =>
      parseEnvelope({ ...built, event: 'order.updated' }, OrderCreated),
    ).toThrow(ZodError);
    expect(() => parseEnvelope({ ...built, version: 2 }, OrderCreated)).toThrow(
      ZodError,
    );
  });

  it('rejects a broken envelope wrapper', () => {
    const built = OrderCreated.envelope(data);

    expect(() => parseEnvelope({ ...built, id: 'nope' }, OrderCreated)).toThrow(
      ZodError,
    );
    expect(() =>
      parseEnvelope({ ...built, occurredAt: 'yesterday' }, OrderCreated),
    ).toThrow(ZodError);
    expect(() =>
      parseEnvelope({ ...built, data: undefined }, OrderCreated),
    ).toThrow(ZodError);
    expect(() => parseEnvelope('order.created', OrderCreated)).toThrow(
      ZodError,
    );
  });

  it('rejects valid wrapper data that breaks the data schema', () => {
    const built = OrderCreated.envelope(data);

    expect(() =>
      parseEnvelope({ ...built, data: { ...data, quantity: 0 } }, OrderCreated),
    ).toThrow(ZodError);
  });
});
