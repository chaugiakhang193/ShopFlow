import { ZodError } from 'zod';
import { parseEnvelope } from './envelope.js';
import {
  InventoryReserved,
  type InventoryReservedData,
} from './inventory-reserved.js';

const ORDER_ID = '3f2b8c4a-1111-4222-8333-444455556666';
const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

const data: InventoryReservedData = {
  orderId: ORDER_ID,
  sku: 'MUG-01',
  quantity: 2,
};

describe('InventoryReserved.envelope', () => {
  it('builds a version 1 envelope with a fresh id and ISO occurredAt', () => {
    const envelope = InventoryReserved.envelope(data);

    expect(envelope).toMatchObject({
      event: 'inventory.reserved',
      version: 1,
      data,
    });
    expect(envelope.id).toMatch(UUID_PATTERN);
    expect(Number.isNaN(Date.parse(envelope.occurredAt))).toBe(false);
  });

  it('gives every envelope its own id', () => {
    const first = InventoryReserved.envelope(data);
    const second = InventoryReserved.envelope(data);

    expect(first.id).not.toBe(second.id);
  });

  it('throws for a quantity outside 1 to 100', () => {
    expect(() => InventoryReserved.envelope({ ...data, quantity: 0 })).toThrow(
      ZodError,
    );
    expect(() =>
      InventoryReserved.envelope({ ...data, quantity: 101 }),
    ).toThrow(ZodError);
  });

  it('throws for a sku longer than 32 characters or empty', () => {
    expect(() =>
      InventoryReserved.envelope({ ...data, sku: 'S'.repeat(33) }),
    ).toThrow(ZodError);
    expect(() => InventoryReserved.envelope({ ...data, sku: '' })).toThrow(
      ZodError,
    );
  });

  it('throws for an orderId that is not a uuid', () => {
    expect(() =>
      InventoryReserved.envelope({ ...data, orderId: 'order-42' }),
    ).toThrow(ZodError);
  });
});

describe('parseEnvelope', () => {
  it('returns the same envelope after a round trip through JSON', () => {
    const built = InventoryReserved.envelope(data);
    const wire = JSON.parse(JSON.stringify(built)) as unknown;

    expect(parseEnvelope(wire, InventoryReserved)).toEqual(built);
  });

  it('rejects an envelope carrying another event name or version', () => {
    const built = InventoryReserved.envelope(data);

    expect(() =>
      parseEnvelope(
        { ...built, event: 'inventory.released' },
        InventoryReserved,
      ),
    ).toThrow(ZodError);
    expect(() =>
      parseEnvelope({ ...built, version: 2 }, InventoryReserved),
    ).toThrow(ZodError);
  });

  it('rejects a broken envelope wrapper', () => {
    const built = InventoryReserved.envelope(data);

    expect(() =>
      parseEnvelope({ ...built, id: 'nope' }, InventoryReserved),
    ).toThrow(ZodError);
    expect(() =>
      parseEnvelope({ ...built, occurredAt: 'yesterday' }, InventoryReserved),
    ).toThrow(ZodError);
    expect(() =>
      parseEnvelope({ ...built, data: undefined }, InventoryReserved),
    ).toThrow(ZodError);
    expect(() =>
      parseEnvelope('inventory.reserved', InventoryReserved),
    ).toThrow(ZodError);
  });

  it('rejects valid wrapper data that breaks the data schema', () => {
    const built = InventoryReserved.envelope(data);

    expect(() =>
      parseEnvelope(
        { ...built, data: { ...data, quantity: 0 } },
        InventoryReserved,
      ),
    ).toThrow(ZodError);
  });
});
