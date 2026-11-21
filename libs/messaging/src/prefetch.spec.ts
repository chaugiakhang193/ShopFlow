import { DEFAULT_PREFETCH, readPrefetch } from './prefetch.js';

describe('readPrefetch', () => {
  it('defaults to 10 when the variable is unset or empty', () => {
    expect(readPrefetch(() => undefined, 'INVENTORY_PREFETCH')).toBe(
      DEFAULT_PREFETCH,
    );
    expect(readPrefetch(() => '', 'INVENTORY_PREFETCH')).toBe(DEFAULT_PREFETCH);
  });

  it('passes integers inside the range through', () => {
    expect(readPrefetch(() => '1', 'INVENTORY_PREFETCH')).toBe(1);
    expect(readPrefetch(() => '50', 'PAYMENT_PREFETCH')).toBe(50);
    expect(readPrefetch(() => '1000', 'PAYMENT_PREFETCH')).toBe(1000);
  });

  it('rejects zero, negative, out-of-range and non-integer values', () => {
    expect(() => readPrefetch(() => '0', 'INVENTORY_PREFETCH')).toThrow(
      'INVENTORY_PREFETCH must be an integer from 1 to 1000',
    );
    expect(() => readPrefetch(() => '-1', 'INVENTORY_PREFETCH')).toThrow(
      'INVENTORY_PREFETCH must be an integer from 1 to 1000',
    );
    expect(() => readPrefetch(() => '1001', 'PAYMENT_PREFETCH')).toThrow(
      'PAYMENT_PREFETCH must be an integer from 1 to 1000',
    );
    expect(() => readPrefetch(() => '12.5', 'INVENTORY_PREFETCH')).toThrow();
    expect(() => readPrefetch(() => 'ten', 'PAYMENT_PREFETCH')).toThrow();
  });
});
