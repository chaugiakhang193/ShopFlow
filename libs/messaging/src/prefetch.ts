export const DEFAULT_PREFETCH = 10;
export const MIN_PREFETCH = 1;
export const MAX_PREFETCH = 1000;

/**
 * readPrefetch validates one app's prefetch variable. The default equals
 * the default Postgres pool size of this repo's apps. A full prefetch then
 * holds no more deliveries than the pool has connections. A value
 * outside the range or a non-integer stops the boot instead of failing
 * the first delivery.
 */
export function readPrefetch(
  get: (key: string) => string | undefined,
  key: string,
): number {
  const raw = get(key);
  if (raw === undefined || raw === '') {
    return DEFAULT_PREFETCH;
  }
  const value = Number(raw);
  if (
    !Number.isInteger(value) ||
    value < MIN_PREFETCH ||
    value > MAX_PREFETCH
  ) {
    throw new Error(
      `${key} must be an integer from ${MIN_PREFETCH} to ${MAX_PREFETCH}`,
    );
  }
  return value;
}
