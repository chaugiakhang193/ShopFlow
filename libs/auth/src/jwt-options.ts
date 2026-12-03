export const MIN_SECRET_BYTES = 32;

export interface JwtOptions {
  secret: string;
}

/**
 * readJwtOptions turns the JWT_SECRET variable into connection options
 * and validates them at boot. A short secret would let anyone brute-force
 * the HMAC, so the app refuses to start instead of issuing forgeable
 * tokens.
 */
export function readJwtOptions(
  get: (key: string) => string | undefined,
): JwtOptions {
  const secret = get('JWT_SECRET');
  if (secret === undefined || secret === '') {
    throw new Error('JWT_SECRET must be set to verify user tokens');
  }
  if (Buffer.byteLength(secret, 'utf8') < MIN_SECRET_BYTES) {
    throw new Error(
      `JWT_SECRET must be at least ${MIN_SECRET_BYTES} bytes long`,
    );
  }
  return { secret };
}
