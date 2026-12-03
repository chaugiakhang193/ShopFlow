import { jwtVerify } from 'jose';

export const TOKEN_ISSUER = 'shopflow';
export const USER_ID_PATTERN = /^[A-Za-z0-9_-]{1,64}$/;

/**
 * Raised when the verified token carries no usable subject. The signature
 * may be valid; the identity inside it is not.
 */
export class InvalidTokenSubjectError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'InvalidTokenSubjectError';
  }
}

export interface VerifiedUser {
  sub: string;
}

const HS256_ALGORITHMS = ['HS256'] as const;

/**
 * verifyUserToken checks the signature and the claims of one bearer token
 * and returns the user id it names. The subject is the only claim the
 * callers consume: the REST routes store it as the order owner and the
 * gateway builds a room key from it.
 */
export async function verifyUserToken(
  token: string,
  secret: string,
): Promise<VerifiedUser> {
  const key = new TextEncoder().encode(secret);
  // algorithms pins HS256, the only variant the token script issues.
  // Without the option jose accepts every HMAC variant the key supports,
  // and an HS384 token would then pass the same check.
  const { payload } = await jwtVerify(token, key, {
    algorithms: [...HS256_ALGORITHMS],
    issuer: TOKEN_ISSUER,
    // exp is mandatory. jose verifies exp only when the claim is present,
    // so a token without one would never expire.
    requiredClaims: ['exp'],
  });
  const subject = payload.sub;
  if (typeof subject !== 'string' || !USER_ID_PATTERN.test(subject)) {
    throw new InvalidTokenSubjectError(
      'user token subject is missing or malformed',
    );
  }
  return { sub: subject };
}
