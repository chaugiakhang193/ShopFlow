// Issues a dev JWT for one user id and prints it to stdout, so the caller
// can paste it into an Authorization header or the demo page. The token
// script is the only issuer: the services verify but never sign.
//
// Usage: npm run token -- <userId>
import { SignJWT } from 'jose';

// The subject pattern and the issuer mirror the constants in
// libs/auth/src/verify-user-token.ts. A plain .mjs script cannot import
// the TypeScript source, so the two files keep the values in step by
// review.
const USER_ID_PATTERN = /^[A-Za-z0-9_-]{1,64}$/;
const TOKEN_ISSUER = 'shopflow';
const MIN_SECRET_BYTES = 32;
// Twelve hours keeps a token issued at the start of a study session valid
// until the session ends, while an abandoned token still expires.
const TOKEN_TTL_HOURS = 12;

const subject = process.argv[2];
if (subject === undefined || !USER_ID_PATTERN.test(subject)) {
  console.error(
    `usage: npm run token -- <userId> where userId matches ${USER_ID_PATTERN}`,
  );
  process.exit(1);
}

const secret = process.env.JWT_SECRET;
if (
  secret === undefined ||
  Buffer.byteLength(secret, 'utf8') < MIN_SECRET_BYTES
) {
  console.error(`JWT_SECRET must be set to at least ${MIN_SECRET_BYTES} bytes`);
  process.exit(1);
}

const token = await new SignJWT({})
  .setProtectedHeader({ alg: 'HS256' })
  .setSubject(subject)
  .setIssuer(TOKEN_ISSUER)
  .setIssuedAt()
  .setExpirationTime(`${TOKEN_TTL_HOURS}h`)
  .sign(new TextEncoder().encode(secret));

console.log(token);
