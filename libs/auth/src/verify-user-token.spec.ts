import { SignJWT } from 'jose';
import {
  InvalidTokenSubjectError,
  TOKEN_ISSUER,
  verifyUserToken,
} from './verify-user-token.js';

const SECRET = 'test-secret-at-least-32-bytes-long!!!';
const OTHER_SECRET = 'another-secret-that-is-32-bytes-long!!!';
const KEY = new TextEncoder().encode(SECRET);
const TEN_MINUTES_AHEAD = Math.floor(Date.now() / 1000) + 600;

const signToken = async (
  claims: Record<string, unknown>,
  alg = 'HS256',
  secret = SECRET,
): Promise<string> =>
  new SignJWT(claims)
    .setProtectedHeader({ alg })
    .setIssuer(TOKEN_ISSUER)
    .setSubject('alice')
    .setExpirationTime(TEN_MINUTES_AHEAD)
    .sign(new TextEncoder().encode(secret));

// A token whose header says alg none carries no signature at all. The
// empty third segment is what an unsigned JWS looks like on the wire.
const unsignedToken = (): string => {
  const encode = (value: object) =>
    Buffer.from(JSON.stringify(value), 'utf8').toString('base64url');
  return `${encode({ alg: 'none' })}.${encode({
    iss: TOKEN_ISSUER,
    sub: 'alice',
    exp: TEN_MINUTES_AHEAD,
  })}.`;
};

describe('verifyUserToken', () => {
  it('accepts a valid HS256 token and returns its subject', async () => {
    const token = await signToken({});
    await expect(verifyUserToken(token, SECRET)).resolves.toEqual({
      sub: 'alice',
    });
  });

  it('rejects a token signed with HS384', async () => {
    const token = await signToken({}, 'HS384');
    await expect(verifyUserToken(token, SECRET)).rejects.toThrow();
  });

  it('rejects a token whose alg is none', async () => {
    await expect(verifyUserToken(unsignedToken(), SECRET)).rejects.toThrow();
  });

  it('rejects a token signed with a different secret', async () => {
    const token = await signToken({}, 'HS256', OTHER_SECRET);
    await expect(verifyUserToken(token, SECRET)).rejects.toThrow();
  });

  it('rejects an expired token', async () => {
    const token = await new SignJWT({})
      .setProtectedHeader({ alg: 'HS256' })
      .setIssuer(TOKEN_ISSUER)
      .setSubject('alice')
      .setExpirationTime(Math.floor(Date.now() / 1000) - 60)
      .sign(KEY);
    await expect(verifyUserToken(token, SECRET)).rejects.toThrow();
  });

  it('rejects a token that carries no exp claim', async () => {
    const token = await new SignJWT({})
      .setProtectedHeader({ alg: 'HS256' })
      .setIssuer(TOKEN_ISSUER)
      .setSubject('alice')
      .sign(KEY);
    await expect(verifyUserToken(token, SECRET)).rejects.toThrow();
  });

  it('rejects a token with the wrong issuer', async () => {
    const token = await new SignJWT({})
      .setProtectedHeader({ alg: 'HS256' })
      .setIssuer('other-issuer')
      .setSubject('alice')
      .setExpirationTime(TEN_MINUTES_AHEAD)
      .sign(KEY);
    await expect(verifyUserToken(token, SECRET)).rejects.toThrow();
  });

  it('rejects a subject made of characters outside the user id alphabet', async () => {
    const token = await new SignJWT({})
      .setProtectedHeader({ alg: 'HS256' })
      .setIssuer(TOKEN_ISSUER)
      .setSubject('bad sub!')
      .setExpirationTime(TEN_MINUTES_AHEAD)
      .sign(KEY);
    await expect(verifyUserToken(token, SECRET)).rejects.toThrow(
      InvalidTokenSubjectError,
    );
  });

  it('rejects a subject longer than 64 characters', async () => {
    const token = await new SignJWT({})
      .setProtectedHeader({ alg: 'HS256' })
      .setIssuer(TOKEN_ISSUER)
      .setSubject('a'.repeat(65))
      .setExpirationTime(TEN_MINUTES_AHEAD)
      .sign(KEY);
    await expect(verifyUserToken(token, SECRET)).rejects.toThrow(
      InvalidTokenSubjectError,
    );
  });

  it('rejects a token without a subject', async () => {
    const token = await new SignJWT({})
      .setProtectedHeader({ alg: 'HS256' })
      .setIssuer(TOKEN_ISSUER)
      .setExpirationTime(TEN_MINUTES_AHEAD)
      .sign(KEY);
    await expect(verifyUserToken(token, SECRET)).rejects.toThrow(
      InvalidTokenSubjectError,
    );
  });

  it('rejects a subject that is an empty string', async () => {
    const token = await new SignJWT({})
      .setProtectedHeader({ alg: 'HS256' })
      .setIssuer(TOKEN_ISSUER)
      .setSubject('')
      .setExpirationTime(TEN_MINUTES_AHEAD)
      .sign(KEY);
    await expect(verifyUserToken(token, SECRET)).rejects.toThrow(
      InvalidTokenSubjectError,
    );
  });

  it.each([
    { type: 'number', subject: 12345 },
    { type: 'null', subject: null },
    { type: 'array', subject: ['alice'] },
  ])('rejects a subject of type $type', async ({ subject }) => {
    const claims: Record<string, unknown> = { sub: subject };
    const token = await new SignJWT(claims)
      .setProtectedHeader({ alg: 'HS256' })
      .setIssuer(TOKEN_ISSUER)
      .setExpirationTime(TEN_MINUTES_AHEAD)
      .sign(KEY);
    await expect(verifyUserToken(token, SECRET)).rejects.toThrow(
      InvalidTokenSubjectError,
    );
  });
});
