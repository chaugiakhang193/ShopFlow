import type { ExecutionContext } from '@nestjs/common';
import { SignJWT } from 'jose';
import { TOKEN_ISSUER } from '@shopflow/auth';
import { UserTokenGuard } from './user-token.guard.js';

const SECRET = 'test-secret-at-least-32-bytes-long!!!';
const KEY = new TextEncoder().encode(SECRET);
const TEN_MINUTES_AHEAD = Math.floor(Date.now() / 1000) + 600;

const bearerToken = async (): Promise<string> =>
  new SignJWT({})
    .setProtectedHeader({ alg: 'HS256' })
    .setIssuer(TOKEN_ISSUER)
    .setSubject('alice')
    .setExpirationTime(TEN_MINUTES_AHEAD)
    .sign(KEY);

// The guard only reads the HTTP request out of the context. The request
// starts as a plain record, and canActivate fills its user property.
const contextFor = (headers: Record<string, string>): ExecutionContext => {
  const request: Record<string, unknown> = {
    header: (name: string) => headers[name],
  };
  return {
    switchToHttp: () => ({ getRequest: () => request }),
  } as unknown as ExecutionContext;
};

const guard = () => new UserTokenGuard({ secret: SECRET });

describe('UserTokenGuard.canActivate', () => {
  it('accepts a valid bearer token and stores the subject on the request', async () => {
    const token = await bearerToken();
    const context = contextFor({ authorization: `Bearer ${token}` });

    await expect(guard().canActivate(context)).resolves.toBe(true);
  });

  it('leaves the verified subject on the request', async () => {
    const token = await bearerToken();
    const context = contextFor({ authorization: `bearer ${token}` });
    await guard().canActivate(context);
    const request = context.switchToHttp().getRequest() as {
      user?: { sub: string };
    };
    expect(request.user).toEqual({ sub: 'alice' });
  });

  it('rejects a request without an Authorization header', async () => {
    const context = contextFor({});
    await expect(guard().canActivate(context)).rejects.toMatchObject({
      status: 401,
    });
  });

  it('rejects a header whose scheme is not bearer', async () => {
    const context = contextFor({ authorization: 'Basic dXNlcjpwYXNz' });
    await expect(guard().canActivate(context)).rejects.toMatchObject({
      status: 401,
    });
  });

  it('rejects a header without the token part', async () => {
    const context = contextFor({ authorization: 'Bearer ' });
    await expect(guard().canActivate(context)).rejects.toMatchObject({
      status: 401,
    });
  });

  it('rejects a token that fails verification', async () => {
    const context = contextFor({ authorization: 'Bearer not-a-jwt' });
    await expect(guard().canActivate(context)).rejects.toMatchObject({
      status: 401,
    });
  });
});
