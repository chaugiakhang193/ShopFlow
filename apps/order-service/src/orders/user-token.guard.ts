import {
  type CanActivate,
  type ExecutionContext,
  Inject,
  Injectable,
  UnauthorizedException,
} from '@nestjs/common';
import type { JwtOptions } from '@shopflow/auth';
import { verifyUserToken } from '@shopflow/auth';
import type { Request } from 'express';
import { JWT_OPTIONS } from './auth-tokens.js';

export interface RequestUser {
  sub: string;
}

// Express leaves the user property to auth middlewares, which attach it
// by module augmentation. The guard is that middleware here.
declare module 'express-serve-static-core' {
  interface Request {
    user?: RequestUser;
  }
}

const BEARER_SCHEME = 'bearer';

@Injectable()
export class UserTokenGuard implements CanActivate {
  constructor(@Inject(JWT_OPTIONS) private readonly jwtOptions: JwtOptions) {}

  /**
   * canActivate verifies the Authorization header before any handler or
   * interceptor runs. The verified subject lands on request.user, and the
   * handler reads it from there. The 401 body names only the missing or
   * the malformed case: why a token failed is a detail the client cannot
   * act on and an attacker can.
   */
  async canActivate(context: ExecutionContext): Promise<boolean> {
    const request = context.switchToHttp().getRequest<Request>();
    const [scheme, token] = (request.header('authorization') ?? '').split(' ');
    if (
      scheme.toLowerCase() !== BEARER_SCHEME ||
      token === undefined ||
      token === ''
    ) {
      throw new UnauthorizedException({
        statusCode: 401,
        code: 'MISSING_USER_TOKEN',
        message: 'the request must carry an Authorization Bearer token',
      });
    }
    try {
      const user = await verifyUserToken(token, this.jwtOptions.secret);
      request.user = { sub: user.sub } satisfies RequestUser;
    } catch {
      throw new UnauthorizedException({
        statusCode: 401,
        code: 'INVALID_USER_TOKEN',
        message: 'the user token is missing, expired or malformed',
      });
    }
    return true;
  }
}
