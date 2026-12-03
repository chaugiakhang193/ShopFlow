import { createParamDecorator, type ExecutionContext } from '@nestjs/common';
import type { Request } from 'express';
import type { RequestUser } from './user-token.guard.js';

/**
 * CurrentUser injects the subject the guard verified. Handlers never read
 * the raw Authorization header, so the token is touched in exactly one
 * place.
 */
export const CurrentUser = createParamDecorator(
  (_data: unknown, context: ExecutionContext): RequestUser | undefined => {
    const request = context.switchToHttp().getRequest<Request>();
    return request.user;
  },
);
