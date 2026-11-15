import {
  BadRequestException,
  type CallHandler,
  type ExecutionContext,
  Injectable,
  type NestInterceptor,
} from '@nestjs/common';
import type { Request } from 'express';
import type { Observable } from 'rxjs';

/**
 * The ExactOrderBodyInterceptor reads the parsed body before the
 * ValidationPipe maps it onto CreateOrderDto. class-transformer drops body
 * keys that name inherited members: __proto__ and constructor are skipped
 * outright, and a key whose value resolves to an inherited function such as
 * toString never reaches the mapped instance either. The whitelist check
 * therefore sees only sku and quantity and cannot reject those keys, so the
 * raw body itself has to be checked for its exact key set.
 */
@Injectable()
export class ExactOrderBodyInterceptor implements NestInterceptor {
  intercept(context: ExecutionContext, next: CallHandler): Observable<unknown> {
    const request = context.switchToHttp().getRequest<Request>();
    if (!hasExactlyOrderKeys(request.body)) {
      throw new BadRequestException('body must carry exactly sku and quantity');
    }
    return next.handle();
  }
}

// Object.keys lists own enumerable keys only, so inherited members never
// satisfy this check, and JSON bodies cannot carry duplicate keys because
// the parser keeps the last occurrence.
function hasExactlyOrderKeys(body: unknown): boolean {
  if (body === null || typeof body !== 'object') {
    return false;
  }
  const keys = Object.keys(body).sort();
  return keys.length === 2 && keys[0] === 'quantity' && keys[1] === 'sku';
}
