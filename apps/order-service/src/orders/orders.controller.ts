import {
  BadRequestException,
  Body,
  Controller,
  Get,
  HttpCode,
  HttpStatus,
  InternalServerErrorException,
  NotFoundException,
  Param,
  Post,
  Res,
  ServiceUnavailableException,
  UseGuards,
  UseInterceptors,
} from '@nestjs/common';
import type { Response } from 'express';
import { CreateOrderDto } from './create-order.dto.js';
import { CurrentUser } from './current-user.decorator.js';
import { ExactOrderBodyInterceptor } from './exact-order-body.interceptor.js';
import type { RequestUser } from './user-token.guard.js';
import { UserTokenGuard } from './user-token.guard.js';
import type { AcceptedOrder, CreateOrderOutcome } from './orders.service.js';
import { OrdersService } from './orders.service.js';
import type { OrderRow } from './orders.repository.js';

// RFC 9562 reads UUID hex digits in either case, and Postgres accepts
// both on input.
const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

@Controller('orders')
export class OrdersController {
  constructor(private readonly ordersService: OrdersService) {}

  @Post()
  @HttpCode(HttpStatus.ACCEPTED)
  @UseGuards(UserTokenGuard)
  @UseInterceptors(ExactOrderBodyInterceptor)
  async create(
    @Body() dto: CreateOrderDto,
    @CurrentUser() user: RequestUser,
    @Res({ passthrough: true }) res: Response,
  ): Promise<AcceptedOrder> {
    let outcome: CreateOrderOutcome;
    try {
      outcome = await this.ordersService.create(dto, user.sub);
    } catch (error) {
      // boundary.call has already logged the failure with its stack.
      throw new InternalServerErrorException(undefined, { cause: error });
    }
    // Business answers become HTTP exceptions here, after the service call,
    // so nothing in the catch block above swallows them.
    switch (outcome.kind) {
      case 'broker-unavailable':
        throw new ServiceUnavailableException({
          statusCode: HttpStatus.SERVICE_UNAVAILABLE,
          code: 'BROKER_UNAVAILABLE',
          message:
            'orders cannot be accepted while RabbitMQ is unavailable, and this one was not stored',
        });
      case 'sku-not-found':
        throw new NotFoundException({
          statusCode: HttpStatus.NOT_FOUND,
          code: 'SKU_NOT_FOUND',
          message: `sku ${dto.sku} does not exist`,
        });
      case 'publish-failed':
        throw new ServiceUnavailableException({
          statusCode: HttpStatus.SERVICE_UNAVAILABLE,
          code: 'ORDER_EVENT_NOT_PUBLISHED',
          // A connection can break after the broker took the event and
          // before its confirm arrived.
          message: `RabbitMQ did not confirm the event of order ${outcome.orderId}, read the order before sending it again`,
          orderId: outcome.orderId,
        });
      case 'accepted':
        res.setHeader('Location', `/orders/${outcome.order.id}`);
        return outcome.order;
    }
  }

  @Get(':id')
  @UseGuards(UserTokenGuard)
  async show(
    @Param('id') id: string,
    @CurrentUser() user: RequestUser,
  ): Promise<OrderRow> {
    if (!UUID_PATTERN.test(id)) {
      throw new BadRequestException({
        statusCode: HttpStatus.BAD_REQUEST,
        code: 'INVALID_ORDER_ID',
        message: 'order id must be a UUID',
      });
    }
    let order: OrderRow | undefined;
    try {
      order = await this.ordersService.find(id, user.sub);
    } catch (error) {
      // boundary.call has already logged the failure with its stack.
      throw new InternalServerErrorException(undefined, { cause: error });
    }
    if (order === undefined) {
      throw new NotFoundException({
        statusCode: HttpStatus.NOT_FOUND,
        code: 'ORDER_NOT_FOUND',
        message: `order ${id} does not exist`,
      });
    }
    return order;
  }
}
