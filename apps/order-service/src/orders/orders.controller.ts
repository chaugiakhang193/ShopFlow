import {
  BadGatewayException,
  Body,
  ConflictException,
  Controller,
  HttpStatus,
  InternalServerErrorException,
  NotFoundException,
  Post,
  UseInterceptors,
} from '@nestjs/common';
import { CreateOrderDto } from './create-order.dto.js';
import { ExactOrderBodyInterceptor } from './exact-order-body.interceptor.js';
import type { ConfirmedOrder, CreateOrderOutcome } from './orders.service.js';
import { OrdersService } from './orders.service.js';

@Controller('orders')
export class OrdersController {
  constructor(private readonly ordersService: OrdersService) {}

  @Post()
  @UseInterceptors(ExactOrderBodyInterceptor)
  async create(@Body() dto: CreateOrderDto): Promise<ConfirmedOrder> {
    let outcome: CreateOrderOutcome;
    try {
      outcome = await this.ordersService.create(dto);
    } catch (error) {
      // boundary.call has already logged the failure with its stack.
      throw new InternalServerErrorException(undefined, { cause: error });
    }
    // Business answers become HTTP exceptions here, after the service call,
    // so nothing in the catch block above swallows them.
    switch (outcome.kind) {
      case 'sku-not-found':
        throw new NotFoundException({
          statusCode: HttpStatus.NOT_FOUND,
          code: 'SKU_NOT_FOUND',
          message: `sku ${dto.sku} does not exist`,
        });
      case 'insufficient-stock':
        throw new ConflictException({
          statusCode: HttpStatus.CONFLICT,
          code: 'INSUFFICIENT_STOCK',
          message: `not enough stock left for sku ${dto.sku}`,
        });
      case 'payment-failed':
        throw new BadGatewayException({
          statusCode: HttpStatus.BAD_GATEWAY,
          code: 'PAYMENT_FAILED',
          message: `payment for order ${outcome.orderId} failed`,
          orderId: outcome.orderId,
        });
      case 'created':
        return outcome.order;
    }
  }
}
