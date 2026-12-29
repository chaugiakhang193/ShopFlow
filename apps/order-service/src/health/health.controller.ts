import {
  Controller,
  Get,
  Inject,
  ServiceUnavailableException,
} from '@nestjs/common';
import type { Boundary } from '@shopflow/boundary';
import type { BrokerState } from '@shopflow/messaging';
import { DataSource } from 'typeorm';
import { BOUNDARY } from '../observability/tokens.js';
import { OrderEventPublisher } from '../orders/order-event-publisher.js';

export interface HealthStatus {
  status: 'ok' | 'degraded';
  database: 'up';
  broker: BrokerState;
}

@Controller('health')
export class HealthController {
  constructor(
    private readonly dataSource: DataSource,
    private readonly publisher: OrderEventPublisher,
    @Inject(BOUNDARY) private readonly boundary: Boundary,
  ) {}

  /**
   * check answers 503 only when the database is down. Without a broker the
   * service still reads orders, and a 503 would make a load balancer stop
   * those reads too. The body then says degraded.
   */
  @Get()
  async check(): Promise<HealthStatus> {
    const broker = this.publisher.brokerState;
    try {
      await this.boundary.call('postgres.ping', {}, () =>
        this.dataSource.query('SELECT 1'),
      );
    } catch (error) {
      // boundary.call has already logged the failure with its stack.
      throw new ServiceUnavailableException(
        { status: 'error', database: 'down', broker },
        { cause: error },
      );
    }
    return {
      status: broker === 'up' ? 'ok' : 'degraded',
      database: 'up',
      broker,
    };
  }
}
