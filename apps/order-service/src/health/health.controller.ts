import {
  Controller,
  Get,
  Inject,
  ServiceUnavailableException,
} from '@nestjs/common';
import type { Boundary } from '@shopflow/boundary';
import { DataSource } from 'typeorm';
import { BOUNDARY } from '../observability/tokens.js';

export interface HealthStatus {
  status: 'ok';
  database: 'up';
}

@Controller('health')
export class HealthController {
  constructor(
    private readonly dataSource: DataSource,
    @Inject(BOUNDARY) private readonly boundary: Boundary,
  ) {}

  @Get()
  async check(): Promise<HealthStatus> {
    try {
      await this.boundary.call('postgres.ping', {}, () =>
        this.dataSource.query('SELECT 1'),
      );
    } catch (error) {
      // boundary.call has already logged the failure with its stack.
      throw new ServiceUnavailableException(
        { status: 'error', database: 'down' },
        { cause: error },
      );
    }
    return { status: 'ok', database: 'up' };
  }
}
