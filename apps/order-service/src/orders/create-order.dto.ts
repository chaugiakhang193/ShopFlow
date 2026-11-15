import { IsInt, IsString, Matches, Max, Min } from 'class-validator';

/**
 * One order carries exactly one SKU. The ValidationPipe runs with
 * transform: false, so a JSON string for quantity fails IsInt instead of
 * being coerced into a number, and sku keeps the exact casing the client
 * sent.
 */
export class CreateOrderDto {
  @IsString()
  @Matches(/^[A-Z0-9][A-Z0-9-]{0,31}$/)
  sku!: string;

  @IsInt()
  @Min(1)
  @Max(100)
  quantity!: number;
}
