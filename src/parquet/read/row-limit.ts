import { IcebergError } from '../../errors.js';
import type { LongLike } from '../../metadata/types.js';
import { asLong } from '../../metadata/values.js';

export function scanLimit(limit: LongLike | undefined): LongLike | undefined {
  if (typeof limit === 'bigint') {
    if (limit < 0n) {
      throw new IcebergError('INVALID_ARGUMENT', 'limit must be nonnegative');
    }
    const count = asLong(limit, 'limit');
    return count <= Number.MAX_SAFE_INTEGER ? Number(count) : count;
  }
  if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 0)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'limit must be a non-negative safe integer',
    );
  }
  return limit;
}

export class ScanRowLimit {
  private count: LongLike;

  constructor(limit?: LongLike) {
    this.count = scanLimit(limit) ?? Infinity;
  }

  get remaining(): number {
    return typeof this.count === 'number'
      ? this.count
      : Math.min(Number(this.count), Number.MAX_SAFE_INTEGER);
  }

  consume(rows: number): void {
    this.count = typeof this.count === 'bigint'
      ? this.count - BigInt(rows)
      : this.count - rows;
  }
}
