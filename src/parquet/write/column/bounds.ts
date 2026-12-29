import { IcebergError } from '../../../errors.js';
import type { DecodedArray } from '../../types.js';
import type { ChunkStatistics } from '../types.js';
import { compareParquetBytes, type ParquetBound } from '../values.js';
import type { PageSpan } from './pages.js';

type Bound = ParquetBound;

export function compare(left: Bound, right: Bound): number {
  if (left instanceof Uint8Array || right instanceof Uint8Array) {
    if (!(left instanceof Uint8Array) || !(right instanceof Uint8Array)) {
      throw new IcebergError('INVALID_ARGUMENT', 'Incompatible Parquet bounds');
    }
    return compareParquetBytes(left, right);
  }
  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
}

export class Bounds {
  lower?: Bound;
  upper?: Bound;
  nulls = 0;
  nans = 0;

  add(value: unknown): void {
    if (value == null) {
      this.nulls++;
    } else if (Number.isNaN(value)) {
      this.nans++;
    } else {
      if (
        typeof value !== 'number' &&
        typeof value !== 'bigint' &&
        typeof value !== 'boolean' &&
        !(value instanceof Uint8Array)
      ) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Invalid Parquet statistics value',
        );
      }
      if (this.lower === undefined || compare(value, this.lower) < 0) {
        this.lower = value;
      }
      if (this.upper === undefined || compare(value, this.upper) > 0) {
        this.upper = value;
      }
    }
  }

  merge(page: Bounds): void {
    if (page.lower !== undefined) {
      this.add(page.lower);
    }
    if (page.upper !== undefined && page.upper !== page.lower) {
      this.add(page.upper);
    }
    this.nulls += page.nulls;
    this.nans += page.nans;
  }

  statistics(floating: boolean, unsigned = false): ChunkStatistics {
    const { lower, upper, nulls, nans } = this;
    if (unsigned) {
      return {
        null_count: BigInt(nulls),
        ...(lower !== undefined && { min_value: signedWord(lower) }),
        ...(upper !== undefined && { max_value: signedWord(upper) }),
      };
    }
    return {
      null_count: BigInt(nulls),
      ...(floating && { nan_count: BigInt(nans) }),
      ...(lower !== undefined && { min_value: lower === 0 ? -0 : lower }),
      ...(upper !== undefined && { max_value: upper === 0 ? 0 : upper }),
    };
  }
}

export function booleanBounds(
  values: DecodedArray,
  { start, end, nullCount }: PageSpan,
  bounds: Bounds,
): void {
  let sawTrue = false;
  let sawFalse = false;
  const bytes = values instanceof Uint8Array;
  for (let row = start; row < end && !(sawTrue && sawFalse); row++) {
    const value = values[row];
    sawTrue ||= value === (bytes ? 1 : true);
    sawFalse ||= value === (bytes ? 0 : false);
  }
  bounds.nulls = nullCount;
  if (sawTrue || sawFalse) {
    bounds.lower = !sawFalse;
    bounds.upper = sawTrue;
  }
}

// UINT32 and UINT64 arrive as signed physical words. Compare logical values
// through page merging and ordering, then restore their bits for the footer.
export function unsignedBounds(
  values: DecodedArray,
  { start, end }: PageSpan,
  page: Bounds,
): void {
  for (let i = start; i < end; i++) {
    const value = values[i];
    if (typeof value === 'number') {
      page.add(value >>> 0);
    } else if (typeof value === 'bigint') {
      page.add(BigInt.asUintN(64, value));
    } else {
      page.add(value);
    }
  }
}

function signedWord(value: Bound): Bound {
  return typeof value === 'bigint'
    ? BigInt.asIntN(64, value)
    : Number(value) | 0;
}

export function int32Bounds(
  values: DecodedArray,
  start: number,
  end: number,
  bounds: Bounds,
): void {
  let lower = Infinity;
  let upper = -Infinity;
  if (values instanceof Int32Array) {
    for (let index = start; index < end; index++) {
      const value = values[index] ?? NaN;
      if (value < lower) {
        lower = value;
      }
      if (value > upper) {
        upper = value;
      }
    }
  } else {
    for (let index = start; index < end; index++) {
      const value = values[index];
      if (typeof value === 'number' && (value | 0) === value) {
        if (value < lower) {
          lower = value;
        }
        if (value > upper) {
          upper = value;
        }
      } else {
        bounds.add(value);
      }
    }
  }
  if (lower !== Infinity) {
    bounds.add(lower);
    if (upper !== lower) {
      bounds.add(upper);
    }
  }
}

export function floatingBounds(
  values: DecodedArray,
  { start, end }: PageSpan,
  bounds: Bounds,
): void {
  let lower = Infinity;
  let upper = -Infinity;
  let numbers = 0;
  for (let index = start; index < end; index++) {
    const value = values[index];
    if (typeof value !== 'number') {
      bounds.add(value);
    } else if (Number.isNaN(value)) {
      bounds.nans++;
    } else {
      numbers++;
      if (value < lower) {
        lower = value;
      }
      if (value > upper) {
        upper = value;
      }
    }
  }
  if (numbers) {
    bounds.add(lower);
    if (upper !== lower) {
      bounds.add(upper);
    }
  }
}
