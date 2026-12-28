import { cancellableReadIterator } from './io/file-io.js';
import type { RangeFile } from './io/range-file.js';
import type { Schema } from './metadata/types.js';
import { readParquetInputs } from './parquet/read/decode.js';
import type { ParquetFileReadOptions } from './parquet/read/decode.js';
import type { RowBatch, RowBatchColumns } from './rows/batches.js';

type Vector = readonly unknown[] | Int32Array;

export interface ParquetColumnBatch {
  readonly rowCount: number;
  readonly columns: Readonly<Record<string, Vector>>;
}

function vectors(
  names: readonly string[], values: readonly Vector[], count: number,
): ParquetColumnBatch {
  return {
    rowCount: count,
    columns: Object.fromEntries(names.map((name, i) => [name, values[i]!])),
  };
}

function* fromColumns(
  cursor: RowBatchColumns, size: number,
  select: ParquetFileReadOptions['selectRow'],
  output: readonly string[] | undefined, signal: AbortSignal,
  limit: number,
): Generator<ParquetColumnBatch> {
  const names = cursor.names;
  const projected = output ?? names;
  // Filter-only fields follow the requested fields in the bound schema.
  const probe: Record<string, unknown> = Object.create(null);
  let left = cursor.rowCount;
  while (left > 0 && limit > 0) {
    signal.throwIfAborted();
    const count = Math.min(left, size, select ? Infinity : limit);
    left -= count;
    if (!select && cursor.directInts) {
      const offset = cursor.rowCount - left - count;
      const values = cursor.takeOwnedInts?.(count) ??
        cursor.directInts.map(column => column.slice(offset, offset + count));
      limit -= count;
      yield vectors(names, values, count);
      continue;
    }
    const values = names.map(() => [] as unknown[]);
    cursor.appendTo(values, count);
    let visible = count;
    if (select) {
      visible = 0;
      for (let i = 0; i < count; i++) {
        for (const [j, name] of names.entries()) {
          probe[name] = values[j]![i];
        }
        if (!select(probe, i)) {continue;}
        for (let j = 0; j < projected.length; j++) {
          values[j]![visible] = values[j]![i];
        }
        if (++visible === limit) {break;}
      }
      for (const column of values) {column.length = visible;}
    }
    if (visible) {
      limit -= visible;
      yield vectors(projected, values, visible);
    }
  }
  if (!left) {cursor.finish?.();}
}

// Some nested layouts supply an iterable instead of a column cursor.
function* fromRows(
  input: RowBatch, size: number, select: ParquetFileReadOptions['selectRow'],
  output: readonly string[] | undefined, signal: AbortSignal, limit: number,
): Generator<ParquetColumnBatch> {
  let names = output;
  let values: unknown[][] = [];
  let count = 0;
  for (const row of input) {
    signal.throwIfAborted();
    if (select && !select(row, count)) {continue;}
    names ??= Object.keys(row);
    if (!count) {values = names.map(() => []);}
    for (const [i, name] of names.entries()) {values[i]!.push(row[name]);}
    count++;
    if (count === size || count === limit) {
      yield vectors(names, values, count);
      limit -= count;
      if (!limit) {return;}
      count = 0;
    }
  }
  if (count && names) {yield vectors(names, values, count);}
}

export function readColumnBatches(
  file: RangeFile, schema: Schema, options: ParquetFileReadOptions,
  size: number, output: readonly string[] | undefined,
) {
  return cancellableReadIterator(options.parquetReadSignal, async function* (
    signal,
  ) {
    const source = readParquetInputs(file, schema, {
      ...options, parquetReadSignal: signal,
    });
    for await (const { input, remaining } of source) {
      signal.throwIfAborted();
      const cursor = input.readColumns?.(true);
      const limit = remaining?.remaining ?? Infinity;
      const batches = cursor
        ? fromColumns(cursor, size, options.selectRow, output, signal, limit)
        : fromRows(input, size, options.selectRow, output, signal, limit);
      for (const batch of batches) {
        remaining?.consume(batch.rowCount);
        yield batch;
        signal.throwIfAborted();
      }
    }
  });
}
