import { cancellableReadIterator } from './io/file-io.js';
import type { RangeFile } from './io/range-file.js';
import type { Schema } from './metadata/types.js';
import type { BinaryOutput } from './public-binary.js';
import { readParquetInputs } from './parquet/read/decode.js';
import type { ParquetFileReadOptions } from './parquet/read/decode.js';
import type { RowBatch, RowBatchColumns } from './rows/batches.js';
import type { ParquetColumnBatch } from './schema-types.js';

type Vector = ParquetColumnBatch['columns'][string];

function vectors(
  names: readonly string[], values: readonly Vector[], count: number,
): ParquetColumnBatch {
  return {
    rowCount: count,
    columns: Object.fromEntries(names.map((name, i) => [name, values[i]!])),
  };
}

function columnSelection(
  cursor: RowBatchColumns, options: ParquetFileReadOptions,
) {
  const select = options.selectRow;
  if (!select) {return;}
  // A page filter can express just one necessary condition of a larger
  // predicate. Only a fully bound single-column filter can decide a row.
  const scalar = options.parquetPruning?.columnFilter;
  const key = scalar ? cursor.names.indexOf(scalar.field.name) : -1;
  if (scalar && key >= 0) {
    return {
      direct: cursor.directInts,
      matches(values: readonly Vector[], position: number) {
        return scalar.matchesValue(values[key]![position]);
      },
    };
  }
  const probe: Record<string, unknown> = Object.create(null);
  return {
    direct: undefined,
    matches(values: readonly Vector[], position: number) {
      for (const [j, name] of cursor.names.entries()) {
        probe[name] = values[j]![position];
      }
      return select(probe, position) !== undefined;
    },
  };
}

function* fromColumns(
  cursor: RowBatchColumns, size: number,
  options: ParquetFileReadOptions,
  output: readonly string[] | undefined, signal: AbortSignal,
  limit: number,
): Generator<ParquetColumnBatch> {
  const names = cursor.names;
  // Filter-only fields follow the requested fields in the bound schema.
  const projected = output ?? names;
  const select = columnSelection(cursor, options);
  const direct = select?.direct;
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
    const values = (direct ? projected : names).map(() => [] as unknown[]);
    if (!direct) {cursor.appendTo(values, count);}
    let visible = count;
    if (select) {
      const input = direct ?? values;
      const start = direct ? cursor.rowCount - left - count : 0;
      visible = 0;
      for (let i = 0; i < count; i++) {
        const position = start + i;
        if (!select.matches(input, position)) {continue;}
        for (let j = 0; j < projected.length; j++) {
          values[j]![visible] = input[j]![position];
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
  binary: BinaryOutput,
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
        ? fromColumns(cursor, size, options, output, signal, limit)
        : fromRows(input, size, options.selectRow, output, signal, limit);
      for (const batch of batches) {
        remaining?.consume(batch.rowCount);
        binary.batch(batch);
        yield batch;
        signal.throwIfAborted();
      }
    }
  });
}
