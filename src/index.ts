import { IcebergError } from './errors.js';
import {
  decodeParquetFile,
  decodeParquetFileRows,
} from './parquet/read/decode.js';
import type { ParquetFileReadOptions } from './parquet/read/decode.js';
import { encodeParquet } from './parquet/write/index.js';
import { emptySchema, readSchema, writeSchema } from './public-schema.js';
import type { ParquetSchema } from './schema-types.js';
import type { RangeFile } from './io/range-file.js';
import type {
  ParquetReadAheadLimitOptions,
  ParquetReadLimitOptions,
  RangeReadLimitOptions,
} from './io/read-limits.js';
import { readLimit } from './io/read-limits.js';
import { parquetEncodingPrefix } from './metadata/column-properties.js';

export type {
  ParquetField,
  ParquetSchema,
  ParquetType,
} from './schema-types.js';
export type { RangeFile } from './io/range-file.js';

export type ParquetReadLimits = ParquetReadLimitOptions &
  ParquetReadAheadLimitOptions & RangeReadLimitOptions;

export interface ParquetReadOptions {
  columns?: readonly string[];
  limit?: number | bigint;
  signal?: AbortSignal;
  readLimits?: ParquetReadLimits;
  rowGroupConcurrency?: number;
}

export type ParquetColumnEncoding =
  | 'plain'
  | 'byte-stream-split'
  | 'delta-binary-packed'
  | 'delta-length-byte-array'
  | 'delta-byte-array'
  | 'alp';

export interface ParquetWriteOptions {
  compression?:
    | 'uncompressed'
    | 'snappy'
    | 'gzip'
    | 'zstd'
    | 'brotli'
    | 'lz4'
    | 'lz4_raw';
  compressionLevel?: number;
  rowGroupSizeBytes?: number;
  pageVersion?: 'v1' | 'v2';
  pageSizeBytes?: number;
  pageRowLimit?: number;
  columnEncodings?: Readonly<Record<string, ParquetColumnEncoding>>;
}

function readOptions(options: ParquetReadOptions): ParquetFileReadOptions {
  const { columns, limit, signal, readLimits, rowGroupConcurrency } = options;
  if (columns && new Set(columns).size !== columns.length) {
    throw new IcebergError('INVALID_ARGUMENT', 'Repeated column in projection');
  }
  return {
    ...(limit !== undefined && { limit }),
    ...(signal && { parquetReadSignal: signal }),
    ...(readLimits && { readLimits }),
    ...(rowGroupConcurrency !== undefined && {
      parquetRowGroupConcurrency: readLimit(
        rowGroupConcurrency, 1, 'rowGroupConcurrency',
      ),
    }),
    resolveSchema(_type, _path, tree) {
      if (!tree) {
        throw new IcebergError(
          'CORRUPT_DATA', 'Parquet reader did not provide its schema',
        );
      }
      return readSchema(tree, columns);
    },
  };
}

export function readParquet(
  input: Uint8Array | RangeFile,
  options: ParquetReadOptions = {},
): Promise<Record<string, unknown>[]> {
  const file = input instanceof Uint8Array ? {
    size: input.byteLength,
    async read(offset: number, length: number) {
      return input.subarray(offset, offset + length);
    },
  } : input;
  return decodeParquetFileRows(file, emptySchema, readOptions(options));
}

export function streamParquet(
  file: RangeFile,
  options: ParquetReadOptions = {},
): AsyncIterable<Record<string, unknown>> {
  return decodeParquetFile(file, emptySchema, readOptions(options));
}

export function writeParquet(
  schema: ParquetSchema,
  rows: readonly Record<string, unknown>[],
  options: ParquetWriteOptions = {},
): Uint8Array {
  const properties: Record<string, string> = {};
  if (options.compression !== undefined) {
    properties['write.parquet.compression-codec'] = options.compression;
  }
  if (options.compressionLevel !== undefined) {
    properties['write.parquet.compression-level'] = String(
      options.compressionLevel,
    );
  }
  const sizes = [
    ['row-group-size-bytes', options.rowGroupSizeBytes],
    ['page-size-bytes', options.pageSizeBytes],
    ['page-row-limit', options.pageRowLimit],
    ['page-version', options.pageVersion],
  ] as const;
  for (const [name, value] of sizes) {
    if (value !== undefined) {
      properties['write.parquet.' + name] = String(value);
    }
  }
  for (const [column, encoding] of Object.entries(
    options.columnEncodings ?? {},
  )) {
    properties[parquetEncodingPrefix + column] = encoding;
  }
  return encodeParquet(writeSchema(schema), [...rows], properties);
}
