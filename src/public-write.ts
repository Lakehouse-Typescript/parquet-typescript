import { IcebergError } from './errors.js';
import { FlatParquetRows } from './parquet/write/flat-rows.js';
import {
  encodeParquetMetadata, ParquetBatchEncoder,
} from './parquet/write/index.js';
import { writeSchema } from './public-schema.js';
import type { ParquetSchema } from './schema-types.js';
import { checkBatchRows } from './batch-size.js';
import { parquetEncodingPrefix } from './metadata/column-properties.js';
import { hasBounds } from './metrics/bounds-values.js';
import { copyWriteRow } from './write/copy-row.js';

export type ParquetColumnEncoding =
  | 'plain'
  | 'byte-stream-split'
  | 'delta-binary-packed'
  | 'delta-length-byte-array'
  | 'delta-byte-array'
  | 'alp';

export interface ParquetWriteOptions {
  /** UTF-8 file key/value metadata, written once at the end of a stream. */
  metadata?: Readonly<Record<string, string>>;
  compression?:
    | 'uncompressed'
    | 'snappy'
    | 'gzip'
    | 'zstd'
    | 'brotli'
    | 'lzo'
    | 'lz4'
    | 'lz4_raw';
  compressionLevel?: number;
  rowGroupSizeBytes?: number;
  /** Maximum rows per group, in addition to the byte budget. */
  rowGroupRowLimit?: number;
  pageVersion?: 'v1' | 'v2';
  pageSizeBytes?: number;
  pageRowLimit?: number;
  columnEncodings?: Readonly<Record<string, ParquetColumnEncoding>>;
  /** Write an adaptively sized Bloom filter per row group for these columns. */
  bloomFilterColumns?: readonly string[];
}

function writeProperties(
  schema: ParquetSchema, options: ParquetWriteOptions,
): Record<string, string> {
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
    ['row-group-row-limit', options.rowGroupRowLimit],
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
  const columns = options.bloomFilterColumns;
  if (columns !== undefined) {
    if (!Array.isArray(columns) ||
        columns.some(name => typeof name !== 'string') ||
        new Set(columns).size !== columns.length) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Expected an array of unique Bloom filter columns',
      );
    }
    properties['write.parquet.bloom-filter-adaptive-enabled'] = 'true';
    const types = new Map(schema.map(field => [field.name, field.type]));
    for (const name of columns) {
      const type = types.get(name);
      if (typeof type !== 'string' || type === 'boolean' || !hasBounds(type)) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Unsupported Parquet Bloom filter column: ${name}`,
        );
      }
      properties['write.parquet.bloom-filter-enabled.column.' + name] = 'true';
    }
  }
  return properties;
}

function fileMetadata({ metadata }: ParquetWriteOptions) {
  if (metadata === undefined) {return [];}
  if (!metadata || typeof metadata !== 'object' || Array.isArray(metadata)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected a metadata object');
  }
  return Object.entries(metadata).map(([key, value]) => {
    if (typeof value !== 'string') {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Expected string metadata for ' + key,
      );
    }
    return { key, value };
  });
}

export function writeParquet(
  schema: ParquetSchema,
  rows: readonly Record<string, unknown>[],
  options: ParquetWriteOptions = {},
): Uint8Array {
  return encodeParquetMetadata(
    writeSchema(schema), [...rows], fileMetadata(options),
    writeProperties(schema, options),
  );
}

export interface ParquetStreamWriteOptions extends ParquetWriteOptions {
  batchRows?: number;
  signal?: AbortSignal;
}

/** Writes a Parquet file in chunks, retaining the batch and footer metadata. */
export async function* writeParquetStream(
  schema: ParquetSchema,
  rows: AsyncIterable<Record<string, unknown>> |
    Iterable<Record<string, unknown>>,
  options: ParquetStreamWriteOptions = {},
): AsyncGenerator<Uint8Array> {
  const batchRows = options.batchRows ?? 8192;
  checkBatchRows(batchRows);
  options.signal?.throwIfAborted();
  const internalSchema = writeSchema(schema);
  const properties = writeProperties(schema, options);
  const encoder = new ParquetBatchEncoder(internalSchema, properties);
  const batch: FlatParquetRows | Record<string, unknown>[] =
    FlatParquetRows.forSchema(internalSchema) ?? [];
  let written = false;
  const append = () => {
    const result = encoder.append(batch);
    if (!result) {
      throw new IcebergError(
        'INVALID_OPERATION', 'Unable to encode Parquet batch',
      );
    }
    if (Array.isArray(batch)) {
      batch.length = 0;
    } else {
      batch.clear(false);
    }
    return result.bytes;
  };
  for await (const row of rows) {
    options.signal?.throwIfAborted();
    // The source can reuse the row and its buffers as soon as it resumes.
    if (Array.isArray(batch)) {
      batch.push(copyWriteRow(row));
    } else {
      batch.push(row, false);
    }
    if (batch.length >= batchRows) {
      yield append();
      written = true;
    }
  }
  options.signal?.throwIfAborted();
  if (batch.length) {
    yield append();
    written = true;
  }
  if (!written) {
    yield encodeParquetMetadata(
      internalSchema, [], fileMetadata(options), properties,
    );
    return;
  }
  yield encoder.finish(fileMetadata(options)).bytes;
}
