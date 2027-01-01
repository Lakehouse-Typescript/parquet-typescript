import { readColumnBatches } from './public-batches.js';
import { BinaryOutput } from './public-binary.js';
import { IcebergError } from './errors.js';
import {
  decodeParquetFile,
  decodeParquetFileRows,
} from './parquet/read/decode.js';
import type { ParquetFileReadOptions } from './parquet/read/decode.js';
import { parquetFooterReadWindow } from './parquet/read/opening-range.js';
import type { ParquetFilter } from './filter-types.js';
import { prepareFilter } from './public-filter.js';
import { FlatParquetRows } from './parquet/write/flat-rows.js';
import {
  encodeParquetMetadata, ParquetBatchEncoder,
} from './parquet/write/index.js';
import {
  emptySchema, prepareProjection, readSchema, writeSchema,
} from './public-schema.js';
import type {
  ParquetColumn, ParquetColumnBatch, ParquetRow, ParquetSchema, ParquetVector,
} from './schema-types.js';
import type { FileMetaData, SchemaTree } from './parquet/types.js';
import type { RangeFile } from './io/range-file.js';
import {
  copyReadLimits, readLimit, type ParquetReadLimits,
} from './io/read-limits.js';
import { parquetEncodingPrefix } from './metadata/column-properties.js';
import { hasBounds } from './metrics/bounds-values.js';
import { copyWriteRow } from './write/copy-row.js';

export type {
  ParquetColumn,
  ParquetColumnBatch,
  ParquetField,
  ParquetRow,
  ParquetSchema,
  ParquetType,
  ParquetVector,
} from './schema-types.js';
export type { ParquetFilter } from './filter-types.js';
export type {
  FileMetaData as ParquetFileMetadata,
  RowGroup as ParquetRowGroup,
  SchemaElement as ParquetSchemaElement,
  SchemaTree as ParquetSchemaTree,
} from './parquet/types.js';
export type {
  ParquetReadAheadLimitOptions,
  ParquetReadLimitOptions,
  ParquetReadLimits,
  RangeReadLimitOptions,
} from './io/read-limits.js';
export type { RangeFile } from './io/range-file.js';
export { ParquetError, IcebergError, getIcebergErrorCode } from './errors.js';
export type { IcebergErrorCode as ParquetErrorCode } from './errors.js';

export {
  ParquetReadLimitError, isParquetReadLimitError, validateParquetReadLimits,
} from './io/read-limits.js';

/** Supported output units for legacy INT96 timestamps, default first. */
export const int96Units = Object.freeze(['us', 'ns'] as const);

export interface ParquetReadOptions {
  /** Legacy INT96 timestamps default to microseconds. Use ns for exact nanosecond ticks. */
  int96Unit?: typeof int96Units[number];
  /** Strings select names. Paths select struct fields through any lists. */
  columns?: readonly ParquetColumn[];
  /** Merge adjacent reads while keeping gaps between selected chunks out. */
  exactRanges?: boolean;
  /** Filter before projection and limit using row-group and page statistics. */
  filter?: ParquetFilter;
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

function readOptions(
  options: ParquetReadOptions, columnar = false,
) {
  const supported = new Set([
    'columns', 'filter', 'limit', 'signal', 'readLimits', 'rowGroupConcurrency',
    'exactRanges', 'int96Unit',
  ]);
  for (const key of Object.keys(options)) {
    if (!supported.has(key)) {
      throw new IcebergError(
        'INVALID_ARGUMENT', `Unsupported Parquet read option: ${key}`,
      );
    }
  }
  const { limit, signal, rowGroupConcurrency, int96Unit = 'us' } = options;
  if (!int96Units.includes(int96Unit)) {
    throw new IcebergError('INVALID_ARGUMENT', 'int96Unit must be us or ns');
  }
  const readLimits = copyReadLimits(options.readLimits);
  if (options.exactRanges !== undefined &&
    typeof options.exactRanges !== 'boolean') {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'exactRanges must be a boolean',
    );
  }
  const projection = prepareProjection(options.columns);
  const exactRanges = projection?.nested || options.exactRanges;
  const columns = projection?.names;
  const filter = options.filter === undefined
    ? undefined : prepareFilter(options.filter, columns, columnar);
  const binary = new BinaryOutput();
  const settings: ParquetFileReadOptions = {
    binary,
    ...(filter && {
      parquetPruning: filter.pruning,
      selectRow: filter.selectRow,
    }),
    ...((filter || columns?.length === 0 || exactRanges) &&
      { parquetFooterWindow: 8 }),
    ...(exactRanges && { parquetExactRanges: true }),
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
      const schema = readSchema(
        tree, filter?.columns ?? columns, projection?.nested, int96Unit,
      );
      filter?.bind(schema);
      binary.bind(schema.fields, columns?.length);
      return schema;
    },
  };
  return { settings, columns, binary };
}

/** A length-based source shared by the file, metadata and streaming readers. */
export interface ParquetReadRangeSource {
  readonly size: number;
  readRange(
    offset: number, length: number, signal?: AbortSignal,
  ): Uint8Array | Promise<Uint8Array>;
}

export type RangeSource = ParquetReadRangeSource;
export type ParquetInput =
  | Uint8Array | ArrayBuffer | RangeFile | ParquetReadRangeSource;

function asRangeFile(input: ParquetInput): RangeFile {
  if ('read' in input || 'readRange' in input) {
    const size = input.size;
    if (!Number.isSafeInteger(size) || size < 0) {
      throw new IcebergError('INVALID_ARGUMENT', 'Invalid Parquet source size');
    }
    return {
      size,
      async read(offset, length, signal) {
        const bytes = 'read' in input
          ? await input.read(offset, length, signal)
          : await input.readRange(offset, length, signal);
        if (!(bytes instanceof Uint8Array) || bytes.byteLength !== length) {
          throw new IcebergError(
            'INVALID_RESPONSE',
            `Expected ${length} bytes from Parquet source at ${offset}`,
          );
        }
        return bytes;
      },
    };
  }
  const bytes = input instanceof Uint8Array ? input : new Uint8Array(input);
  return {
    size: bytes.byteLength,
    async read(offset: number, length: number) {
      return bytes.subarray(offset, offset + length);
    },
  };
}

export interface ParquetMetadata {
  readonly rowCount: bigint;
  readonly footerBytes: number;
  readonly createdBy?: string;
  readonly rowGroups: readonly {
    readonly rowCount: bigint;
    readonly uncompressedBytes: bigint;
  }[];
}

export interface ParquetMetadataOptions {
  readonly signal?: AbortSignal;
  readonly readLimits?: Pick<
    ParquetReadLimits,
    'parquetFooterBytes' | 'inFlightReadBytes'
  >;
}

async function readFileMetadata(
  input: ParquetInput,
  options: ParquetMetadataOptions,
  footerWindow?: number,
): Promise<FileMetaData> {
  const { signal } = options;
  signal?.throwIfAborted();
  const readLimits = copyReadLimits(options.readLimits);
  const { readParquetFooter } = await import('./parquet/read/footer.js');
  const { bufferRangeFile, withRangeReadSignal } =
    await import('./io/file-io.js');
  const { withRangeReadBudget } = await import('./io/read-budget.js');
  const ranges = withRangeReadBudget(
    asRangeFile(input),
    readLimits?.inFlightReadBytes,
  );
  const window = parquetFooterReadWindow(
    ranges.size, footerWindow, readLimits?.inFlightReadBytes,
  );
  const { metadata } = await readParquetFooter(
    withRangeReadSignal(bufferRangeFile(ranges), signal),
    undefined, window, true, false, readLimits?.parquetFooterBytes,
  );
  signal?.throwIfAborted();
  return metadata;
}

/** Physical file metadata and its schema tree. */
export interface ParquetFileLayout {
  readonly metadata: FileMetaData;
  readonly tree: SchemaTree;
}

/** Read the header, trailer and footer to inspect and plan a scan. */
export async function readParquetLayout(
  input: ParquetInput,
  options: ParquetMetadataOptions = {},
): Promise<ParquetFileLayout> {
  const metadata = await readFileMetadata(input, options, 8);
  const { parquetSchema } = await import('./parquet/schema.js');
  return { metadata, tree: parquetSchema(metadata) };
}

/** Read the file summary without decoding data pages. */
export async function readParquetMetadata(
  input: ParquetInput,
  options: ParquetMetadataOptions = {},
): Promise<ParquetMetadata> {
  const metadata = await readFileMetadata(input, options);
  return {
    rowCount: metadata.num_rows,
    footerBytes: metadata.metadata_length,
    ...(metadata.created_by === undefined
      ? {}
      : { createdBy: metadata.created_by }),
    rowGroups: metadata.row_groups.map(group => ({
      rowCount: group.num_rows,
      uncompressedBytes: group.total_byte_size,
    })),
  };
}

// A nested path contributes its top-level field to each output row.
type RootName<C extends ParquetColumn> = C extends string ? C : C[0];
// A union in one slot selects a single root at runtime.
// A string or template index signature also accepts an empty object.
type FixedName<Name extends string, All extends string = Name> =
  Name extends unknown
    ? [All] extends [Name]
      ? Record<never, never> extends Record<Name, unknown> ? never : Name
      : never
    : never;
// Tuple keys cover the fixed prefix. Peel off fixed names after a spread.
type FixedSuffix<C extends readonly ParquetColumn[]> =
  number extends C['length']
    ? C extends readonly [
      ...infer Rest extends ParquetColumn[], infer Last extends ParquetColumn,
    ] ? FixedName<RootName<Last>> | FixedSuffix<Rest> : never
    : never;
type FixedNames<C extends readonly ParquetColumn[]> = {
  [I in keyof C]: I extends `${number}` ? FixedName<RootName<C[I]>> : never
}[number] | FixedSuffix<C>;

// Distribute over conditional column lists before extracting their keys.
type Projected<C extends readonly ParquetColumn[], Value> =
  C extends unknown
    ? Partial<Record<RootName<C[number]>, Value>> &
      Record<FixedNames<C>, Value>
    : never;

type ProjectedBatch<C extends readonly ParquetColumn[]> =
  Omit<ParquetColumnBatch, 'columns'> & {
    readonly columns: Readonly<Projected<C, ParquetVector>>;
  };

export function readParquet<const C extends readonly ParquetColumn[]>(
  input: ParquetInput,
  options: Omit<ParquetReadOptions, 'columns'> & { columns: C },
): Promise<Projected<C, unknown>[]>;
export function readParquet(
  input: ParquetInput,
  options?: ParquetReadOptions,
): Promise<ParquetRow[]>;
export function readParquet(
  input: ParquetInput,
  options: ParquetReadOptions = {},
): Promise<ParquetRow[]> {
  return decodeParquetFileRows(
    asRangeFile(input),
    emptySchema,
    readOptions(options).settings,
  );
}

export function streamParquet<const C extends readonly ParquetColumn[]>(
  file: ParquetInput,
  options: Omit<ParquetReadOptions, 'columns'> & { columns: C },
): AsyncIterable<Projected<C, unknown>>;
export function streamParquet(
  file: ParquetInput,
  options?: ParquetReadOptions,
): AsyncIterable<ParquetRow>;
export function streamParquet(
  file: ParquetInput,
  options: ParquetReadOptions = {},
): AsyncIterable<ParquetRow> {
  return decodeParquetFile(
    asRangeFile(file), emptySchema, readOptions(options).settings,
  );
}

export interface ParquetBatchReadOptions extends ParquetReadOptions {
  /** Maximum rows per batch. Defaults to 8192. */
  batchRows?: number;
}

/** Read independent column vectors in file order. */
export function streamParquetBatches<const C extends readonly ParquetColumn[]>(
  file: ParquetInput,
  options: Omit<ParquetBatchReadOptions, 'columns'> & { columns: C },
): AsyncGenerator<ProjectedBatch<C>, void, unknown>;
export function streamParquetBatches(
  file: ParquetInput,
  options?: ParquetBatchReadOptions,
): AsyncGenerator<ParquetColumnBatch, void, unknown>;
export function streamParquetBatches(
  file: ParquetInput,
  options: ParquetBatchReadOptions = {},
): AsyncGenerator<ParquetColumnBatch, void, unknown> {
  const { batchRows = 8192, ...read } = options;
  checkBatchRows(batchRows);
  const { settings, columns, binary } = readOptions(read, true);
  return readColumnBatches(
    asRangeFile(file), emptySchema, settings, batchRows, columns, binary,
  );
}

function checkBatchRows(batchRows: number): void {
  if (!Number.isSafeInteger(batchRows) || batchRows < 1) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'batchRows must be a positive safe integer',
    );
  }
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
export { isParquetError } from './errors.js';
export * from './geo/index.js';
