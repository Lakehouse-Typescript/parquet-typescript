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
import {
  emptySchema, prepareProjection, readSchema,
} from './public-schema.js';
import type {
  ParquetColumn, ParquetColumnBatch, ParquetRow, ParquetVector,
} from './schema-types.js';
import type { FileMetaData, SchemaTree } from './parquet/types.js';
import type { RangeFile } from './io/range-file.js';
import {
  copyReadLimits, readLimit, type ParquetReadLimits,
} from './io/read-limits.js';
import { checkBatchRows } from './batch-size.js';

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
