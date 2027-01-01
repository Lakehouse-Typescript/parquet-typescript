import { IcebergError, ParquetError } from '../errors.js';
import {
  defaultParquetFooterBytes, maxParquetFooterBytes,
} from '../parquet/format.js';

export interface RangeReadLimitOptions {
  /** Maximum bytes requested by outstanding storage reads. */
  inFlightReadBytes?: number;
}

export interface ParquetReadAheadLimitOptions {
  /** Shared allowance for speculative Parquet ranges and retained buffers. */
  readAheadBufferBytes?: number;
}

export interface AvroReadLimitOptions {
  /** Maximum stored bytes in one Avro object container block. */
  avroStoredBlockBytes?: number;
  /** Maximum decoded bytes in one Avro object container block. */
  avroDecodedBlockBytes?: number;
  /** Maximum records in one Avro object container block. */
  avroBlockRecords?: number;
  /** Maximum array items and map entries across one Avro record. */
  avroCollectionItems?: number;
}

export interface ParquetReadLimitOptions {
  /** Maximum serialized footer bytes per file (default 256 MiB). */
  parquetFooterBytes?: number;
  /** Maximum stored bytes in one Parquet page body. */
  parquetStoredPageBytes?: number;
  /** Maximum uncompressed bytes in one Parquet page body. */
  parquetDecodedPageBytes?: number;
  /** Maximum encoded values in one Parquet data or dictionary page. */
  parquetPageValues?: number;
}

export function parquetFooterLimit(value: unknown): number {
  const limit = readLimit(
    value, defaultParquetFooterBytes, 'parquetFooterBytes',
  );
  if (limit > maxParquetFooterBytes) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `parquetFooterBytes must be at most ${maxParquetFooterBytes}`,
    );
  }
  return limit;
}

export interface OrcReadLimitOptions {
  /** Maximum stored bytes in one ORC stream or metadata section read. */
  orcStoredStreamBytes?: number;
  /** Maximum uncompressed bytes in one ORC stream or metadata section read. */
  orcDecodedStreamBytes?: number;
  /** Maximum entries in an ORC string dictionary. */
  orcDictionaryItems?: number;
  /** Maximum items from one ORC list or map column in a decoded batch. */
  orcCollectionItems?: number;
}

export interface PuffinReadLimitOptions {
  /** Maximum decoded bytes in one Puffin blob, including deletion vectors. */
  puffinBlobBytes?: number;
  /** Maximum decoded bytes in a Puffin footer payload. */
  puffinFooterBytes?: number;
}

export interface ReadLimits extends RangeReadLimitOptions, AvroReadLimitOptions,
  ParquetReadAheadLimitOptions, ParquetReadLimitOptions, OrcReadLimitOptions,
  PuffinReadLimitOptions {
  /** Maximum estimated bytes held by distinct equality-delete keys per scan. */
  equalityDeleteKeyBytes?: number;
}

export type ParquetReadLimits = ParquetReadLimitOptions &
  ParquetReadAheadLimitOptions & RangeReadLimitOptions;

const limitNames = {
  inFlightReadBytes: true,
  readAheadBufferBytes: true,
  parquetFooterBytes: true,
  parquetStoredPageBytes: true,
  parquetDecodedPageBytes: true,
  parquetPageValues: true,
} satisfies Record<keyof ParquetReadLimits, true>;

function isLimitName(name: string): name is keyof ParquetReadLimits {
  return Object.hasOwn(limitNames, name);
}

const knownLimits = Object.keys(limitNames).filter(isLimitName);

/** Check budget names and values while preserving reader defaults. */
export function validateParquetReadLimits(
  limits: unknown,
): asserts limits is ParquetReadLimits | undefined {
  copyReadLimits(limits);
}

export function copyReadLimits(limits: unknown): ParquetReadLimits | undefined {
  if (limits === undefined) {
    return;
  }
  if (!limits || typeof limits !== 'object' || Array.isArray(limits)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected a readLimits object');
  }
  for (const name of Object.keys(limits)) {
    if (!isLimitName(name)) {
      throw new IcebergError('INVALID_ARGUMENT', `Unknown read limit: ${name}`);
    }
  }
  const copy: ParquetReadLimits = {};
  for (const name of knownLimits) {
    if (!(name in limits)) {
      continue;
    }
    const value: unknown = Reflect.get(limits, name);
    if (value !== undefined) {
      copy[name] = name === 'parquetFooterBytes'
        ? parquetFooterLimit(value) : readLimit(value, 1, name);
    }
  }
  return copy;
}

export function captureReadLimits<
  Options extends { readLimits?: ParquetReadLimits | undefined },
>(options: Options): Options {
  const copy = { ...options };
  const limits = Object.hasOwn(copy, 'readLimits')
    ? copy.readLimits : options.readLimits;
  if (limits !== undefined) {
    copy.readLimits = copyReadLimits(limits);
  }
  return copy;
}

export function hasAvroReadLimits(
  limits: AvroReadLimitOptions | undefined,
): boolean {
  return (
    limits?.avroStoredBlockBytes !== undefined ||
    limits?.avroDecodedBlockBytes !== undefined ||
    limits?.avroBlockRecords !== undefined ||
    limits?.avroCollectionItems !== undefined
  );
}

export function hasParquetPageLimits(
  limits: ParquetReadLimitOptions | undefined,
): boolean {
  return (
    limits?.parquetStoredPageBytes !== undefined ||
    limits?.parquetDecodedPageBytes !== undefined ||
    limits?.parquetPageValues !== undefined
  );
}

export function hasOrcReadLimits(
  limits: OrcReadLimitOptions | undefined,
): boolean {
  return (
    limits?.orcStoredStreamBytes !== undefined ||
    limits?.orcDecodedStreamBytes !== undefined ||
    limits?.orcDictionaryItems !== undefined ||
    limits?.orcCollectionItems !== undefined
  );
}

export function readLimit(
  value: unknown,
  fallback: number,
  name: string,
): number {
  if (value === undefined) {
    return fallback;
  }
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `${name} must be a positive safe integer`,
    );
  }
  return value;
}

function limitMessage(
  actual: number | bigint, limit: number, resource: string, unit: string,
): string {
  return `${resource} limit exceeded ` +
    `(${actual} ${unit}, limit ${limit} ${unit})`;
}

/** A measured read exceeded a configured or built-in allowance. */
export class ParquetReadLimitError extends ParquetError<'DATA_SIZE_LIMIT'> {
  constructor(
    readonly resource: string,
    readonly actual: number | bigint,
    readonly limit: number,
    readonly unit = 'bytes',
    /** Public setting for this measurement, when available. */
    readonly limitName?: keyof ParquetReadLimits,
  ) {
    super('DATA_SIZE_LIMIT', limitMessage(actual, limit, resource, unit));
    this.name = 'ParquetReadLimitError';
  }
}

/** Match a measured limit failure, optionally for specific resources. */
export function isParquetReadLimitError<Resource extends string>(
  error: unknown, resource: Resource, ...others: Resource[]
): error is ParquetReadLimitError & { readonly resource: Resource };
export function isParquetReadLimitError(
  error: unknown, ...resources: string[]
): error is ParquetReadLimitError;
export function isParquetReadLimitError(
  error: unknown, ...resources: string[]
): error is ParquetReadLimitError {
  return error instanceof ParquetReadLimitError &&
    (resources.length === 0 || resources.includes(error.resource));
}

export function checkReadLimit(
  actual: number | bigint,
  limit: number,
  resource: string,
  unit = 'bytes',
  limitName?: keyof ParquetReadLimits,
): void {
  if (actual > limit) {
    throw new ParquetReadLimitError(
      resource, actual, limit, unit, limitName,
    );
  }
}

export function checkWriteLimit(
  actual: number | bigint,
  limit: number,
  resource: string,
  unit = 'bytes',
): void {
  if (actual > limit) {
    throw new IcebergError(
      'DATA_SIZE_LIMIT', limitMessage(actual, limit, resource, unit),
    );
  }
}
