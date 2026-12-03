import type { Schema } from '../../metadata/types.js';
import { parquetWriteCompression } from '../compression.js';
import { parquetWriteSizes, writeSizedRowGroups } from './size.js';
import { ByteWriter } from './byte-writer.js';
import { finishParquetFile } from './column-fragments.js';
import { ParquetWriter } from './file-writer.js';
import type { FlatParquetRows } from './flat-rows.js';
import { writeGeospatialStatistics } from './geospatial-statistics.js';
import type { WrittenParquetMetadata } from './layout.js';
import { prepareParquetBatch } from './prepare-batch.js';
import type { KeyValue } from '../types.js';

export function encodeParquet(
  schema: Schema,
  input: unknown[],
  properties: Readonly<Record<string, string>> = {},
  deleteFile = false,
): Uint8Array {
  return encodeParquetForRoll(schema, input, properties, deleteFile).bytes;
}

export function encodeParquetMetadata(
  schema: Schema,
  rows: unknown[],
  metadata: readonly KeyValue[],
  properties: Readonly<Record<string, string>> = {},
): Uint8Array {
  return encodeParquetForRoll(
    schema,
    rows,
    properties,
    false,
    undefined,
    metadata,
  ).bytes;
}

export function encodeParquetForRoll(
  schema: Schema,
  input: unknown[] | FlatParquetRows,
  properties: Readonly<Record<string, string>> = {},
  deleteFile = false,
  fileLimit?: bigint,
  metadata?: readonly KeyValue[],
): { bytes: Uint8Array; metadata: WrittenParquetMetadata } {
  const compression = parquetWriteCompression(properties, deleteFile);
  const sizes = parquetWriteSizes(properties, deleteFile);
  if (
    fileLimit !== undefined &&
    !sizes.trackUncompressed &&
    fileLimit < sizes.rowGroupSize
  ) {
    sizes.rowGroupSize = fileLimit;
  }
  const rowCount = input.length;
  const {
    fileschema,
    crsDefinitions,
    geospatial,
    shreddedVariants,
    columnData,
  } = prepareParquetBatch(schema, input, properties, deleteFile);
  const initialBytes = Math.min(
    4096, Math.max(1024, rowCount * fileschema.length * 4),
  );
  const rawBinary = rowCount >= 4_096 &&
    compression.file.codec === 'UNCOMPRESSED' &&
    fileschema.some(({ type, logical_type: logicalType }) =>
      type === 'BYTE_ARRAY' && logicalType === undefined,
    );
  const bytes = new ByteWriter(
    initialBytes, rawBinary ? 16 * 1024 * 1024 : undefined,
  );
  const kvMetadata: KeyValue[] = Array.from(crsDefinitions, ([key, value]) => ({
    key,
    value,
  }));
  if (metadata) {
    kvMetadata.push(...metadata);
  }
  const writer = new ParquetWriter({
    writer: bytes,
    schema: fileschema,
    ...compression.file,
    ...(kvMetadata.length ? { kvMetadata } : {}),
  });
  writeSizedRowGroups(writer, bytes, columnData, rowCount, sizes, properties, {
    geospatial,
    shreddedVariants,
    columnCompression: compression.forColumn,
    fileLimit,
  });
  if (geospatial.size) {
    writeGeospatialStatistics(
      writer.rowGroups,
      fileschema,
      columnData,
      properties,
    );
  }
  finishParquetFile(writer, columnData, properties);
  return {
    bytes: new Uint8Array(bytes.takeBuffer()),
    metadata: {
      schema: fileschema,
      row_groups: writer.rowGroups,
      num_rows: writer.rowCount,
    },
  };
}
