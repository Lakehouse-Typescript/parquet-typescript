import {
  BloomFilterAlgorithmField,
  BloomFilterCompressionField,
  BloomFilterHashField,
  BloomFilterHeaderField,
  ColumnChunkField,
  ColumnIndexField,
  ColumnOrderField,
  DecimalTypeField,
  FileMetaDataField,
  GeographyTypeField,
  GeometryTypeField,
  IntTypeField,
  KeyValueField,
  LogicalTypeField,
  RowGroupField,
  SchemaElementField,
  SortingColumnField,
  TimeTypeField,
  TimeUnitField,
  VariantTypeField,
} from '../thrift-fields.js';
import { IcebergError } from '../../errors.js';
import {
  littleEndian,
  parquetMagicLE,
  parquetConvertedTypes as convertedTypes,
  parquetOrders as orders,
  parquetRepetitions as repetitions,
  parquetTypes as physicalTypes,
} from '../format.js';
import { geographyAlgorithms as edges } from '../../geospatial/index.js';
import type {
  CompressionCodec,
  KeyValue,
  PageLocation,
  SchemaElement,
} from '../types.js';
import type { ByteWriter } from './byte-writer.js';
import { parquetSchemaPaths } from '../layout.js';
import { maxSchemaElements } from '../schema.js';
import {
  Compact, typedList, WireNumber, writeCompactStruct,
} from '../thrift.js';
import type {
  Compressors,
  PageIndexes,
  WrittenRowGroup,
} from './types.js';
import { compressSnappyPage } from '../../compression/snappy-compress.js';
import { columnMetadata } from './column-metadata.js';


function enumId(values: readonly string[], name: string): number {
  const index = values.indexOf(name);
  if (index < 0) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported Parquet enum value ${name}`,
    );
  }
  return index;
}

const timeUnitField = {
  MILLIS: TimeUnitField.millis,
  MICROS: TimeUnitField.micros,
  NANOS: TimeUnitField.nanos,
};

function logicalType(
  logical: SchemaElement['logical_type'],
): Record<string, unknown> | undefined {
  if (!logical) {
    return;
  }
  switch (logical.type) {
    case 'STRING':
      return { [LogicalTypeField.string]: {} };
    case 'MAP':
      return { [LogicalTypeField.map]: {} };
    case 'LIST':
      return { [LogicalTypeField.list]: {} };
    case 'ENUM':
      return { [LogicalTypeField.enum]: {} };
    case 'DECIMAL':
      return {
        [LogicalTypeField.decimal]: {
          [DecimalTypeField.scale]: logical.scale,
          [DecimalTypeField.precision]: logical.precision,
        },
      };
    case 'DATE':
      return { [LogicalTypeField.date]: {} };
    case 'TIME':
    case 'TIMESTAMP': {
      const field =
        logical.type === 'TIME'
          ? LogicalTypeField.time
          : LogicalTypeField.timestamp;
      return {
        [field]: {
          [TimeTypeField.isAdjustedToUTC]: logical.isAdjustedToUTC,
          [TimeTypeField.unit]: { [timeUnitField[logical.unit]]: {} },
        },
      };
    }
    case 'INTEGER':
      return {
        [LogicalTypeField.integer]: {
          [IntTypeField.bitWidth]: new WireNumber(
            Compact.Byte,
            logical.bitWidth,
          ),
          [IntTypeField.isSigned]: logical.isSigned,
        },
      };
    case 'NULL':
      return { [LogicalTypeField.unknown]: {} };
    case 'JSON':
      return { [LogicalTypeField.json]: {} };
    case 'BSON':
      return { [LogicalTypeField.bson]: {} };
    case 'UUID':
      return { [LogicalTypeField.uuid]: {} };
    case 'FLOAT16':
      return { [LogicalTypeField.float16]: {} };
    case 'VARIANT':
      return {
        [LogicalTypeField.variant]: {
          [VariantTypeField.specificationVersion]: new WireNumber(
            Compact.Byte,
            logical.specification_version ?? 1,
          ),
        },
      };
    case 'GEOMETRY':
      return {
        [LogicalTypeField.geometry]: { [GeometryTypeField.crs]: logical.crs },
      };
    case 'GEOGRAPHY':
      return {
        [LogicalTypeField.geography]: {
          [GeographyTypeField.crs]: logical.crs,
          [GeographyTypeField.algorithm]:
            logical.algorithm && enumId(edges, logical.algorithm),
        },
      };
    case 'FILE':
      // Parquet Format 2.14.0 defines FILE as an empty FileType struct.
      return { [LogicalTypeField.file]: {} };
  }
}

function schemaElement(element: SchemaElement): Record<string, unknown> {
  return {
    [SchemaElementField.type]:
      element.type && enumId(physicalTypes, element.type),
    [SchemaElementField.typeLength]: element.type_length,
    [SchemaElementField.repetitionType]:
      element.repetition_type && enumId(repetitions, element.repetition_type),
    [SchemaElementField.name]: element.name,
    [SchemaElementField.numChildren]: element.num_children,
    [SchemaElementField.convertedType]:
      element.converted_type && enumId(convertedTypes, element.converted_type),
    [SchemaElementField.scale]: element.scale,
    [SchemaElementField.precision]: element.precision,
    [SchemaElementField.fieldId]: element.field_id,
    [SchemaElementField.logicalType]: logicalType(element.logical_type),
  };
}

export function writeOffsetIndex(
  writer: ByteWriter,
  pages: readonly PageLocation[],
): void {
  const nextField = 1 << 4;
  writer.appendUint8(nextField | Compact.List);
  const count = pages.length;
  writer.appendUint8((Math.min(count, 15) << 4) | Compact.Struct);
  if (count >= 15) {
    writer.appendVarInt(count);
  }
  for (const page of pages) {
    writer.appendUint8(nextField | Compact.Long);
    writer.appendZigZag(page.offset);
    writer.appendUint8(nextField | Compact.Int);
    writer.appendZigZag(page.compressed_page_size);
    writer.appendUint8(nextField | Compact.Long);
    writer.appendZigZag(page.first_row_index);
    writer.appendUint8(0);
  }
  writer.appendUint8(0);
}

function flatSchemaLeaves(
  schema: readonly SchemaElement[],
): Map<string, SchemaElement> | undefined {
  if (schema.length < 2 || schema.length > maxSchemaElements ||
    schema[0]?.num_children !== schema.length - 1) {
    return;
  }
  const leaves = new Map<string, SchemaElement>();
  for (let index = 1; index < schema.length; index++) {
    const element = schema[index];
    if (!element || (element.num_children ?? 0) !== 0) {
      return;
    }
    leaves.set(element.name, element);
  }
  return leaves;
}

function footerColumnElements(
  schema: SchemaElement[],
): (path: readonly string[]) => SchemaElement | undefined {
  const flat = flatSchemaLeaves(schema);
  if (flat) {
    return (path) => {
      const name = path[0];
      if (path.length === 1 && name !== undefined) {
        return flat.get(name);
      }
    };
  }
  const paths = parquetSchemaPaths(schema);
  return (path) => paths.get(JSON.stringify(path))?.at(-1)?.element;
}

export class ParquetWriter {
  readonly rowGroups: WrittenRowGroup[] = [];
  readonly pendingIndexes: PageIndexes[] = [];
  rowCount = 0n;
  readonly writer: ByteWriter;
  readonly schema: SchemaElement[];
  readonly codec: CompressionCodec;
  readonly compressors: Compressors;
  private readonly kvMetadata: KeyValue[] | undefined;
  private readonly createdBy: string;
  private readonly version: number;

  constructor({
    writer,
    schema,
    codec,
    compressors,
    kvMetadata,
    createdBy = 'parquet-typescript',
    version = 2,
  }: {
    writer: ByteWriter;
    schema: SchemaElement[];
    codec: CompressionCodec;
    compressors?: Compressors;
    kvMetadata?: KeyValue[];
    createdBy?: string;
    version?: number;
  }) {
    this.writer = writer;
    this.schema = schema;
    this.codec = codec;
    this.compressors = { SNAPPY: compressSnappyPage, ...compressors };
    this.kvMetadata = kvMetadata;
    this.createdBy = createdBy;
    this.version = version;
    writer.appendUint32(parquetMagicLE);
  }

  writeIndexes(): void {
    const { writer } = this;
    for (const { chunk, columnIndex } of this.pendingIndexes) {
      if (!columnIndex || columnIndex.min_values.length <= 1) {
        continue;
      }
      const offset = writer.position;
      writeCompactStruct(
        writer,
        {
          [ColumnIndexField.nullPages]: columnIndex.null_pages,
          [ColumnIndexField.minValues]: columnIndex.min_values,
          [ColumnIndexField.maxValues]: columnIndex.max_values,
          [ColumnIndexField.boundaryOrder]: enumId(
            orders,
            columnIndex.boundary_order,
          ),
          [ColumnIndexField.nullCounts]: typedList(
            columnIndex.null_counts, Compact.Long,
          ),
          [ColumnIndexField.nanCounts]: typedList(
            columnIndex.nan_counts, Compact.Long,
          ),
        },
        true,
      );
      chunk.column_index_offset = BigInt(offset);
      chunk.column_index_length = writer.position - offset;
    }
    for (const { chunk, offsetIndex } of this.pendingIndexes) {
      if (!offsetIndex || offsetIndex.page_locations.length <= 1) {
        continue;
      }
      const offset = writer.position;
      writeOffsetIndex(writer, offsetIndex.page_locations);
      chunk.offset_index_offset = BigInt(offset);
      chunk.offset_index_length = writer.position - offset;
    }
    for (const { chunk, bloomFilter } of this.pendingIndexes) {
      if (!bloomFilter) {
        continue;
      }
      const offset = writer.position;
      writeCompactStruct(
        writer,
        {
          [BloomFilterHeaderField.numBytes]: bloomFilter.byteLength,
          [BloomFilterHeaderField.algorithm]: {
            [BloomFilterAlgorithmField.block]: {},
          },
          [BloomFilterHeaderField.hash]: { [BloomFilterHashField.xxhash]: {} },
          [BloomFilterHeaderField.compression]: {
            [BloomFilterCompressionField.uncompressed]: {},
          },
        },
        true,
      );
      if (littleEndian) {
        writer.appendBytes(
          new Uint8Array(
            bloomFilter.buffer,
            bloomFilter.byteOffset,
            bloomFilter.byteLength,
          ),
        );
      } else {
        for (const word of bloomFilter) {
          writer.appendUint32(word);
        }
      }
      chunk.meta_data.bloom_filter_offset = BigInt(offset);
      chunk.meta_data.bloom_filter_length = writer.position - offset;
    }
    this.pendingIndexes.length = 0;
  }

  finish(extra?: readonly KeyValue[]): void {
    const metadata = extra?.length
      ? [...(this.kvMetadata ?? []), ...extra] : this.kvMetadata;
    this.writeIndexes();
    const { writer } = this;
    const columnElement = footerColumnElements(this.schema);
    const start = writer.offset;
    const groups = this.rowGroups;
    writeCompactStruct(
      writer,
      {
        [FileMetaDataField.version]: this.version,
        [FileMetaDataField.schema]: this.schema.map(schemaElement),
        [FileMetaDataField.numRows]: this.rowCount,
        [FileMetaDataField.rowGroups]: typedList(groups.map((group) => ({
          [RowGroupField.columns]: typedList(group.columns.map((chunk) => {
            const path = chunk.meta_data.path_in_schema;
            const element = columnElement(path);
            if (!element) {
              throw new IcebergError(
                'INTERNAL_ERROR',
                `Missing schema for Parquet column ${path.join('.')}`,
              );
            }
            return {
              [ColumnChunkField.fileOffset]: chunk.file_offset,
              [ColumnChunkField.filePath]: chunk.file_path,
              [ColumnChunkField.metaData]: columnMetadata(
                chunk.meta_data,
                element,
              ),
              [ColumnChunkField.offsetIndexOffset]: chunk.offset_index_offset,
              [ColumnChunkField.offsetIndexLength]: chunk.offset_index_length,
              [ColumnChunkField.columnIndexOffset]: chunk.column_index_offset,
              [ColumnChunkField.columnIndexLength]: chunk.column_index_length,
              [ColumnChunkField.cryptoMetadata]: chunk.crypto_metadata,
              [ColumnChunkField.encryptedColumnMetadata]:
                chunk.encrypted_column_metadata,
            };
          })),
          [RowGroupField.totalByteSize]: group.total_byte_size,
          [RowGroupField.numRows]: group.num_rows,
          [RowGroupField.sortingColumns]: typedList(
            group.sorting_columns?.map((column) => ({
              [SortingColumnField.columnIdx]: column.column_idx,
              [SortingColumnField.descending]: column.descending,
              [SortingColumnField.nullsFirst]: column.nulls_first,
            })),
          ),
          [RowGroupField.fileOffset]: group.file_offset,
          [RowGroupField.totalCompressedSize]: group.total_compressed_size,
          [RowGroupField.ordinal]: group.ordinal,
        }))),
        [FileMetaDataField.keyValueMetadata]: typedList(
          metadata?.map((item) => ({
            [KeyValueField.key]: item.key,
            [KeyValueField.value]: item.value,
          })),
        ),
        [FileMetaDataField.createdBy]: this.createdBy,
        [FileMetaDataField.columnOrders]: typedList(this.schema
          .filter((element) => element.type)
          .map(() => ({ [ColumnOrderField.typeOrder]: {} }))),
      },
      true,
    );
    writer.appendUint32(writer.offset - start);
    writer.appendUint32(parquetMagicLE);
  }
}
