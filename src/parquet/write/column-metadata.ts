import {
  BoundingBoxField,
  ColumnMetaDataField,
  GeospatialStatisticsField,
  KeyValueField,
  PageEncodingStatsField,
  SizeStatisticsField,
  StatisticsField,
} from '../thrift-fields.js';
import {
  parquetCodecs as codecs,
  parquetEncodingId,
  parquetPageTypeId,
  parquetTypes as physicalTypes,
} from '../format.js';
import { IcebergError } from '../../errors.js';
import type { BoundingBox, SchemaElement } from '../types.js';
import { Compact, typedList, WireNumber } from '../thrift.js';
import type {
  ChunkStatistics,
  WrittenColumnMetadata,
} from './types.js';
import { parquetStatistic } from './values.js';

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

function statistics(
  element: SchemaElement,
  stats: ChunkStatistics,
): Record<string, unknown> {
  const legacyLower = stats.min === undefined
    ? undefined
    : parquetStatistic(element, stats.min, false);
  const legacyUpper = stats.max === undefined
    ? undefined
    : parquetStatistic(element, stats.max, true);
  const lower = stats.min_value === undefined
    ? undefined
    : parquetStatistic(element, stats.min_value, false);
  const upper = stats.max_value === undefined
    ? undefined
    : parquetStatistic(element, stats.max_value, true);
  return {
    [StatisticsField.max]: legacyUpper?.bytes,
    [StatisticsField.min]: legacyLower?.bytes,
    [StatisticsField.nullCount]: stats.null_count,
    [StatisticsField.distinctCount]: stats.distinct_count,
    [StatisticsField.maxValue]: upper?.bytes,
    [StatisticsField.minValue]: lower?.bytes,
    [StatisticsField.isMaxValueExact]:
      stats.is_max_value_exact === false || upper?.truncated
        ? false
        : stats.is_max_value_exact,
    [StatisticsField.isMinValueExact]:
      stats.is_min_value_exact === false || lower?.truncated
        ? false
        : stats.is_min_value_exact,
    [StatisticsField.nanCount]: stats.nan_count,
  };
}

function bounds(box: BoundingBox): Record<string, WireNumber> {
  const fields: Record<string, WireNumber> = {};
  const axes: [string, number | undefined][] = [
    [BoundingBoxField.xmin, box.xmin],
    [BoundingBoxField.xmax, box.xmax],
    [BoundingBoxField.ymin, box.ymin],
    [BoundingBoxField.ymax, box.ymax],
    [BoundingBoxField.zmin, box.zmin],
    [BoundingBoxField.zmax, box.zmax],
    [BoundingBoxField.mmin, box.mmin],
    [BoundingBoxField.mmax, box.mmax],
  ];
  for (const [key, value] of axes) {
    if (value !== undefined) {
      fields[key] = new WireNumber(Compact.Double, value);
    }
  }
  return fields;
}

export function columnMetadata(
  column: WrittenColumnMetadata,
  element: SchemaElement,
): Record<string, unknown> {
  const spatial = column.geospatial_statistics;
  return {
    [ColumnMetaDataField.type]: enumId(physicalTypes, column.type),
    [ColumnMetaDataField.encodings]: typedList(
      column.encodings.map((encoding) => parquetEncodingId[encoding]),
      Compact.Int,
    ),
    [ColumnMetaDataField.pathInSchema]: typedList(
      column.path_in_schema, Compact.Binary,
    ),
    [ColumnMetaDataField.codec]: enumId(codecs, column.codec),
    [ColumnMetaDataField.numValues]: column.num_values,
    [ColumnMetaDataField.totalUncompressedSize]:
      column.total_uncompressed_size,
    [ColumnMetaDataField.totalCompressedSize]: column.total_compressed_size,
    [ColumnMetaDataField.keyValueMetadata]: typedList(
      column.key_value_metadata?.map((item) => ({
        [KeyValueField.key]: item.key,
        [KeyValueField.value]: item.value,
      })),
    ),
    [ColumnMetaDataField.dataPageOffset]: column.data_page_offset,
    [ColumnMetaDataField.indexPageOffset]: column.index_page_offset,
    [ColumnMetaDataField.dictionaryPageOffset]: column.dictionary_page_offset,
    [ColumnMetaDataField.statistics]:
      column.statistics && statistics(element, column.statistics),
    [ColumnMetaDataField.encodingStats]: typedList(
      column.encoding_stats?.map((entry) => ({
        [PageEncodingStatsField.pageType]: parquetPageTypeId[entry.page_type],
        [PageEncodingStatsField.encoding]: parquetEncodingId[entry.encoding],
        [PageEncodingStatsField.count]: entry.count,
      })),
    ),
    [ColumnMetaDataField.bloomFilterOffset]: column.bloom_filter_offset,
    [ColumnMetaDataField.bloomFilterLength]: column.bloom_filter_length,
    [ColumnMetaDataField.sizeStatistics]: column.size_statistics && {
      [SizeStatisticsField.unencodedByteArrayDataBytes]:
        column.size_statistics.unencoded_byte_array_data_bytes,
      [SizeStatisticsField.repetitionLevelHistogram]: typedList(
        column.size_statistics.repetition_level_histogram, Compact.Long,
      ),
      [SizeStatisticsField.definitionLevelHistogram]: typedList(
        column.size_statistics.definition_level_histogram, Compact.Long,
      ),
    },
    [ColumnMetaDataField.geospatialStatistics]: spatial && {
      [GeospatialStatisticsField.bbox]: spatial.bbox && bounds(spatial.bbox),
      [GeospatialStatisticsField.geospatialTypes]: typedList(
        spatial.geospatial_types, Compact.Int,
      ),
    },
  };
}
