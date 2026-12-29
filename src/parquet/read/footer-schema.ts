import {
  DecimalTypeField,
  GeographyTypeField,
  GeometryTypeField,
  IntTypeField,
  LogicalTypeField,
  SchemaElementField,
  TimeTypeField,
  TimeUnitField,
  TimestampTypeField,
  VariantTypeField,
} from '../thrift-fields.js';
import { IcebergError } from '../../errors.js';
import {
  parquetConvertedTypes,
  parquetRepetitions,
  parquetTypes,
} from '../format.js';
import { geographyAlgorithms as parquetEdges } from '../../geospatial/index.js';
import { wireStruct, type WireStruct } from '../thrift.js';
import type { SchemaElement, TimeUnit } from '../types.js';
import { boolean, enumValue, number, optionalNumber, string }
  from './footer-fields.js';

function timeUnit(value: unknown): TimeUnit {
  const unit = wireStruct(value);
  if (unit?.[TimeUnitField.millis]) {
    return 'MILLIS';
  }
  if (unit?.[TimeUnitField.micros]) {
    return 'MICROS';
  }
  if (unit?.[TimeUnitField.nanos]) {
    return 'NANOS';
  }
  throw new IcebergError('CORRUPT_DATA', 'Missing Parquet time unit');
}

function logicalType(value: unknown): SchemaElement['logical_type'] {
  const type = wireStruct(value);
  if (!type) {
    return;
  }
  if (type[LogicalTypeField.file] !== undefined) {
    return fileLogicalType(type);
  }
  if (type[LogicalTypeField.string]) {
    return { type: 'STRING' };
  }
  if (type[LogicalTypeField.map]) {
    return { type: 'MAP' };
  }
  if (type[LogicalTypeField.list]) {
    return { type: 'LIST' };
  }
  if (type[LogicalTypeField.enum]) {
    return { type: 'ENUM' };
  }
  const decimal = wireStruct(type[LogicalTypeField.decimal]);
  if (decimal) {
    return {
      type: 'DECIMAL',
      scale: number(decimal[DecimalTypeField.scale], 'decimal scale'),
      precision: number(
        decimal[DecimalTypeField.precision],
        'decimal precision',
      ),
    };
  }
  if (type[LogicalTypeField.date]) {
    return { type: 'DATE' };
  }
  const time = wireStruct(type[LogicalTypeField.time]);
  if (time) {
    return {
      type: 'TIME',
      isAdjustedToUTC: boolean(
        time[TimeTypeField.isAdjustedToUTC],
        'time adjustment',
      ),
      unit: timeUnit(time[TimeTypeField.unit]),
    };
  }
  const timestamp = wireStruct(type[LogicalTypeField.timestamp]);
  if (timestamp) {
    return {
      type: 'TIMESTAMP',
      isAdjustedToUTC: boolean(
        timestamp[TimestampTypeField.isAdjustedToUTC],
        'timestamp adjustment',
      ),
      unit: timeUnit(timestamp[TimestampTypeField.unit]),
    };
  }
  const integer = wireStruct(type[LogicalTypeField.integer]);
  if (integer) {
    return {
      type: 'INTEGER',
      bitWidth: number(integer[IntTypeField.bitWidth], 'integer width'),
      isSigned: boolean(integer[IntTypeField.isSigned], 'integer signing'),
    };
  }
  if (type[LogicalTypeField.unknown]) {
    return { type: 'NULL' };
  }
  if (type[LogicalTypeField.json]) {
    return { type: 'JSON' };
  }
  if (type[LogicalTypeField.bson]) {
    return { type: 'BSON' };
  }
  if (type[LogicalTypeField.uuid]) {
    return { type: 'UUID' };
  }
  if (type[LogicalTypeField.float16]) {
    return { type: 'FLOAT16' };
  }
  const variant = wireStruct(type[LogicalTypeField.variant]);
  if (variant) {
    return {
      type: 'VARIANT',
      specification_version: optionalNumber(
        variant[VariantTypeField.specificationVersion],
      ),
    };
  }
  const geometry = wireStruct(type[LogicalTypeField.geometry]);
  if (geometry) {
    return {
      type: 'GEOMETRY',
      ...(geometry[GeometryTypeField.crs] !== undefined && {
        crs: string(geometry[GeometryTypeField.crs], 'CRS'),
      }),
    };
  }
  const geography = wireStruct(type[LogicalTypeField.geography]);
  if (geography) {
    const edge =
      typeof geography[GeographyTypeField.algorithm] === 'number'
        ? parquetEdges[geography[GeographyTypeField.algorithm]]
        : undefined;
    return {
      type: 'GEOGRAPHY',
      ...(edge && { algorithm: edge }),
      ...(geography[GeographyTypeField.crs] !== undefined && {
        crs: string(geography[GeographyTypeField.crs], 'CRS'),
      }),
    };
  }
}

function fileLogicalType(type: WireStruct): { type: 'FILE' } {
  if (
    !wireStruct(type[LogicalTypeField.file]) ||
    Object.keys(type).length !== 1
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet FILE annotation');
  }
  return { type: 'FILE' };
}

function decimalCapacity(element: SchemaElement): number {
  switch (element.type) {
    case 'INT32': return 9;
    case 'INT64': return 18;
    case 'BYTE_ARRAY': return Infinity;
    case 'FIXED_LEN_BYTE_ARRAY': {
      const width = element.type_length ?? 0;
      // Reserve one sign bit and count complete base-ten digits.
      return Number.isSafeInteger(width)
        ? Math.floor((8 * width - 1) * Math.log10(2)) : 0;
    }
    default: return 0;
  }
}

function checkDecimal(element: SchemaElement): void {
  const logical = element.logical_type;
  const { precision, scale } = logical?.type === 'DECIMAL' ? logical : element;
  if (
    precision === undefined || !Number.isSafeInteger(precision) ||
    precision < 1 || precision > decimalCapacity(element) ||
    scale === undefined || !Number.isSafeInteger(scale) ||
    scale < 0 || scale > precision
  ) {
    throw new IcebergError(
      'CORRUPT_DATA', `Invalid Parquet decimal for field ${element.name}`,
    );
  }
}

export function schemaElement(wire: WireStruct): SchemaElement {
  const type =
    wire[SchemaElementField.type] === undefined
      ? undefined
      : enumValue(
          parquetTypes,
          wire[SchemaElementField.type],
          'physical type',
        );
  const repetition =
    wire[SchemaElementField.repetitionType] === undefined
      ? undefined
      : enumValue(
          parquetRepetitions,
          wire[SchemaElementField.repetitionType],
          'repetition type',
        );
  const converted =
    typeof wire[SchemaElementField.convertedType] === 'number'
      ? parquetConvertedTypes[wire[SchemaElementField.convertedType]]
      : undefined;
  const annotation = wire[SchemaElementField.logicalType];
  const logical = logicalType(annotation);
  const unsupportedLogicalType = annotation !== undefined && !logical;
  const element: SchemaElement = {
    name: string(wire[SchemaElementField.name], 'schema name'),
    ...(type && { type }),
    ...(repetition && { repetition_type: repetition }),
    ...(converted && !unsupportedLogicalType && { converted_type: converted }),
    ...(unsupportedLogicalType && { unsupportedLogicalType: true }),
    ...(logical && { logical_type: logical }),
    type_length: optionalNumber(wire[SchemaElementField.typeLength]),
    num_children: optionalNumber(wire[SchemaElementField.numChildren]),
    scale: optionalNumber(wire[SchemaElementField.scale]),
    precision: optionalNumber(wire[SchemaElementField.precision]),
    field_id: optionalNumber(wire[SchemaElementField.fieldId]),
  };
  if ((logical?.type ?? element.converted_type) === 'DECIMAL') {
    if (!logical && wire[SchemaElementField.scale] === undefined) {
      element.scale = 0;
    }
    checkDecimal(element);
  }
  return element;
}
