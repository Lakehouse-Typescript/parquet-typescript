import {
  decimal,
  field,
  timestamp,
  type DataType,
  type Field,
  type Row,
} from 'arrow-typescript';
import { extensionName } from 'arrow-typescript/geo';
import type { ParquetField, ParquetFileLayout } from 'parquet-typescript';

type Element = ParquetFileLayout['tree']['element'];
const basic = {
  bool: 'boolean',
  int32: 'int',
  int64: 'long',
  utf8: 'string',
  binary: 'binary',
  float32: 'float',
  float64: 'double',
} as const;

export function expect(
  condition: unknown,
  message: string,
): asserts condition {
  if (!condition) {
    throw new TypeError(message);
  }
}

function decimalType(precision?: number, scale?: number) {
  expect(
    precision !== undefined &&
      scale !== undefined &&
      precision >= 1 &&
      precision <= 76 &&
      scale >= 0 &&
      scale <= precision,
    'GeoParquet decimals require precision 1 to 76 and scale 0 to precision',
  );
  return decimal(precision, scale, precision > 38 ? 256 : 128);
}

export function writeAttribute(
  { name, type, nullable, metadata }: Field,
  rows: Row[],
): ParquetField {
  expect(
    !metadata[extensionName],
    'Select plain attributes and one geometry column',
  );
  const required = !nullable;
  if (typeof type === 'string' && Object.hasOwn(basic, type)) {
    return { name, required, type: basic[type as keyof typeof basic] };
  }
  if (typeof type === 'object' && type.kind === 'decimal') {
    const { precision, scale } = decimalType(type.precision, type.scale);
    // An exponent presents the exact coefficient to the native decimal parser.
    // It validates precision before narrowing to the physical representation.
    for (const row of rows) {
      const value = row[name];
      if (value !== null) {
        expect(typeof value === 'bigint', 'Invalid decimal in ' + name);
        row[name] = `${value}e-${scale}`;
      }
    }
    return { name, required, type: `decimal(${precision},${scale})` };
  }
  if (typeof type === 'object' && type.kind === 'timestamp') {
    // Arrow stores zoned timestamps as UTC instants regardless of the display zone.
    const utc = Boolean(type.timezone);
    if (type.unit === 's' || type.unit === 'ms') {
      const factor = type.unit === 's' ? 1_000_000n : 1_000n;
      for (const row of rows) {
        const value = row[name];
        if (value === null) continue;
        expect(typeof value === 'bigint', 'Invalid timestamp in ' + name);
        const micros = value * factor;
        expect(BigInt.asIntN(64, micros) === micros, 'Timestamp overflow in ' + name);
        row[name] = micros;
      }
    }
    if (type.unit !== 'ns') {
      return { name, required, type: utc ? 'timestamptz' : 'timestamp' };
    }
    return { name, required, type: utc ? 'timestamptz_ns' : 'timestamp_ns' };
  }
  throw new TypeError(
    'Unsupported GeoParquet attribute type ' + JSON.stringify(type),
  );
}

function readDecimal(e: Element) {
  const { logical_type: logical, converted_type: converted } = e;
  const annotation = logical?.type === 'DECIMAL' ? logical : e;
  const result = decimalType(annotation.precision, annotation.scale);
  // The native reader checks physical capacity before returning the layout.
  expect(
    (!logical || logical.type === 'DECIMAL') &&
      (!converted || converted === 'DECIMAL') &&
      (e.precision === undefined || e.precision === result.precision) &&
      (e.scale === undefined || e.scale === result.scale),
    'Invalid DECIMAL attribute ' + e.name,
  );
  return result;
}
function readTimestamp(e: Element) {
  const { logical_type: logical, converted_type: converted } = e;
  const annotation = logical?.type === 'TIMESTAMP' ? logical : undefined;
  const unit = annotation?.unit ?? (converted === 'TIMESTAMP_MILLIS' ? 'MILLIS' : 'MICROS');
  expect(
    e.type === 'INT64' &&
      (!logical || annotation) &&
      (unit === 'MILLIS' || unit === 'MICROS' || unit === 'NANOS') &&
      (!converted ||
        (converted === 'TIMESTAMP_MILLIS' && unit === 'MILLIS') ||
        (converted === 'TIMESTAMP_MICROS' && unit === 'MICROS')),
    'Unsupported TIMESTAMP attribute ' + e.name,
  );
  return timestamp(
    unit === 'NANOS' ? 'ns' : 'us',
    annotation?.isAdjustedToUTC === false ? undefined : 'UTC',
  );
}

function readType(e: Element): DataType {
  const { logical_type: logical, converted_type: converted, type } = e;
  if (logical?.type === 'DECIMAL' || converted === 'DECIMAL') {
    return readDecimal(e);
  }
  if (logical?.type === 'TIMESTAMP' || converted === 'TIMESTAMP_MICROS' || converted === 'TIMESTAMP_MILLIS') {
    return readTimestamp(e);
  }
  if (
    type === 'BYTE_ARRAY' &&
    (converted === 'UTF8' || logical?.type === 'STRING')
  ) {
    return 'utf8';
  }
  expect(!converted && !logical, 'Unsupported logical type for ' + e.name);
  switch (type) {
    case 'BOOLEAN':
      return 'bool';
    case 'BYTE_ARRAY':
      return 'binary';
    case 'INT64':
      return 'int64';
    case 'INT32':
      return 'int32';
    case 'FLOAT':
      return 'float32';
    case 'DOUBLE':
      return 'float64';
    default:
      throw new TypeError('Unsupported GeoParquet attribute ' + e.name);
  }
}

export function readAttribute(e: Element): Field {
  expect(
    e.repetition_type !== 'REPEATED',
    'Expected a scalar attribute ' + e.name,
  );
  return field(e.name, readType(e), e.repetition_type !== 'REQUIRED');
}

// Convert fixed-scale decimal text to Arrow integer coefficients.
export function restoreDecimals(rows: Row[], attributes: Field[]): void {
  for (const { name, type } of attributes) {
    if (typeof type !== 'object' || type.kind !== 'decimal') {
      continue;
    }
    for (const row of rows) {
      const value = row[name];
      if (value === null) {
        continue;
      }
      expect(typeof value === 'string', 'Expected decimal text for ' + name);
      row[name] = BigInt(value.replace('.', ''));
    }
  }
}
