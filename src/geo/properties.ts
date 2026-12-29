import type {
  ParquetField,
  ParquetSchema,
  ParquetType,
} from '../schema-types.js';
import { ParquetError } from '../errors.js';
import type { Geometry } from './geometry.js';

export type Row = Record<string, unknown>;
export interface Feature<P extends Row = Row> {
  type: 'Feature';
  id?: string | number;
  geometry: Geometry | null;
  properties: P | null;
}
export interface FeatureCollection<P extends Row = Row> {
  type: 'FeatureCollection';
  features: Feature<P>[];
}

export const attributesKey = 'parquet-typescript:geo-attributes';
export interface Attributes {
  id?: string;
  missing?: string;
  json?: string[];
}

export function isRecord(value: unknown): value is Row {
  return (
    typeof value === 'object' &&
    value !== null &&
    (Object.getPrototypeOf(value) === Object.prototype ||
      Object.getPrototypeOf(value) === null)
  );
}

function json(value: unknown): string {
  return JSON.stringify(value, (_, v: unknown) => {
    if (
      v === undefined ||
      typeof v === 'symbol' ||
      typeof v === 'function' ||
      (typeof v === 'number' && !Number.isFinite(v)) ||
      (typeof v === 'object' &&
        v !== null &&
        !Array.isArray(v) &&
        !isRecord(v))
    ) {
      throw new ParquetError(
        'INVALID_ARGUMENT',
        'Expected JSON-compatible property values',
      );
    }
    return v;
  });
}

// Infer lossless scalar, list and struct columns. Heterogeneous JSON has a
// string fallback, explicitly marked so only our own JSON columns are parsed.
function infer(values: unknown[], depth = 0): ParquetType | undefined {
  if (depth > 32) {
    throw new ParquetError(
      'INVALID_ARGUMENT',
      'Property nesting exceeds 32 levels',
    );
  }
  const items = values.filter((v) => v != null);
  if (!items.length || items.every((v) => typeof v === 'string')) {
    return 'string';
  }
  if (items.every((v) => typeof v === 'boolean')) {
    return 'boolean';
  }
  if (items.every((v) => typeof v === 'bigint')) {
    return 'long';
  }
  if (items.every((v) => v instanceof Uint8Array)) {
    return 'binary';
  }
  if (items.every((v) => typeof v === 'number')) {
    if (!items.every(Number.isFinite)) {
      throw new ParquetError(
        'INVALID_ARGUMENT',
        'Expected finite property values',
      );
    }
    return items.every((v) => (v | 0) === v && !Object.is(v, -0))
      ? 'int'
      : 'double';
  }
  if (items.every(Array.isArray)) {
    const element = infer(items.flat(), depth + 1);
    if (element) {
      return { type: 'list', element };
    }
  }
  if (items.every(isRecord)) {
    const keys = Object.keys(items[0]!);
    if (
      !keys.length ||
      !items.every(
        (item) =>
          Object.keys(item).length === keys.length &&
          keys.every((k) => Object.hasOwn(item, k)),
      )
    ) {
      return;
    }
    const fields: ParquetField[] = [];
    for (const name of keys) {
      const type = infer(
        items.map((item) => item[name]),
        depth + 1,
      );
      if (!type) {
        return;
      }
      fields.push({ name, type });
    }
    return { type: 'struct', fields };
  }
}

export function inferSchema(
  rows: readonly Row[],
  geometryNames: ReadonlySet<string>,
  attr: Attributes,
): ParquetSchema {
  const names = new Set<string>();
  for (const row of rows) {
    if (!isRecord(row)) {
      throw new ParquetError('INVALID_ARGUMENT', 'Expected a row object');
    }
    for (const key of Object.keys(row)) {
      if (!geometryNames.has(key)) {
        names.add(key);
      }
    }
  }
  return Array.from(names, (name) => {
    const type = infer(
      rows.map((row) => (Object.hasOwn(row, name) ? row[name] : null)),
    );
    if (!type) {
      (attr.json ??= []).push(name);
    }
    return { name, type: type ?? 'string' };
  });
}

export function encodeProperties(row: Row, attr: Attributes) {
  const result = { ...row };
  for (const key of attr.json ?? []) {
    if (Object.hasOwn(row, key) && row[key] != null) {
      result[key] = json(row[key]);
    }
  }
  return result;
}

export function uniqueName(names: Set<string>, base: string) {
  let name = base;
  for (let i = 1; names.has(name); i++) {
    name = base + '_' + i;
  }
  names.add(name);
  return name;
}

export function featureRows(input: FeatureCollection, requested?: string) {
  if (
    input?.type !== 'FeatureCollection' ||
    !Array.isArray(input.features)
  ) {
    throw new ParquetError(
      'INVALID_ARGUMENT',
      'Expected a GeoJSON FeatureCollection',
    );
  }
  const keys = new Set<string>();
  let ids = false;
  for (const [i, f] of input.features.entries()) {
    if (
      f?.type !== 'Feature' ||
      !Object.hasOwn(f, 'geometry') ||
      f.geometry === undefined ||
      (f.properties !== null && !isRecord(f.properties))
    ) {
      throw new ParquetError(
        'INVALID_ARGUMENT',
        `Expected valid Feature geometry and properties at features[${i}]`,
      );
    }
    if (f.id !== undefined) {
      if (typeof f.id !== 'string' && !Number.isFinite(f.id)) {
        throw new ParquetError(
          'INVALID_ARGUMENT',
          `Invalid feature id at features[${i}]`,
        );
      }
      ids = true;
    }
    for (const key of Object.keys(f.properties ?? {})) {
      keys.add(key);
    }
  }
  const names = new Set(keys);
  if (requested !== undefined && names.has(requested)) {
    throw new ParquetError(
      'INVALID_ARGUMENT',
      `Geometry column conflicts with a property: ${requested}`,
    );
  }
  const name = uniqueName(names, requested ?? 'geometry');
  const attr: Attributes = {};
  if (ids) {
    attr.id = uniqueName(names, 'id');
  }
  if (
    input.features.some(
      (f) =>
        f.properties === null ||
        Object.keys(f.properties).length !== keys.size,
    )
  ) {
    attr.missing = uniqueName(names, '__geo_missing');
  }
  const rows = input.features.map((f) => {
    const row: Row = { ...f.properties, [name]: f.geometry };
    if (attr.id) {
      row[attr.id] = f.id ?? null;
    }
    // Preserve null properties and sparse objects separately from SQL nulls.
    if (attr.missing) {
      row[attr.missing] =
        f.properties === null
          ? 'null'
          : JSON.stringify(
              Array.from(keys).filter(
                (k) => !Object.hasOwn(f.properties!, k),
              ),
            );
    }
    return row;
  });
  return { rows, name, attr };
}

export function readAttributes(
  entries: readonly { key: string; value?: string }[] | undefined,
  names: Set<string>,
): Attributes {
  const value = entries?.find((item) => item.key === attributesKey)?.value;
  if (value === undefined) {
    return {};
  }
  const attr: unknown = JSON.parse(value);
  const valid = (name: unknown) =>
    typeof name === 'string' && names.has(name);
  if (
    !isRecord(attr) ||
    (attr.id !== undefined && !valid(attr.id)) ||
    (attr.missing !== undefined && !valid(attr.missing)) ||
    (attr.json !== undefined &&
      (!Array.isArray(attr.json) || !attr.json.every(valid)))
  ) {
    throw new ParquetError(
      'CORRUPT_DATA',
      'Invalid feature attribute metadata',
    );
  }
  return attr;
}

export function decodeProperties(row: Row, attr: Attributes) {
  for (const k of attr.json ?? []) {
    if (Object.hasOwn(row, k) && row[k] != null) {
      const v = row[k];
      if (typeof v !== 'string') {
        throw new ParquetError(
          'CORRUPT_DATA',
          `Expected a JSON string in column ${k}`,
        );
      }
      row[k] = JSON.parse(v);
    }
  }
}

export function featureOf(
  row: Row,
  geometryColumn: string,
  attr: Attributes,
): Feature {
  const geometry = row[geometryColumn] as Geometry | null;
  delete row[geometryColumn];
  let properties: Row | null = row;
  let id: unknown;
  if (attr.id) {
    id = row[attr.id];
    delete row[attr.id];
    if (
      id != null &&
      typeof id !== 'string' &&
      (typeof id !== 'number' || !Number.isFinite(id))
    ) {
      throw new ParquetError('CORRUPT_DATA', 'Invalid feature id');
    }
  }
  if (attr.missing) {
    const marker = row[attr.missing];
    delete row[attr.missing];
    if (typeof marker !== 'string') {
      throw new ParquetError(
        'CORRUPT_DATA',
        'Invalid feature properties marker',
      );
    }
    const keys: unknown = JSON.parse(marker);
    if (keys === null) {
      properties = null;
    } else if (
      Array.isArray(keys) &&
      keys.every((k) => typeof k === 'string')
    ) {
      for (const k of keys) {
        delete row[k];
      }
    } else {
      throw new ParquetError(
        'CORRUPT_DATA',
        'Invalid missing property list',
      );
    }
  }
  return {
    type: 'Feature',
    ...(typeof id === 'string' || typeof id === 'number' ? { id } : {}),
    geometry,
    properties,
  };
}
