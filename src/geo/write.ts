import type {
  ParquetStreamWriteOptions,
  ParquetWriteOptions,
} from '../public-write.js';
import { writeParquet, writeParquetStream } from '../public-write.js';
import type {
  ParquetField,
  ParquetSchema,
  ParquetType,
} from '../schema-types.js';
import { ParquetError } from '../errors.js';
import {
  geometryBounds,
  checkOrientation,
  encodeNative,
  decodeWKB,
  encodeWKB,
  geometryType,
  nativeType,
} from './geometry.js';
import type { Geometry } from './geometry.js';
import {
  attributesKey,
  encodeProperties,
  featureRows,
  inferSchema,
  uniqueName,
} from './properties.js';
import type { Attributes, FeatureCollection, Row } from './properties.js';
import { parseGeoMetadata } from './metadata.js';
import type {
  Edges,
  Encoding,
  GeoColumn,
  GeoMetadata,
  GeoVersion,
} from './metadata.js';
import { boxArray, metrics, wkbBounds } from './bounds.js';

export interface GeometryColumnOptions {
  /** Native encodings require one geometry type and coordinate layout. */
  encoding?: Encoding | 'native';
  dimensions?: 'XY' | 'XYZ';
  crs?: Record<string, unknown> | null;
  edges?: Edges;
  epoch?: number;
  orientation?: 'counterclockwise';
  covering?: boolean | string;
  required?: boolean;
}

export interface GeoParquetWriteOptions
  extends ParquetWriteOptions, GeometryColumnOptions {
  version?: GeoVersion;
  /** Defaults to geometry, or to the first configured geometry column. */
  geometryColumn?: string;
}

export interface GeoParquetRowWriteOptions extends GeoParquetWriteOptions {
  /** Non-geometry columns. Omit to infer from materialized rows. */
  schema?: ParquetSchema;
  /** Per-column settings override the shared geometry defaults. */
  geometryColumns?: Readonly<Record<string, GeometryColumnOptions>>;
}

export interface GeoParquetStreamWriteOptions
  extends GeoParquetRowWriteOptions, ParquetStreamWriteOptions {
  schema: ParquetSchema;
}

function invalid(message: string): never {
  throw new ParquetError('INVALID_ARGUMENT', message);
}

function physicalType(
  version: GeoVersion,
  column: GeoColumn,
  axes: 'XY' | 'XYZ',
): ParquetType {
  if (column.encoding !== 'WKB') {
    return nativeType(column.encoding, axes);
  }
  if (version !== '2.0.0') {
    return 'binary';
  }
  let crs = 'OGC:CRS84';
  if (column.crs === null) {
    crs = 'srid:0';
  } else if (column.crs !== undefined) {
    crs = JSON.stringify(column.crs);
  }
  if (column.edges && column.edges !== 'planar') {
    return `geography(${crs},${column.edges})`;
  }
  return `geometry(${crs})`;
}

function inferEncoding(
  options: GeometryColumnOptions,
  name: string,
  rows?: readonly Row[],
) {
  let encoding = options.encoding ?? 'WKB';
  let axes = options.dimensions;
  if (encoding !== 'WKB' && rows) {
    for (const row of rows) {
      const g = row[name] as Geometry | null;
      if (g == null) {
        continue;
      }
      const kind = geometryType(g);
      if (encoding === 'native') {
        if (g.type === 'GeometryCollection') {
          invalid('Use WKB for GeometryCollection');
        }
        encoding = g.type.toLowerCase() as Encoding;
      }
      if (!axes && !g.dimensions && !geometryBounds(g)) {
        continue;
      }
      axes ??= kind.endsWith(' Z') ? 'XYZ' : 'XY';
      break;
    }
  }
  if (encoding === 'native') {
    invalid('Specify a native encoding when no sample geometry is available');
  }
  return { encoding, axes: axes ?? 'XY' };
}

function addCovering(
  fields: ParquetField[],
  names: Set<string>,
  column: GeoColumn,
  options: GeometryColumnOptions,
) {
  const requested = options.covering;
  if (requested === undefined || requested === false) {
    return;
  }
  if (
    requested !== true &&
    (typeof requested !== 'string' || !requested || names.has(requested))
  ) {
    invalid('Expected a unique bbox covering column name');
  }
  const name = uniqueName(names, requested === true ? 'bbox' : requested);
  column.covering = {
    bbox: {
      xmin: [name, 'xmin'],
      ymin: [name, 'ymin'],
      xmax: [name, 'xmax'],
      ymax: [name, 'ymax'],
    },
  };
  fields.push({
    name,
    required: options.required ?? false,
    type: {
      type: 'struct',
      fields: ['xmin', 'ymin', 'xmax', 'ymax'].map((key) => ({
        name: key,
        type: 'double',
        required: true,
      })),
    },
  });
  return name;
}

function coveringValue(bytes: Uint8Array, edges?: Edges) {
  const box = wkbBounds(bytes, edges);
  if (box && box.xmin > box.xmax) {
    invalid('A covering requires a non-wrapping geometry envelope');
  }
  return {
    xmin: box?.xmin ?? NaN,
    ymin: box?.ymin ?? NaN,
    xmax: box?.xmax ?? NaN,
    ymax: box?.ymax ?? NaN,
  };
}

function prepareColumn(
  name: string,
  options: GeometryColumnOptions,
  geo: GeoMetadata,
  fields: ParquetField[],
  names: Set<string>,
  rows?: readonly Row[],
) {
  const { encoding, axes } = inferEncoding(options, name, rows);
  const { edges, crs, orientation, epoch } = options;
  const column: GeoColumn = {
    encoding,
    geometry_types: [],
    ...(crs !== undefined && { crs }),
    ...(edges !== undefined && { edges }),
    ...(orientation !== undefined && { orientation }),
    ...(epoch !== undefined && { epoch }),
  };
  geo.columns[name] = column;
  fields.push({
    name,
    type: physicalType(geo.version, column, axes),
    required: options.required ?? false,
  });
  const cover = addCovering(fields, names, column, options);
  const stats = metrics(edges);
  const types = new Set<string>();
  return {
    encode(row: Row, index: number) {
      const value = Object.hasOwn(row, name) ? row[name] : null;
      if (value == null) {
        if (options.required) {
          invalid(`Missing geometry ${name} at row ${index}`);
        }
        row[name] = null;
        if (cover) {
          row[cover] = null;
        }
        return;
      }
      try {
        // Preserve the byte order of validated WKB from binary vectors.
        const raw = encoding === 'WKB' && value instanceof Uint8Array
          ? value : undefined;
        const g = raw ? decodeWKB(raw) : value as Geometry;
        const kind = geometryType(g);
        if (geo.version !== '2.0.0' && kind.endsWith('M')) {
          invalid(
            'Measured coordinates require GeoParquet 2.0. ' +
              'GeoParquet 1.x supports XY and XYZ.',
          );
        }
        if (orientation && !checkOrientation(g)) {
          invalid(
            'Expected counterclockwise exterior and clockwise interior rings',
          );
        }
        const bytes = raw ?? encodeWKB(g);
        row[name] =
          encoding === 'WKB' ? bytes : encodeNative(g, encoding, axes);
        types.add(
          encoding === 'WKB' ? kind : g.type + (axes === 'XYZ' ? ' Z' : ''),
        );
        stats.add(bytes);
        if (!stats.valid) {
          invalid('Invalid geometry or out-of-range geographic coordinates');
        }
        if (cover) {
          row[cover] = coveringValue(bytes, edges);
        }
      } catch (cause) {
        const detail = cause instanceof Error ? cause.message : String(cause);
        throw new ParquetError(
          'INVALID_ARGUMENT',
          `Row ${index}, ${name}: ${detail}`,
          { cause },
        );
      }
    },
    finish() {
      column.geometry_types = [...types].sort();
      const box = stats.box();
      if (box) {
        column.bbox = boxArray(box);
      }
    },
  };
}

function writer(
  options: GeoParquetRowWriteOptions,
  attr: Attributes,
  rows?: readonly Row[],
) {
  const { metadata = {}, version = '1.1.0' } = options;
  if (
    Object.hasOwn(metadata, 'geo') ||
    Object.hasOwn(metadata, attributesKey)
  ) {
    invalid('Reserved GeoParquet metadata key');
  }
  const configs = options.geometryColumns ?? {
    [options.geometryColumn ?? 'geometry']: {},
  };
  const primary = options.geometryColumn ?? Object.keys(configs)[0];
  if (!primary || !Object.hasOwn(configs, primary)) {
    invalid('Expected a primary geometry column');
  }
  const geo: GeoMetadata = {
    version,
    primary_column: primary,
    columns: Object.create(null),
  };
  const names = new Set(Object.keys(configs));
  const schema = options.schema ?? inferSchema(rows ?? [], names, attr);
  const fields = [...schema];
  for (const field of fields) {
    if (names.has(field.name)) {
      invalid('Duplicate column: ' + field.name);
    }
    if (typeof field.type === 'string' && field.type.startsWith('geo')) {
      invalid('Use geometryColumns to configure spatial fields');
    }
    names.add(field.name);
  }
  const columns = Object.entries(configs).map(([name, config]) => {
    if (!name) {
      invalid('Expected a geometry column name');
    }
    return prepareColumn(
      name,
      { ...options, ...config },
      geo,
      fields,
      names,
      rows,
    );
  });
  parseGeoMetadata(geo);
  let index = 0;
  return {
    schema: fields,
    encode(value: Row) {
      const row = encodeProperties(value, attr);
      for (const column of columns) {
        column.encode(row, index);
      }
      index++;
      return row;
    },
    // Parquet finalizes its footer only after consuming the last input row.
    // The same metadata builder works for single and multi-batch files.
    get metadata() {
      for (const column of columns) {
        column.finish();
      }
      return {
        ...metadata,
        geo: JSON.stringify(parseGeoMetadata(geo)),
        ...(Object.keys(attr).length && {
          [attributesKey]: JSON.stringify(attr),
        }),
      };
    },
  };
}

function write(
  rows: readonly Row[],
  options: GeoParquetRowWriteOptions,
  attr: Attributes,
) {
  const plan = writer(options, attr, rows);
  const encoded = rows.map(plan.encode);
  return writeParquet(plan.schema, encoded, {
    ...options,
    metadata: plan.metadata,
  });
}

/** Write a GeoJSON collection with scalar columns and a primary geometry. */
export function writeGeoParquet(
  input: FeatureCollection,
  options: GeoParquetWriteOptions = {},
): Uint8Array {
  const { rows, name, attr } = featureRows(input, options.geometryColumn);
  return write(rows, { ...options, geometryColumn: name }, attr);
}

/**
 * Write named geometry columns alongside Parquet values.
 * WKB columns accept geometry objects or encoded ISO WKB bytes.
 */
export function writeGeoParquetRows(
  rows: readonly Row[],
  options: GeoParquetRowWriteOptions = {},
): Uint8Array {
  return write(rows, options, {});
}

/** Write a bounded batch at a time with an explicit attribute schema. */
export async function* writeGeoParquetStream(
  rows: Iterable<Row> | AsyncIterable<Row>,
  options: GeoParquetStreamWriteOptions,
): AsyncGenerator<Uint8Array> {
  if (!Array.isArray(options?.schema)) {
    invalid('Expected a schema for streaming writes');
  }
  const plan = writer(options, {});
  async function* encode() {
    for await (const row of rows) {
      yield plan.encode(row);
    }
  }
  yield* writeParquetStream(plan.schema, encode(), {
    ...options,
    get metadata() {
      return plan.metadata;
    },
  });
}
