import { invalidMetadata, ParquetError } from '../errors.js';
import type { ParquetFileLayout } from '../public-read.js';
import type { KeyValue, SchemaTree } from '../parquet/types.js';
import { geographyAlgorithms } from '../geospatial/index.js';
import { layouts } from './native.js';
import { checkCrs, isObject, logicalCrs, sameCrs } from './metadata-crs.js';
import {
  checkPhysical,
  checkStatistics,
  spatialType,
} from './metadata-layout.js';
export { nativeDimensions } from './metadata-layout.js';

export type GeoVersion = '1.0.0' | '1.1.0' | '2.0.0';
export type Encoding = 'WKB' | keyof typeof layouts;
export type Edges =
  'planar' | Lowercase<(typeof geographyAlgorithms)[number]>;

export interface CoveringBox {
  xmin: [string, string];
  ymin: [string, string];
  xmax: [string, string];
  ymax: [string, string];
  zmin?: [string, string];
  zmax?: [string, string];
}

export interface GeoColumn {
  encoding: Encoding;
  geometry_types: string[];
  crs?: Record<string, unknown> | null;
  edges?: Edges;
  orientation?: 'counterclockwise';
  epoch?: number;
  bbox?: number[];
  covering?: { bbox: CoveringBox };
  /** Original authority or SRID in a native-only Parquet file. */
  parquetCrs?: string;
}

export interface GeoMetadata {
  version: GeoVersion;
  primary_column: string;
  columns: Record<string, GeoColumn>;
  /** True when the spatial description came from native logical types. */
  synthesized?: true;
}

const geometryType =
  /^(GeometryCollection|(Multi)?(Point|LineString|Polygon))( Z| M| ZM)?$/u;

function checkTypes(
  types: unknown,
  encoding: string,
  version: GeoVersion,
  path: string,
) {
  if (!Array.isArray(types) || new Set(types).size !== types.length) {
    invalidMetadata(`${path}.geometry_types must be a unique array`);
  }
  for (const type of types) {
    if (
      typeof type !== 'string' ||
      !geometryType.test(type) ||
      (version !== '2.0.0' && type.endsWith('M'))
    ) {
      invalidMetadata(`Invalid geometry_types entry in ${path}`);
    }
    if (
      encoding !== 'WKB' &&
      type.split(' ')[0]?.toLowerCase() !== encoding
    ) {
      invalidMetadata(`${path}.geometry_types conflicts with ${encoding}`);
    }
  }
}

function checkBounds(box: unknown, version: GeoVersion, path: string) {
  const lengths = version === '2.0.0' ? [4, 6, 8] : [4, 6];
  if (
    !Array.isArray(box) ||
    !lengths.includes(box.length) ||
    !Array.from(box).every(Number.isFinite)
  ) {
    invalidMetadata(
      `Invalid ${path}.bbox, expected finite coordinate bounds`,
    );
  }
  const width = box.length / 2;
  // A west longitude greater than east can span the antimeridian.
  for (let i = 1; i < width; i++) {
    if (box[i] > box[i + width]) {
      invalidMetadata(`Reversed axis ${i} in ${path}.bbox`);
    }
  }
}

function checkCovering(value: unknown, path: string) {
  if (!isObject(value) || !isObject(value.bbox)) {
    invalidMetadata(`Expected ${path}.covering.bbox`);
  }
  const keys = ['xmin', 'ymin', 'xmax', 'ymax'];
  if ('zmin' in value.bbox || 'zmax' in value.bbox) {
    keys.push('zmin', 'zmax');
  }
  let name: string | undefined;
  for (const key of keys) {
    const part = value.bbox[key];
    if (
      !Array.isArray(part) ||
      part.length !== 2 ||
      typeof part[0] !== 'string' ||
      !part[0] ||
      part[1] !== key ||
      (name !== undefined && name !== part[0])
    ) {
      invalidMetadata(`Invalid ${path}.covering.bbox.${key} path`);
    }
    name = part[0];
  }
}

function checkColumn(value: unknown, version: GeoVersion, path: string) {
  if (!isObject(value)) {
    invalidMetadata(`Expected a geometry column at ${path}`);
  }
  const { encoding, edges, epoch, crs, orientation, bbox, covering } = value;
  if (
    typeof encoding !== 'string' ||
    (encoding !== 'WKB' &&
      (version !== '1.1.0' || !Object.hasOwn(layouts, encoding)))
  ) {
    invalidMetadata(`Invalid ${path}.encoding for GeoParquet ${version}`);
  }
  checkTypes(value.geometry_types, encoding, version, path);
  if (
    edges !== undefined &&
    edges !== 'planar' &&
    edges !== 'spherical' &&
    (version !== '2.0.0' ||
      !geographyAlgorithms.some(
        (algorithm) => algorithm.toLowerCase() === edges,
      ))
  ) {
    invalidMetadata(`Invalid ${path}.edges for GeoParquet ${version}`);
  }
  if (orientation !== undefined && orientation !== 'counterclockwise') {
    invalidMetadata(`Expected counterclockwise for ${path}.orientation`);
  }
  if (epoch !== undefined && !Number.isFinite(epoch)) {
    invalidMetadata(`Expected a finite ${path}.epoch`);
  }
  if (crs !== undefined && crs !== null) {
    checkCrs(crs, path + '.crs');
  }
  if (bbox !== undefined) {
    checkBounds(bbox, version, path);
  }
  if (covering !== undefined) {
    if (version === '1.0.0') {
      invalidMetadata('GeoParquet covering requires 1.1.0 or later');
    }
    checkCovering(covering, path);
  }
}

/** Parse a geo footer value or check an already decoded metadata object. */
export function parseGeoMetadata(value: unknown): GeoMetadata {
  if (typeof value === 'string') {
    try {
      value = JSON.parse(value);
    } catch (cause) {
      throw new ParquetError(
        'INVALID_METADATA',
        'Invalid JSON in GeoParquet geo metadata',
        { cause },
      );
    }
  }
  if (!isObject(value)) {
    invalidMetadata('Expected GeoParquet geo metadata');
  }
  const { version, columns, primary_column: primary } = value;
  if (version !== '1.0.0' && version !== '1.1.0' && version !== '2.0.0') {
    invalidMetadata('Expected GeoParquet version 1.0.0, 1.1.0 or 2.0.0');
  }
  if (!isObject(columns) || !Object.keys(columns).length) {
    invalidMetadata('Expected GeoParquet columns');
  }
  if (
    typeof primary !== 'string' ||
    !primary ||
    !Object.hasOwn(columns, primary)
  ) {
    invalidMetadata('GeoParquet primary_column must name a geometry column');
  }
  for (const [name, column] of Object.entries(columns)) {
    if (!name) {
      invalidMetadata('Empty GeoParquet column name');
    }
    checkColumn(column, version, `geo.columns.${name}`);
  }
  return value as unknown as GeoMetadata;
}

function property(
  entries: readonly KeyValue[],
  key: string,
): string | undefined {
  const matches = entries.filter((entry) => entry.key === key);
  if (
    matches.length > 1 ||
    (matches.length && matches[0]?.value === undefined)
  ) {
    invalidMetadata(`Expected a single Parquet metadata value for "${key}"`);
  }
  return matches[0]?.value;
}

function nativeColumn(node: SchemaTree, entries: readonly KeyValue[]) {
  const logical = spatialType(node);
  if (!logical) {
    invalidMetadata(`Expected GEOMETRY or GEOGRAPHY: ${node.element.name}`);
  }
  const edges: Edges =
    logical.type === 'GEOMETRY'
      ? 'planar'
      : ((logical.algorithm ?? 'SPHERICAL').toLowerCase() as Edges);
  const crs = logicalCrs(logical.crs, (key) => {
    const text = property(entries, key);
    if (!key || text === undefined) {
      invalidMetadata(`Missing PROJJSON metadata key "${key}"`);
    }
    return text;
  });
  return { crs, edges };
}

function deriveMetadata(
  roots: Map<string, SchemaTree>,
  entries: readonly KeyValue[],
): GeoMetadata {
  const pairs: [string, GeoColumn][] = [];
  for (const [name, node] of roots) {
    if (!spatialType(node)) {
      continue;
    }
    const { crs, edges } = nativeColumn(node, entries);
    const column: GeoColumn = { encoding: 'WKB', geometry_types: [], edges };
    if (typeof crs === 'string') {
      column.parquetCrs = crs;
    } else if (crs !== undefined) {
      column.crs = crs;
    }
    pairs.push([name, column]);
  }
  const primary = pairs[0]?.[0];
  if (!primary) {
    invalidMetadata('Expected geo metadata or a Parquet spatial type');
  }
  return {
    version: '2.0.0',
    primary_column: primary,
    columns: Object.fromEntries(pairs),
    synthesized: true,
  };
}

/** Verify metadata against the stored columns before reading any data pages. */
export function metadataFromLayout(layout: ParquetFileLayout): GeoMetadata {
  const entries = layout.metadata.key_value_metadata ?? [];
  const roots = new Map(
    layout.tree.children.map((node) => [node.element.name, node]),
  );
  if (roots.size !== layout.tree.children.length) {
    invalidMetadata('Duplicate Parquet column name');
  }
  const text = property(entries, 'geo');
  const geo =
    text === undefined
      ? deriveMetadata(roots, entries)
      : parseGeoMetadata(text);
  checkPhysical(layout.tree, roots, geo);
  if (geo.version === '2.0.0' && text !== undefined) {
    checkStatistics(layout.metadata.row_groups, geo);
    for (const [name, node] of roots) {
      if (!spatialType(node)) {
        continue;
      }
      const { crs, edges } = nativeColumn(node, entries);
      const column = geo.columns[name];
      if (!column || !sameCrs(column.crs, crs)) {
        invalidMetadata(`Conflicting GeoParquet and Parquet CRS for ${name}`);
      }
      if ((column.edges ?? 'planar') !== edges) {
        invalidMetadata(
          `Conflicting GeoParquet and Parquet edges for ${name}`,
        );
      }
    }
  }
  return geo;
}
