import { captureReadLimits } from '../io/read-limits.js';
import { ParquetError } from '../errors.js';
import type { ParquetFilter } from '../filter-types.js';
import type { RangeFile } from '../io/range-file.js';
import { readParquetLayout, streamParquet } from '../public-read.js';
import type {
  ParquetInput,
  ParquetFileLayout,
  ParquetReadOptions,
  ParquetMetadataOptions,
} from '../public-read.js';
import { metadataFromLayout, nativeDimensions } from './metadata.js';
import type { GeoMetadata } from './metadata.js';
import { decodeWKB, decodeNative } from './geometry.js';
import type { Geometry } from './geometry.js';
import { readAttributes, decodeProperties, featureOf } from './properties.js';
import type { Feature, FeatureCollection, Row } from './properties.js';
import { overlaps, queryBox, xy } from './bounds.js';

export interface GeoParquetReadOptions extends Omit<
  ParquetReadOptions,
  'columns'
> {
  /** Properties for GeoJSON, or physical column names for the row API. */
  columns?: readonly string[];
  geometryColumn?: string;
  /** Inclusive west, south, east, north, in the column's own CRS. */
  bbox?: readonly number[];
}

export interface GeoParquetInfo {
  geo: GeoMetadata;
  rowCount: bigint;
  rowGroups: number;
  columns: string[];
  footerBytes: number;
}

function describe(layout: ParquetFileLayout): GeoParquetInfo {
  const { tree, metadata } = layout;
  return {
    geo: metadataFromLayout(layout),
    rowCount: metadata.num_rows,
    rowGroups: metadata.row_groups.length,
    columns: tree.children.map((node) => node.element.name),
    footerBytes: metadata.metadata_length,
  };
}

/** Fetch the header and footer without reading any data pages. */
export async function inspectGeoParquet(
  input: ParquetInput,
  options: ParquetMetadataOptions = {},
): Promise<GeoParquetInfo> {
  return describe(await readParquetLayout(input, options));
}

// The metadata and data readers share footer ranges, even for remote files.
// Stop retaining reads once the layout is known so streaming stays bounded.
export async function openGeo(
  input: ParquetInput,
  options: ParquetMetadataOptions,
) {
  const cache = new Map<string, Uint8Array>();
  let readingFooter = true;
  let source: ParquetInput = input;
  if ('read' in input || 'readRange' in input) {
    source = {
      size: input.size,
      async read(offset, length, signal) {
        signal?.throwIfAborted();
        const key = offset + ':' + length;
        const hit = cache.get(key);
        if (hit) {
          return hit;
        }
        const bytes =
          'read' in input
            ? await input.read(offset, length, signal)
            : await input.readRange(offset, length, signal);
        if (readingFooter) {
          cache.set(key, bytes);
        }
        return bytes;
      },
    } satisfies RangeFile;
  }
  const layout = await readParquetLayout(source, options);
  readingFooter = false;
  const info = describe(layout);
  const { geo } = info;
  const dimensions = new Map<string, 'XY' | 'XYZ'>();
  const cover = new Set<string>();
  for (const node of layout.tree.children) {
    const name = node.element.name;
    if (!Object.hasOwn(geo.columns, name)) {
      continue;
    }
    const column = geo.columns[name]!;
    if (column.covering) {
      cover.add(column.covering.bbox.xmin[0]);
    }
    if (column.encoding !== 'WKB') {
      dimensions.set(name, nativeDimensions(node, column.encoding));
    }
  }
  function decode(name: string, value: unknown): Geometry | null {
    if (value === null) {
      return null;
    }
    const { encoding } = geo.columns[name]!;
    if (encoding !== 'WKB') {
      return decodeNative(value, encoding, dimensions.get(name));
    }
    if (!(value instanceof Uint8Array)) {
      throw new ParquetError('CORRUPT_DATA', 'Expected WKB in ' + name);
    }
    return decodeWKB(value);
  }
  const properties = info.columns.filter(
    (name) => !cover.has(name) && !Object.hasOwn(geo.columns, name),
  );
  const attr = readAttributes(
    layout.metadata.key_value_metadata,
    new Set(properties),
  );
  return { source, layout, info, decode, properties, attr, cover };
}

type File = Awaited<ReturnType<typeof openGeo>>;

function projection(
  file: File,
  name: string,
  requested: readonly string[] | undefined,
  features: boolean,
) {
  const { info, attr, properties, cover } = file;
  const columns =
    requested ??
    (features ? properties : info.columns.filter((key) => !cover.has(key)));
  const allowed = features ? properties : info.columns;
  if (
    !Array.isArray(columns) ||
    columns.some((key) => !allowed.includes(key)) ||
    new Set(columns).size !== columns.length
  ) {
    throw new ParquetError(
      'INVALID_ARGUMENT',
      'Expected distinct existing ' +
        (features ? 'property' : 'column') +
        ' names',
    );
  }
  const selected = new Set(columns);
  if (features) {
    selected.add(name);
    if (attr.id) {
      selected.add(attr.id);
    }
    if (attr.missing) {
      selected.add(attr.missing);
    }
  }
  return [...selected];
}

async function* scan(
  file: File,
  name: string,
  options: GeoParquetReadOptions,
  features: boolean,
) {
  const { info, decode, source, attr } = file;
  const {
    geometryColumn: _geometryColumn,
    columns: requested,
    bbox,
    ...read
  } = options;
  const { geo } = info;
  if (!Object.hasOwn(geo.columns, name)) {
    throw new ParquetError(
      'INVALID_ARGUMENT',
      'Unknown geometry column: ' + name,
    );
  }
  const column = geo.columns[name]!;
  const columns = projection(file, name, requested, features);
  const geometries = columns.filter((key) => Object.hasOwn(geo.columns, key));
  if (bbox !== undefined) {
    const query = queryBox(bbox);
    if (
      column.bbox &&
      !overlaps(
        query,
        xy(column.bbox),
        !!column.edges && column.edges !== 'planar',
      )
    ) {
      return;
    }
    const spatial: ParquetFilter = {
      op: 'bbox',
      column: name,
      bbox,
      encoding: column.encoding,
      ...(column.edges && { edges: column.edges }),
      ...(column.covering && { covering: column.covering.bbox.xmin[0] }),
    };
    read.filter = read.filter
      ? { op: 'and', predicates: [read.filter, spatial] }
      : spatial;
  }
  for await (const row of streamParquet(source, { ...read, columns })) {
    for (const key of geometries) {
      row[key] = decode(key, row[key]);
    }
    decodeProperties(row, attr);
    yield row;
  }
}

export function streamGeoParquetRows(
  input: ParquetInput,
  options: GeoParquetReadOptions = {},
): AsyncGenerator<Row> {
  return geoRows(input, captureReadLimits(options));
}

async function* geoRows(
  input: ParquetInput, options: GeoParquetReadOptions,
): AsyncGenerator<Row> {
  const file = await openGeo(input, options);
  yield* scan(
    file,
    options.geometryColumn ?? file.info.geo.primary_column,
    options,
    false,
  );
}

async function collect<T>(items: AsyncIterable<T>): Promise<T[]> {
  const output: T[] = [];
  for await (const item of items) {
    output.push(item);
  }
  return output;
}

export function readGeoParquetRows(
  input: ParquetInput,
  options: GeoParquetReadOptions = {},
): Promise<Row[]> {
  return collect(streamGeoParquetRows(input, options));
}

/** Stream one GeoJSON feature per selected row. */
export function streamGeoParquet(
  input: ParquetInput,
  options: GeoParquetReadOptions = {},
): AsyncGenerator<Feature> {
  return geoFeatures(input, captureReadLimits(options));
}

async function* geoFeatures(
  input: ParquetInput, options: GeoParquetReadOptions,
): AsyncGenerator<Feature> {
  const file = await openGeo(input, options);
  const name = options.geometryColumn ?? file.info.geo.primary_column;
  for await (const row of scan(file, name, options, true)) {
    yield featureOf(row, name, file.attr);
  }
}

export async function readGeoParquet(
  input: ParquetInput,
  options: GeoParquetReadOptions = {},
): Promise<FeatureCollection> {
  return {
    type: 'FeatureCollection',
    features: await collect(streamGeoParquet(input, options)),
  };
}
