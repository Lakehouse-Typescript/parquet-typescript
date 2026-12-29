import { schema, tableFromRows, type Table } from 'arrow-typescript';
import {
  decodeGeometry,
  geometryField,
  geometryInfo,
  geometryTable,
  inspectGeometry,
  inspectGeometryField,
  iterGeometryRows,
  type Dimensions,
  type Encoding,
  type GeoMetadata,
  type Geometry,
  type Layout,
} from 'arrow-typescript/geo';
import {
  metadataFromLayout,
  readParquet,
  readParquetLayout,
  writeGeoParquetRows,
  type GeoColumn,
  type ParquetInput,
  type ParquetReadOptions,
} from 'parquet-typescript';
import {
  expect,
  readAttribute,
  restoreDecimals,
  writeAttribute,
} from './attributes.js';

function object(value: unknown): value is Record<string, unknown> {
  return (
    typeof value === 'object' && value !== null && !Array.isArray(value)
  );
}

export interface GeoParquetOptions {
  readonly column?: string;
  readonly rowGroupSize?: number;
  readonly compression?: 'snappy' | 'uncompressed';
  /** Supply PROJJSON for a named CRS. Coordinates stay in the input CRS. */
  readonly projjson?: Readonly<Record<string, unknown>>;
}
export interface ReadOptions extends Omit<ParquetReadOptions, 'columns'> {
  readonly column?: string;
  readonly encoding?: Encoding;
  readonly dimensions?: Dimensions;
  readonly layout?: Layout;
  /** Attribute columns. The geometry is always selected. */
  readonly columns?: readonly string[];
}

function crsMetadata(metadata: GeoMetadata, options: GeoParquetOptions) {
  if (options.projjson !== undefined) {
    expect(object(options.projjson), 'Expected a PROJJSON object');
    return { crs: options.projjson };
  }
  const { crs } = metadata;
  if (crs === undefined) {
    return { crs: null };
  }
  if (
    crs === 'OGC:CRS84' &&
    (!metadata.crs_type || metadata.crs_type === 'authority_code')
  ) {
    return {};
  }
  expect(object(crs), 'Supply projjson for the source CRS');
  return { crs };
}

function geometryType(g: Geometry) {
  const d = inspectGeometry(g).dimensions;
  expect(d === 'XY' || d === 'XYZ', 'GeoParquet 1.1 supports XY and XYZ');
  return g.type + (d === 'XYZ' ? ' Z' : '');
}

/** Produce a GeoParquet 1.1 binary geometry column and standard geo footer. */
export function toGeoParquet(
  table: Table,
  options: GeoParquetOptions = {},
): Uint8Array {
  const info = geometryInfo(table, options.column);
  const { column, metadata } = info;
  const { rowGroupSize, compression = 'snappy' } = options;
  if (rowGroupSize !== undefined) {
    expect(
      Number.isSafeInteger(rowGroupSize) && rowGroupSize > 0,
      'Expected a positive row group size',
    );
  }
  expect(
    compression === 'snappy' || compression === 'uncompressed',
    'Unsupported compression',
  );
  expect(
    !metadata.edges || metadata.edges === 'spherical',
    'GeoParquet 1.1 supports planar and spherical edges',
  );
  const rows =
    info.encoding === 'wkb'
      ? table.toArray()
      : Array.from(iterGeometryRows(table, column));
  const fields = table.schema.fields.filter((f) => f.name !== column);
  return writeGeoParquetRows(rows, {
    geometryColumn: column,
    required: !info.nullable,
    schema: fields.map((f) => writeAttribute(f, rows)),
    ...crsMetadata(metadata, options),
    ...(metadata.edges && { edges: metadata.edges }),
    ...(rowGroupSize !== undefined && { rowGroupRowLimit: rowGroupSize }),
    compression,
  });
}

function geoMetadata(c: GeoColumn): GeoMetadata {
  const edges =
    c.edges === 'spherical' ? { edges: 'spherical' as const } : {};
  if (c.crs === null) {
    return edges;
  }
  if (c.crs === undefined) {
    return { ...edges, crs: 'OGC:CRS84', crs_type: 'authority_code' };
  }
  return { ...edges, crs: c.crs, crs_type: 'projjson' };
}

/** Read a geometry column and selected attributes in file order. */
export async function fromGeoParquet(
  input: ParquetInput,
  options: ReadOptions = {},
): Promise<Table> {
  const {
    column: requested,
    columns,
    encoding,
    layout,
    dimensions,
    ...read
  } = options;
  const file = await readParquetLayout(input, read);
  const { metadata, tree } = file;
  expect(
    metadata.key_value_metadata?.some((e) => e.key === 'geo'),
    'Expected one GeoParquet geo footer',
  );
  const geo = metadataFromLayout(file);
  expect(geo.version !== '2.0.0', 'Expected GeoParquet 1.0 or 1.1');
  const column = requested ?? geo.primary_column;
  expect(
    Object.hasOwn(geo.columns, column),
    'Unknown GeoParquet geometry column',
  );
  const c = geo.columns[column]!;
  const source = tree.children.find(
    (child) => child.element.name === column,
  )!;
  const isWkb = c.encoding === 'WKB';
  const sourceEncoding = c.encoding === 'WKB' ? 'wkb' : c.encoding;
  let xyz = false;
  if (!isWkb) {
    let child = source;
    while (child.children.length === 1) {
      child = child.children[0]!;
    }
    xyz = child.children.length === 3;
  }
  const geoInfo = inspectGeometryField(
    geometryField(column, {
      encoding: sourceEncoding,
      dimensions: xyz ? 'XYZ' : 'XY',
      metadata: geoMetadata(c),
      nullable: source.element.repetition_type !== 'REQUIRED',
    }),
  );
  const hidden = new Set(Object.keys(geo.columns));
  for (const { covering } of Object.values(geo.columns)) {
    if (covering) {
      hidden.add(covering.bbox.xmin[0]);
    }
  }
  const names =
    columns ??
    tree.children.map((x) => x.element.name).filter((k) => !hidden.has(k));
  expect(new Set(names).size === names.length, 'Duplicate projected column');
  const attributes = names.map((name) => {
    const entry = tree.children.find((v) => v.element.name === name);
    expect(entry && !hidden.has(name), 'Unknown attribute ' + name);
    return readAttribute(entry.element);
  });
  const rows = await readParquet(input, {
    ...read,
    columns: [...names, column],
  });
  restoreDecimals(rows, attributes);
  const declared = new Set(c.geometry_types);
  const keepWkb =
    isWkb &&
    (encoding === undefined || encoding === 'wkb') &&
    dimensions === undefined;
  for (const row of rows) {
    const g = decodeGeometry(row[column], geoInfo);
    if (g) {
      const kind = geometryType(g);
      if (kind.endsWith(' Z')) {
        xyz = true;
      }
      expect(
        !declared.size || declared.has(kind),
        'Geometry disagrees with GeoParquet geometry_types',
      );
    }
    if (!keepWkb) {
      row[column] = g;
    }
  }
  // Reuse validated binary values to preserve their original byte order.
  if (keepWkb) {
    return tableFromRows(
      rows,
      schema([
        ...attributes,
        geometryField(column, {
          metadata: geoInfo.metadata,
          nullable: geoInfo.nullable,
        }),
      ]),
    );
  }
  const axes = dimensions ?? (xyz ? 'XYZ' : undefined);
  return geometryTable(rows, {
    column,
    fields: attributes,
    metadata: geoInfo.metadata,
    nullable: geoInfo.nullable,
    encoding: encoding ?? sourceEncoding,
    ...(axes && { dimensions: axes }),
    ...(layout ? { layout } : {}),
  });
}
