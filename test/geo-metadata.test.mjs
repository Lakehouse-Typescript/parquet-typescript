import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  readParquetLayout,
  writeParquet,
  writeGeoParquetRows,
} from '../dist/index.js';
import {
  parseGeoMetadata,
  metadataFromLayout,
  nativeDimensions,
} from '../dist/geo/metadata.js';
import { nativeType } from '../dist/geo/native.js';

const wkb = { encoding: 'WKB', geometry_types: ['Point'] };

function geo(column = wkb, version = '1.1.0') {
  return { version, primary_column: 'g', columns: { g: column } };
}

async function layout(type, description, extra = []) {
  const metadata = description && { geo: JSON.stringify(description) };
  const bytes = writeParquet([{ name: 'g', type }, ...extra], [], {
    metadata,
  });
  return readParquetLayout(bytes);
}

function invalid(check, pattern) {
  assert.throws(check, (error) => {
    assert.equal(error.icebergCode, 'INVALID_METADATA');
    assert.match(error.message, pattern);
    return true;
  });
}

const crs = {
  type: 'GeographicCRS',
  name: 'WGS 84',
  datum: {
    type: 'GeodeticReferenceFrame',
    name: 'World Geodetic System 1984',
    ellipsoid: {
      name: 'WGS 84',
      semi_major_axis: 6378137,
      inverse_flattening: 298.257223563,
    },
  },
  id: { authority: 'EPSG', code: 4326 },
};

test('geo metadata retains extensions, all CRS states and wrapped bboxes', () => {
  const description = {
    ...geo(),
    creator: { name: 'example' },
    columns: {
      g: { ...wkb, bbox: [175, -1, -175, 1], epoch: 2020.5 },
      h: { ...wkb, crs: null },
      k: { ...wkb, crs, geometry_types: [], orientation: 'counterclockwise' },
    },
  };
  assert.deepEqual(
    parseGeoMetadata(JSON.stringify(description)),
    description,
  );
  assert.equal(
    Object.hasOwn(parseGeoMetadata(description).columns.g, 'crs'),
    false,
  );
});

test('metadata parser identifies malformed and ambiguous fields', () => {
  for (const [value, pattern] of [
    ['bad JSON', /JSON/],
    [null, /metadata/],
    [{ ...geo(), version: 'v1.1.0' }, /version/],
    [{ ...geo(), columns: {} }, /columns/],
    [{ ...geo(), primary_column: 'toString' }, /primary_column/],
    [{ ...geo(), columns: { g: null } }, /column/],
    [geo({ ...wkb, encoding: 'wkb' }), /encoding/],
    [geo({ ...wkb, geometry_types: ['Point', 'Point'] }), /geometry_types/],
    [geo({ ...wkb, geometry_types: ['Linestring'] }), /geometry_types/],
    [geo({ ...wkb, geometry_types: ['Point M'] }), /geometry_types/],
    [geo({ ...wkb, orientation: 'clockwise' }), /orientation/],
    [geo({ ...wkb, edges: 'karney' }), /edges/],
    [geo({ ...wkb, epoch: NaN }), /epoch/],
    [geo({ ...wkb, bbox: [0, 1, 2, 0] }), /axis/],
    [geo({ ...wkb, bbox: [0, 1, 2, 3, 4] }), /bbox/],
    [geo({ ...wkb, bbox: [0, 1, 2, Infinity] }), /bbox/],
    [geo({ ...wkb, crs: 'EPSG:4326' }), /PROJJSON/],
    [geo({ ...wkb, crs: { type: 'GeographicCRS', name: 'WGS' } }), /datum/],
    [geo({ ...wkb, crs: { ...crs, id: {} } }), /authority/],
  ]) {
    invalid(() => parseGeoMetadata(value), pattern);
  }
});

test('GeoParquet 1.1 native encodings and 2.0 measures are versioned', () => {
  const measured = {
    ...wkb,
    geometry_types: ['Point M', 'Point ZM'],
    bbox: [1, 2, 3, 4, 5, 6, 7, 8],
    edges: 'karney',
  };
  const native = { ...wkb, encoding: 'point' };
  assert.deepEqual(
    parseGeoMetadata(geo(measured, '2.0.0')).columns.g,
    measured,
  );
  for (const version of ['1.0.0', '2.0.0']) {
    invalid(() => parseGeoMetadata(geo(native, version)), /encoding/);
  }
  invalid(
    () => parseGeoMetadata(geo({ ...native, encoding: 'polygon' })),
    /conflicts/,
  );
  invalid(
    () => parseGeoMetadata(geo({ ...wkb, bbox: measured.bbox })),
    /bbox/,
  );
});

test('WKB requires root, BYTE_ARRAY and singular repetition', async () => {
  const valid = await layout('binary', geo(wkb, '1.0.0'));
  assert.deepEqual(metadataFromLayout(valid), geo(wkb, '1.0.0'));
  for (const type of ['int', 'fixed[16]', 'string']) {
    const file = await layout(type, geo());
    invalid(() => metadataFromLayout(file), /BYTE_ARRAY/);
  }
  valid.tree.children[0].element.repetition_type = 'REPEATED';
  invalid(() => metadataFromLayout(valid), /OPTIONAL/);
  const missing = await layout('binary');
  invalid(() => metadataFromLayout(missing), /geo metadata/);
  const duplicated = await layout('binary', geo());
  duplicated.metadata.key_value_metadata.push({ key: 'geo', value: '{}' });
  invalid(() => metadataFromLayout(duplicated), /single/);
});

test('all six separated native encodings support XY and XYZ', async () => {
  for (const type of [
    'Point',
    'LineString',
    'Polygon',
    'MultiPoint',
    'MultiLineString',
    'MultiPolygon',
  ]) {
    const encoding = type.toLowerCase();
    for (const axes of ['XY', 'XYZ']) {
      const description = geo({
        encoding,
        geometry_types: [type + (axes === 'XYZ' ? ' Z' : '')],
      });
      const file = await layout(nativeType(encoding, axes), description);
      assert.deepEqual(metadataFromLayout(file), description);
      assert.equal(nativeDimensions(file.tree.children[0], encoding), axes);
    }
  }
});

test('native depth, coordinate order and type are enforced', async () => {
  const point = geo({ ...wkb, encoding: 'point' });
  const z = await layout(nativeType('point', 'XYZ'), point);
  invalid(() => metadataFromLayout(z), /Point Z/);
  const line = geo({ encoding: 'linestring', geometry_types: [] });
  const flat = await layout(nativeType('point', 'XY'), line);
  invalid(() => metadataFromLayout(flat), /LIST/);
  for (const fields of [
    [
      { name: 'x', type: 'float' },
      { name: 'y', type: 'float' },
    ],
    [
      { name: 'y', type: 'double' },
      { name: 'x', type: 'double' },
    ],
  ]) {
    const file = await layout({ type: 'struct', fields }, point);
    invalid(() => metadataFromLayout(file), /DOUBLE fields/);
  }
});

const axes = ['xmin', 'ymin', 'xmax', 'ymax'];
const bbox = Object.fromEntries(axes.map((key) => [key, ['bounds', key]]));
const covered = geo({ ...wkb, covering: { bbox } });

test('covering paths identify the same physical bounding group', async () => {
  const field = {
    name: 'bounds',
    type: {
      type: 'struct',
      fields: axes.map((name) => ({ name, type: 'float' })),
    },
  };
  const file = await layout('binary', covered, [field]);
  assert.deepEqual(metadataFromLayout(file), covered);
  for (const patch of [
    { xmin: ['other', 'xmin'] },
    { ymin: ['bounds', 'xmax'] },
    { xmax: undefined },
    { zmin: ['bounds', 'zmin'] },
  ]) {
    const value = geo({ ...wkb, covering: { bbox: { ...bbox, ...patch } } });
    invalid(() => parseGeoMetadata(value), /covering/);
  }
  const absent = await layout('binary', covered);
  invalid(() => metadataFromLayout(absent), /covering/);
  const required = await layout('binary', covered, [
    { ...field, required: true },
  ]);
  invalid(() => metadataFromLayout(required), /repetition/);
  field.type.fields.at(-1).type = 'double';
  const mixed = await layout('binary', covered, [field]);
  invalid(() => metadataFromLayout(mixed), /FLOAT fields/);
});

test('2.0 requires native logical types and consistent CRS and edges', async () => {
  const value = geo({ ...wkb, crs }, '2.0.0');
  const supported = await layout('geometry(EPSG:4326)', value);
  assert.deepEqual(metadataFromLayout(supported), value);
  const binary = await layout('binary', value);
  invalid(() => metadataFromLayout(binary), /GEOMETRY/);
  const other = await layout('geometry(EPSG:3857)', value);
  invalid(() => metadataFromLayout(other), /CRS/);
  const unknown = await layout('geometry(srid:0)', value);
  invalid(() => metadataFromLayout(unknown), /CRS/);
  const sphere = await layout('geography', value);
  invalid(() => metadataFromLayout(sphere), /edges/);
  const karney = geo({ ...wkb, edges: 'karney' }, '2.0.0');
  const geodesic = await layout('geography(OGC:CRS84,karney)', karney);
  assert.deepEqual(metadataFromLayout(geodesic), karney);
  const two = await layout('geometry', value, [
    { name: 'other', type: 'geometry' },
  ]);
  invalid(() => metadataFromLayout(two), /geo.columns/);
});

test('Parquet-native spatial files expose authority, embedded and indirect CRS', async () => {
  const file = await layout('geography(EPSG:4326)', undefined, [
    { name: 'local', type: 'geometry(srid:0)' },
  ]);
  const derived = metadataFromLayout(file);
  assert.equal(derived.synthesized, true);
  assert.equal(derived.primary_column, 'g');
  assert.equal(derived.columns.g.parquetCrs, 'EPSG:4326');
  assert.equal(derived.columns.g.edges, 'spherical');
  assert.equal(derived.columns.local.crs, null);
  const projected = await layout('geometry(' + JSON.stringify(crs) + ')');
  assert.deepEqual(metadataFromLayout(projected).columns.g.crs, crs);
  const logical = projected.tree.children[0].element.logical_type;
  logical.crs = 'projjson:projection';
  invalid(() => metadataFromLayout(projected), /projection/);
  projected.metadata.key_value_metadata = [
    { key: 'projection', value: JSON.stringify(crs) },
  ];
  assert.deepEqual(metadataFromLayout(projected).columns.g.crs, crs);
});

test('XYZ native arrays can include dimensionless empty lists', async () => {
  const description = geo({
    encoding: 'multipoint',
    geometry_types: ['MultiPoint', 'MultiPoint Z'],
  });
  const file = await layout(nativeType('multipoint', 'XYZ'), description);
  assert.deepEqual(metadataFromLayout(file), description);
  const flat = await layout(nativeType('multipoint', 'XY'), description);
  invalid(() => metadataFromLayout(flat), /MultiPoint/);
});

test('2.0 geometry_types and native row group statistics agree', async () => {
  const bytes = writeGeoParquetRows(
    [
      { geometry: { type: 'Point', coordinates: [10, 20, 30] } },
      { geometry: { type: 'Point', coordinates: [4, 2, 1, 3] } },
    ],
    { version: '2.0.0' },
  );
  const file = await readParquetLayout(bytes);
  const stats =
    file.metadata.row_groups[0].columns[0].meta_data.geospatial_statistics;
  assert.deepEqual(stats.geospatial_types, [1001, 3001]);
  assert.deepEqual(metadataFromLayout(file).columns.geometry.geometry_types, [
    'Point Z',
    'Point ZM',
  ]);
  stats.geospatial_types = [];
  assert.equal(metadataFromLayout(file).version, '2.0.0');
  stats.geospatial_types = [1001, 1001];
  invalid(() => metadataFromLayout(file), /geospatial_types/);
  stats.geospatial_types = [1001, 2001];
  invalid(() => metadataFromLayout(file), /geospatial_types/);
});

test('3D coverings can preserve optional z coordinates', async () => {
  const axes = ['xmin', 'ymin', 'zmin', 'xmax', 'ymax', 'zmax'];
  const column = {
    ...wkb,
    geometry_types: ['Point Z'],
    covering: {
      bbox: Object.fromEntries(axes.map((key) => [key, ['bounds', key]])),
    },
  };
  const bounds = {
    name: 'bounds',
    type: {
      type: 'struct',
      fields: axes.map((name) => ({ name, type: 'double' })),
    },
  };
  const file = await layout('binary', geo(column), [bounds]);
  assert.deepEqual(metadataFromLayout(file), geo(column));
  file.tree.children[1].children.reverse();
  invalid(() => metadataFromLayout(file), /DOUBLE fields/);
});
