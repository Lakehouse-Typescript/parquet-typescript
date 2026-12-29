import assert from 'node:assert/strict';
import test from 'node:test';
import {
  field,
  schema,
  tableFromRows,
  tableFromIPC,
  tableToIPC,
} from 'arrow-typescript';
import {
  encodeWKB,
  readParquet,
  readParquetLayout,
  writeGeoParquetRows,
  writeParquet,
} from 'parquet-typescript';
import { fromGeoParquet, toGeoParquet } from 'parquet-typescript/arrow';
import {
  geometryField,
  geometryTable,
  geometryRows,
  geometryInfo,
} from 'arrow-typescript/geo';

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

const rows = [
  {
    id: 9007199254740993n,
    name: 'parcelle 青',
    shape: { type: 'Point', coordinates: [1, 2] },
  },
  { id: 9007199254740992n, name: null, shape: null },
  {
    id: -9223372036854775808n,
    name: '',
    shape: { type: 'Point', coordinates: [] },
  },
];
for (const [label, metadata, expected] of [
  ['unknown', {}, null],
  ['default', { crs: 'OGC:CRS84', crs_type: 'authority_code' }, undefined],
  ['PROJJSON', { crs, crs_type: 'projjson', edges: 'spherical' }, crs],
]) {
  test(
    'GeoParquet preserves ' +
      label +
      ' coordinates and explicit nullable attributes',
    async () => {
      const table = geometryTable(rows, {
        column: 'shape',
        encoding: 'point',
        metadata,
        fields: [field('id', 'int64', false), field('name', 'utf8')],
      });
      const bytes = toGeoParquet(table, { rowGroupSize: 1 });
      const layout = await readParquetLayout(bytes);
      const footer = JSON.parse(
        layout.metadata.key_value_metadata.find((x) => x.key === 'geo')
          .value,
      );
      assert.equal(footer.primary_column, 'shape');
      assert.deepEqual(footer.columns.shape.crs, expected);
      assert.deepEqual(footer.columns.shape.geometry_types, ['Point']);
      const result = await fromGeoParquet(bytes, {
        encoding: 'point',
        layout: 'interleaved',
      });
      assert.deepEqual(geometryInfo(result).metadata, metadata);
      assert.equal(result.schema.fields[0].nullable, false);
      assert.deepEqual(
        geometryRows(tableFromIPC(tableToIPC(result, 'file'))),
        rows,
      );
      const projected = await fromGeoParquet(bytes, {
        columns: ['id'],
        limit: 1,
      });
      assert.deepEqual(geometryRows(projected), [
        { id: rows[0].id, shape: rows[0].shape },
      ]);
    },
  );
}

test('mixed and empty geometry columns retain signed ID, bytes and scalar types', async () => {
  const data = [
    {
      id: 7n,
      temp: -5.5,
      valid: false,
      code: 7,
      bytes: Uint8Array.of(1, 2),
      geometry: {
        type: 'LineString',
        coordinates: [
          [2, 3],
          [3, 4],
        ],
      },
    },
    {
      id: 9n,
      temp: 0,
      valid: true,
      code: 8,
      bytes: new Uint8Array(),
      geometry: { type: 'Point', coordinates: [1, 2, 3] },
    },
  ];
  const fields = [
    field('id', 'int64'),
    field('temp', 'float64'),
    field('valid', 'bool'),
    field('code', 'int32'),
    field('bytes', 'binary'),
  ];
  for (const rows of [data, []]) {
    const source = geometryTable(rows, { fields });
    const bytes = toGeoParquet(source, { compression: 'uncompressed' });
    const output = await fromGeoParquet(bytes);
    assert.deepEqual(geometryRows(output), rows);
    assert.deepEqual(output.schema.fields.slice(0, -1), fields);
    const range = {
      size: bytes.length,
      read: async (offset, length) =>
        bytes.slice(Number(offset), Number(offset) + length),
    };
    assert.deepEqual(geometryRows(await fromGeoParquet(range)), rows);
  }
});

test('GeoParquet explicitly rejects fields and measurements that would lose information', async () => {
  const t = geometryTable(rows, {
    column: 'shape',
    metadata: { crs: 'EPSG:2056', crs_type: 'authority_code' },
  });
  assert.throws(() => toGeoParquet(t), /projjson/);
  assert.throws(
    () =>
      toGeoParquet(t, { projjson: { type: 'GeographicCRS', name: 'Test' } }),
    /datum|crs/i,
  );
  const withCrs = await fromGeoParquet(toGeoParquet(t, { projjson: crs }));
  assert.deepEqual(geometryInfo(withCrs).metadata, {
    crs,
    crs_type: 'projjson',
  });
  const measured = geometryTable([
    {
      geometry: { type: 'Point', coordinates: [1, 2, 3], dimensions: 'XYM' },
    },
  ]);
  assert.throws(() => toGeoParquet(measured), /XY and XYZ/);
  assert.throws(
    () =>
      toGeoParquet(geometryTable([{ geometry: null }]), { rowGroupSize: 0 }),
    /positive/,
  );
  const bytes = toGeoParquet(geometryTable(rows, { column: 'shape' }));
  await assert.rejects(
    fromGeoParquet(bytes, { columns: ['missing'] }),
    /Unknown attribute/,
  );
  await assert.rejects(
    fromGeoParquet(bytes, { column: 'unknown' }),
    /Unknown GeoParquet/,
  );
  await assert.rejects(
    fromGeoParquet(writeParquet([{ name: 'id', type: 'int' }], [{ id: 1 }])),
    /geo footer/,
  );
  const controller = new AbortController();
  controller.abort(new Error('stop reading'));
  await assert.rejects(
    fromGeoParquet(bytes, { signal: controller.signal }),
    /stop reading/,
  );
});

test('validated big-endian WKB passes through both adapters byte for byte', async () => {
  const wkb = encodeWKB(rows[0].shape, { littleEndian: false });
  const table = tableFromRows(
    [{ shape: wkb }],
    schema([geometryField('shape', { nullable: false })]),
  );
  const bytes = toGeoParquet(table);
  assert.deepEqual((await readParquet(bytes))[0].shape, wkb);
  const result = await fromGeoParquet(bytes);
  assert.deepEqual(result.getChild('shape').get(0), wkb);
  assert.equal(geometryInfo(result).nullable, false);
  const bad = tableFromRows([{ shape: wkb.subarray(0, 8) }], table.schema);
  assert.throws(() => toGeoParquet(bad), /WKB/);
});

test('native XYZ and WKB columns share a file with a covering and a filter', async () => {
  const data = [
    {
      id: 1,
      start: { type: 'Point', coordinates: [9, 8, 7] },
      end: rows[0].shape,
    },
    { id: 2, start: null, end: null },
  ];
  const bytes = writeGeoParquetRows(data, {
    geometryColumn: 'start',
    geometryColumns: {
      start: { encoding: 'point' },
      end: { covering: true },
    },
  });
  const primary = await fromGeoParquet(bytes);
  assert.deepEqual(
    geometryRows(primary),
    data.map(({ id, start }) => ({ id, start })),
  );
  assert.equal(geometryInfo(primary).dimensions, 'XYZ');
  const projected = await fromGeoParquet(bytes, {
    column: 'end',
    columns: [],
    filter: { column: 'id', op: 'eq', value: 1 },
  });
  assert.deepEqual(geometryRows(projected), [{ end: rows[0].shape }]);
  await assert.rejects(
    fromGeoParquet(bytes, { columns: ['id', 'id'] }),
    /Duplicate/,
  );
  await assert.rejects(
    fromGeoParquet(bytes, { columns: ['end'] }),
    /Unknown attribute/,
  );
});
