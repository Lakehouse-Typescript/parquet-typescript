import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeWKB,
  encodeWKB,
  inspectGeoParquet,
  readGeoParquet,
  readGeoParquetRows,
  readParquet,
  readParquetLayout,
  streamGeoParquet,
  streamGeoParquetRows,
  validateGeoParquet,
  writeGeoParquet,
  writeGeoParquetRows,
  writeGeoParquetStream,
  writeParquet,
  writeParquetStream,
} from 'parquet-typescript';

const point = (...coordinates) => ({ type: 'Point', coordinates });
const feature = (geometry, properties = {}, id) => ({
  type: 'Feature',
  geometry,
  properties,
  ...(id !== undefined && { id }),
});
const layer = (...features) => ({ type: 'FeatureCollection', features });
const bytesOf = async (chunks) =>
  Buffer.concat(await Array.fromAsync(chunks));
const line = {
  type: 'LineString',
  coordinates: [
    [0, 0],
    [1, 2],
  ],
};
const ring = [
  [0, 0],
  [2, 0],
  [1, 2],
  [0, 0],
];
const polygon = { type: 'Polygon', coordinates: [ring] };
const geometries = [
  point(1, 2),
  line,
  polygon,
  { type: 'MultiPoint', coordinates: line.coordinates },
  { type: 'MultiLineString', coordinates: [line.coordinates] },
  { type: 'MultiPolygon', coordinates: [[ring]] },
];

for (const version of ['1.0.0', '1.1.0', '2.0.0']) {
  test(
    'round trip mixed WKB and real Parquet columns in ' + version,
    async () => {
      const items = [
        ...geometries,
        { type: 'GeometryCollection', geometries },
        point(1, 2, 3),
        point(),
        null,
      ];
      const input = layer(
        ...items.map((g, i) =>
          feature(
            g,
            {
              label: 'item ' + i,
              i,
              active: i % 2 === 0,
              tags: ['one', null],
              nested: { country: 'DE', score: 5.7 },
            },
            i,
          ),
        ),
      );
      const file = writeGeoParquet(input, {
        version,
        covering: version !== '1.0.0',
        metadata: { owner: 'Geo' },
      });
      assert.deepEqual(await readGeoParquet(file), input);
      const info = await validateGeoParquet(file);
      assert.equal(info.rowCount, BigInt(items.length));
      assert.equal(info.geo.version, version);
      assert.deepEqual(info.geo.columns.geometry.bbox, [0, 0, 3, 2, 2, 3]);
      const { metadata } = await readParquetLayout(file);
      assert.equal(
        metadata.key_value_metadata.find((k) => k.key === 'owner').value,
        'Geo',
      );
      const geom = metadata.schema.find((c) => c.name === 'geometry');
      assert.equal(geom.type, 'BYTE_ARRAY');
      assert.equal(
        geom.logical_type?.type,
        version === '2.0.0' ? 'GEOMETRY' : undefined,
      );
      const [first] = await readParquet(file, {
        columns: ['geometry', 'i'],
        limit: 1,
      });
      assert.deepEqual(decodeWKB(first.geometry), items[0]);
      assert.equal(first.i, 0);
    },
  );

  test(
    'empty and all-null tables remain readable for ' + version,
    async () => {
      for (const input of [layer(), layer(feature(null, null))]) {
        const file = writeGeoParquet(input, { version });
        const { geo } = await validateGeoParquet(file);
        assert.deepEqual(geo.columns.geometry.geometry_types, []);
        assert.equal(geo.columns.geometry.bbox, undefined);
        assert.deepEqual(await readGeoParquet(file), input);
        assert.deepEqual(
          await readGeoParquetRows(file, { bbox: [0, 0, 1, 1] }),
          [],
        );
      }
    },
  );
}

test('GeoJSON preserves distinct IDs, missing and null properties and colliding names', async () => {
  const input = layer(
    feature(
      point(3, 4),
      { id: 'one', geometry: 'shape', bbox: 2, info: [1, 'a'] },
      0,
    ),
    feature(null, null, 'a'),
    feature(point(0, 0), { id: null, info: { priority: 5 } }),
    feature(point(-1, 2), {}),
  );
  const bytes = writeGeoParquet(input, { covering: true });
  assert.deepEqual(await readGeoParquet(bytes), input);
  assert.deepEqual(
    await readGeoParquet(bytes, { columns: ['id'] }),
    layer(
      feature(point(3, 4), { id: 'one' }, 0),
      feature(null, null, 'a'),
      feature(point(0, 0), { id: null }),
      feature(point(-1, 2), {}),
    ),
  );
  assert.throws(
    () => writeGeoParquet(input, { geometryColumn: 'geometry' }),
    /conflict/,
  );
  assert.throws(
    () => writeGeoParquet(input, { covering: 'bbox' }),
    /unique/,
  );
});

for (const g of geometries) {
  test(
    'native ' + g.type + ' including empty and null geometry',
    async () => {
      const empty = { type: g.type, coordinates: [] };
      const input = layer(feature(empty), feature(g), feature(null));
      const bytes = writeGeoParquet(input, {
        encoding: 'native',
        covering: true,
      });
      const { geo } = await validateGeoParquet(bytes);
      assert.equal(geo.columns.geometry.encoding, g.type.toLowerCase());
      assert.deepEqual(await readGeoParquet(bytes), input);
      assert.deepEqual(
        await readGeoParquet(bytes, { bbox: [0, 0, 2, 2] }),
        layer(feature(g)),
      );
    },
  );
}

test('a leading empty native list adopts the populated XYZ schema', async () => {
  const g = {
    type: 'LineString',
    coordinates: [
      [1, 2, 3],
      [4, 5, 6],
    ],
  };
  const rows = [
    { geometry: { type: 'LineString', coordinates: [] } },
    { geometry: g },
  ];
  const bytes = writeGeoParquetRows(rows, { encoding: 'native' });
  const { geo } = await validateGeoParquet(bytes);
  assert.deepEqual(geo.columns.geometry.geometry_types, ['LineString Z']);
  const [first, second] = await readGeoParquetRows(bytes);
  assert.equal(first.geometry.dimensions, 'XYZ');
  assert.deepEqual(second.geometry, g);
});

test('measured coordinates, mixed dimensions and geographic edges survive 2.0', async () => {
  const rows = [
    { geometry: { ...point(-1, 3, 7), dimensions: 'XYM' } },
    { geometry: point(3, 4, 5, 6) },
  ];
  for (const edges of [
    'planar',
    'spherical',
    'vincenty',
    'thomas',
    'andoyer',
    'karney',
  ]) {
    const bytes = writeGeoParquetRows(rows, {
      version: '2.0.0',
      edges,
      crs: null,
    });
    const { geo } = await validateGeoParquet(bytes);
    assert.deepEqual(geo.columns.geometry.geometry_types, [
      'Point M',
      'Point ZM',
    ]);
    assert.deepEqual(geo.columns.geometry.bbox, [-1, 3, 5, 6, 3, 4, 5, 7]);
    assert.deepEqual(await readGeoParquetRows(bytes), rows);
    const { metadata } = await readParquetLayout(bytes);
    const type = metadata.schema[1].logical_type;
    assert.equal(type.crs, 'srid:0');
    assert.equal(type.type, edges === 'planar' ? 'GEOMETRY' : 'GEOGRAPHY');
    if (edges !== 'planar') {
      assert.equal(type.algorithm, edges.toUpperCase());
    }
  }
  assert.throws(() => writeGeoParquetRows(rows), /Measured/);
});

test('multiple spatial columns keep independent CRS, projections and covers', async () => {
  const rows = [
    { id: 9007199254740995n, a: point(0, 0), b: point(3, 4) },
    { id: 2n, a: point(3, 4), b: null },
  ];
  const file = writeGeoParquetRows(rows, {
    geometryColumn: 'b',
    geometryColumns: {
      a: { encoding: 'point', covering: true },
      b: { crs: null, covering: true },
    },
  });
  const { geo } = await validateGeoParquet(file);
  assert.equal(geo.primary_column, 'b');
  assert.equal(geo.columns.b.crs, null);
  assert.ok(!('crs' in geo.columns.a));
  assert.deepEqual(await readGeoParquetRows(file), rows);
  assert.deepEqual(
    await readGeoParquetRows(file, { columns: ['a'], bbox: [2, 3, 4, 5] }),
    [{ a: point(0, 0) }],
  );
  assert.deepEqual(
    await readGeoParquet(file, {
      geometryColumn: 'a',
      columns: [],
      bbox: [2, 3, 4, 5],
    }),
    layer(feature(point(3, 4))),
  );
  await assert.rejects(
    readGeoParquet(file, { geometryColumn: 'other' }),
    /Unknown geometry/,
  );
});

test('streamed batches share final metadata, projection and filter-before-limit', async () => {
  const rows = [
    { id: 1, geometry: null },
    { id: 2, geometry: point(3, 4) },
    { id: 3, geometry: line },
  ];
  const schema = [{ name: 'id', type: 'int', required: true }];
  for (const data of [[], rows]) {
    const input = async function* () {
      yield* data;
    };
    const file = await bytesOf(
      writeGeoParquetStream(input(), {
        schema,
        batchRows: 1,
        version: '2.0.0',
        metadata: { tag: 'stream' },
      }),
    );
    const { rowGroups, geo } = await validateGeoParquet(file);
    assert.equal(rowGroups, data.length);
    assert.deepEqual(
      await Array.fromAsync(streamGeoParquetRows(file)),
      data,
    );
    if (data.length) {
      assert.deepEqual(geo.columns.geometry.geometry_types, [
        'LineString',
        'Point',
      ]);
      const matches = streamGeoParquet(file, {
        columns: [],
        limit: 1,
        bbox: [0, 0, 3, 4],
        filter: { op: 'gt', column: 'id', value: 2 },
      });
      assert.deepEqual(await Array.fromAsync(matches), [feature(line)]);
    }
  }
});

test('general Parquet metadata is identical in array, empty and batched writes', async () => {
  const schema = [{ name: 'i', type: 'int' }];
  const metadata = { name: 'München', 'lake:stage': 'α', empty: '' };
  for (const data of [[], [{ i: 4 }, { i: 5 }]]) {
    for (const file of [
      writeParquet(schema, data, { metadata }),
      await bytesOf(
        writeParquetStream(schema, data, { metadata, batchRows: 1 }),
      ),
    ]) {
      const { metadata: layout } = await readParquetLayout(file);
      assert.deepEqual(
        layout.key_value_metadata,
        Object.entries(metadata).map(([key, value]) => ({ key, value })),
      );
    }
  }
  assert.throws(
    () => writeParquet(schema, [], { metadata: { a: 42 } }),
    /string metadata/,
  );
});

test('native spatial Parquet can be read without the GeoParquet footer extension', async () => {
  const g = point(1, 2);
  const bytes = writeParquet(
    [{ name: 'location', type: 'geometry(EPSG:3857)' }],
    [{ location: encodeWKB(g) }],
  );
  const { geo } = await inspectGeoParquet(bytes);
  assert.equal(geo.synthesized, true);
  assert.equal(geo.columns.location.parquetCrs, 'EPSG:3857');
  assert.deepEqual(await readGeoParquet(bytes), layer(feature(g)));
  await assert.rejects(validateGeoParquet(bytes), /requires geo metadata/);
});

test('malformed declarations and corrupted rows fail with context', async () => {
  function file(bytes, overrides = {}) {
    const geo = JSON.stringify({
      version: '1.1.0',
      primary_column: 'g',
      columns: {
        g: { geometry_types: ['Point'], encoding: 'WKB', ...overrides },
      },
    });
    return writeParquet([{ name: 'g', type: 'binary' }], [{ g: bytes }], {
      metadata: { geo },
    });
  }
  const bytes = encodeWKB(point(9, 3));
  await assert.rejects(
    validateGeoParquet(file(bytes.subarray(0, 8))),
    /Row 0, g/,
  );
  await assert.rejects(
    validateGeoParquet(file(bytes, { bbox: [1, 1, 2, 2] })),
    /outside/,
  );
  await assert.rejects(
    validateGeoParquet(file(bytes, { geometry_types: ['Polygon'] })),
    /Unexpected geometry/,
  );
  await assert.rejects(
    validateGeoParquet(
      file(bytes, { geometry_types: ['Point', 'Polygon'] }),
    ),
    /Missing declared/,
  );
  assert.throws(
    () =>
      writeGeoParquetRows([{ geometry: point(0, 91) }], {
        edges: 'spherical',
      }),
    /out-of-range/,
  );
  assert.throws(
    () => writeGeoParquetRows([{ geometry: line }], { encoding: 'point' }),
    /Point/,
  );
  assert.throws(
    () => writeGeoParquetRows([], { version: '1.0.0', covering: true }),
    /covering/,
  );
  assert.throws(
    () => writeGeoParquetRows([], { metadata: { geo: '{}' } }),
    /Reserved/,
  );
  assert.throws(
    () => writeGeoParquetRows([{ geometry: null }], { required: true }),
    /Missing geometry/,
  );
});

test('binary WKB keeps byte order, types and bounds in both row writers', async () => {
  const value = point(3, -2, 9);
  const wkb = encodeWKB(value, { littleEndian: false });
  const rows = [{ geometry: wkb }, { geometry: null }];
  const options = { schema: [], covering: true };
  for (const bytes of [
    writeGeoParquetRows(rows, options),
    await bytesOf(writeGeoParquetStream(rows, options)),
  ]) {
    const { geo } = await validateGeoParquet(bytes);
    assert.deepEqual(geo.columns.geometry.bbox, [3, -2, 9, 3, -2, 9]);
    assert.deepEqual(geo.columns.geometry.geometry_types, ['Point Z']);
    assert.deepEqual((await readParquet(bytes))[0].geometry, wkb);
    assert.deepEqual(await readGeoParquetRows(bytes), [
      { geometry: value }, { geometry: null },
    ]);
  }
  assert.throws(
    () => writeGeoParquetRows([{ geometry: wkb.subarray(0, 8) }]),
    /Row 0, geometry:.*WKB/,
  );
});

test('GeoParquet streams capture budgets before iteration', async () => {
  const input = writeGeoParquet(layer(feature(point(1, 2))));
  for (const stream of [streamGeoParquet, streamGeoParquetRows]) {
    const options = {};
    const initial = stream(input, options);
    options.readLimits = { parquetFooterBytes: 1 };
    assert.equal((await Array.fromAsync(initial)).length, 1);

    const readLimits = { parquetFooterBytes: 1 };
    let accesses = 0;
    const rows = stream(input, {
      get readLimits() {
        accesses++;
        return readLimits;
      },
    });
    assert.equal(accesses, 1);
    readLimits.parquetFooterBytes = input.length;
    await assert.rejects(rows.next(), {
      resource: 'Parquet footer', limit: 1,
    });
  }
});
