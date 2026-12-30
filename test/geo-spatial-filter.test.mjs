import test from 'node:test';
import assert from 'node:assert/strict';
import {
  inspectGeoParquet,
  readGeoParquetRows,
  readParquet,
  streamParquetBatches,
  writeGeoParquetRows,
  writeGeoParquetStream,
  readParquetLayout,
  encodeWKB,
  writeParquet,
  validateGeoParquet,
} from 'parquet-typescript';

const rows = Array.from({ length: 1000 }, (_, id) => ({
  id,
  label: 'city'.repeat(10) + id,
  geometry: { type: 'Point', coordinates: [id, 0] },
}));
const schema = [
  { name: 'id', type: 'int' },
  { name: 'label', type: 'string' },
];

function tracked(file) {
  const reads = [];
  const source = {
    size: file.length,
    readRange(offset, length) {
      reads.push([offset, offset + length]);
      return file.subarray(offset, offset + length);
    },
  };
  return {
    reads,
    source,
    touched(chunk) {
      const start = Number(
        chunk.dictionary_page_offset ?? chunk.data_page_offset,
      );
      const end = start + Number(chunk.total_compressed_size);
      return reads.some(([from, to]) => from < end && to > start);
    },
  };
}

for (const [label, opts] of [
  ['WKB covering', { covering: true }],
  ['2.0 logical type', { version: '2.0.0' }],
  ['native point', { encoding: 'point' }],
]) {
  test(
    label + ' prunes unselected row groups and respects projected filters',
    async () => {
      const chunks = writeGeoParquetStream(rows, {
        ...opts,
        schema,
        batchRows: 100,
        pageRowLimit: 25,
        compression: 'uncompressed',
      });
      const file = Buffer.concat(await Array.fromAsync(chunks));
      const { metadata } = await readParquetLayout(file);
      assert.equal(metadata.row_groups.length, 10);
      const { source, touched } = tracked(file);
      const result = await readGeoParquetRows(source, {
        bbox: [398, -1, 401, 1],
        columns: ['id'],
        rowGroupConcurrency: 3,
      });
      assert.deepEqual(result, [
        { id: 398 },
        { id: 399 },
        { id: 400 },
        { id: 401 },
      ]);
      for (const [i, group] of metadata.row_groups.entries()) {
        assert.equal(
          group.columns.some((c) => touched(c.meta_data)),
          i === 3 || i === 4,
        );
      }
      const info = await inspectGeoParquet(file);
      const outside = tracked(file);
      assert.deepEqual(
        await readGeoParquetRows(outside.source, {
          bbox: [5000, 1, 6000, 3],
        }),
        [],
      );
      assert.deepEqual(
        outside.reads,
        trackedFooter(file.length, info.footerBytes),
      );
    },
  );
}
function trackedFooter(size, footer) {
  return [
    [0, 4],
    [size - 8, size],
    [size - footer - 8, size - 8],
  ];
}

test('a covering prunes data pages inside one row group', async () => {
  const file = writeGeoParquetRows(rows, {
    covering: 'bounds',
    pageRowLimit: 25,
    compression: 'uncompressed',
  });
  const { metadata } = await readParquetLayout(file);
  assert.equal(metadata.row_groups.length, 1);
  const { source, reads } = tracked(file);
  const matches = await readGeoParquetRows(source, {
    bbox: [300, 0, 300, 0],
    columns: ['label'],
  });
  assert.deepEqual(matches, [{ label: rows[300].label }]);
  const total = reads.reduce((n, [a, b]) => n + b - a, 0);
  assert.ok(total < file.length / 2, `read ${total} of ${file.length}`);
});

test('the public bbox predicate composes with SQL comparisons, column batches and limits', async () => {
  const file = writeGeoParquetRows(rows, {
    version: '2.0.0',
    covering: true,
  });
  const equal = { column: 'id', op: 'eq', value: 1 };
  const box = {
    column: 'geometry',
    op: 'bbox',
    bbox: [5, 0, 10, 0],
    covering: 'bbox',
  };
  const filter = { op: 'or', predicates: [box, equal] };
  const options = { columns: ['id'], limit: 3, filter };
  assert.deepEqual(await readParquet(file, options), [
    { id: 1 },
    { id: 5 },
    { id: 6 },
  ]);
  const batches = await Array.fromAsync(
    streamParquetBatches(file, { ...options, batchRows: 2 }),
  );
  assert.deepEqual(
    batches.flatMap((b) => Array.from(b.columns.id)),
    [1, 5, 6],
  );
  for (const batch of batches) {
    assert.deepEqual(Object.keys(batch.columns), ['id']);
  }
  const match = await readParquet(file, { columns: [], filter: box });
  assert.deepEqual(
    match,
    Array.from({ length: 6 }, () => ({})),
  );
  const empty = { op: 'and', predicates: [box, equal] };
  assert.deepEqual(await readParquet(file, { filter: empty }), []);
});

test('an antimeridian query matches either side and excludes nulls and empties', async () => {
  const data = [-179, 179, 0, -175, 175].map((x) => ({
    geometry: { type: 'Point', coordinates: [x, 1] },
  }));
  const file = writeGeoParquetRows(
    [
      ...data,
      { geometry: null },
      { geometry: { type: 'Point', coordinates: [] } },
    ],
    {
      version: '2.0.0',
      edges: 'spherical',
    },
  );
  assert.deepEqual(
    await readGeoParquetRows(file, { bbox: [175, -5, -175, 5] }),
    [data[0], data[1], data[3], data[4]],
  );
  const path = {
    geometry: {
      type: 'LineString',
      coordinates: [
        [179, 0],
        [-179, 0],
      ],
    },
  };
  const arc = writeGeoParquetRows([path], {
    version: '2.0.0',
    edges: 'spherical',
  });
  await validateGeoParquet(arc);
  assert.deepEqual(
    await readGeoParquetRows(arc, { bbox: [-1, -2, 1, 2] }),
    [],
  );
  assert.deepEqual(
    await readGeoParquetRows(arc, { bbox: [178, -2, -178, 2] }),
    [path],
  );
});

test('spherical bounds include the great-circle arc between vertices', async () => {
  const geometry = {
    type: 'LineString',
    coordinates: [
      [-45, 60],
      [45, 60],
    ],
  };
  const query = { bbox: [-5, 66, 5, 70] };
  const bytes = writeGeoParquetRows([{ geometry }], {
    version: '2.0.0',
    edges: 'spherical',
  });
  assert.deepEqual(await readGeoParquetRows(bytes, query), [{ geometry }]);
  assert.deepEqual(
    await readGeoParquetRows(writeGeoParquetRows([{ geometry }]), query),
    [],
  );
});

test('invalid filters, read limits, cancellation and truncated data are reported', async () => {
  const file = writeGeoParquetRows(rows);
  for (const bbox of [
    [1, 2],
    [1, 2, 3, NaN],
    [0, 3, 0, 2],
    [301, 1, 5, 3],
    [],
  ]) {
    await assert.rejects(readGeoParquetRows(file, { bbox }), /bbox/);
  }
  await assert.rejects(
    readGeoParquetRows(file, { columns: ['not-a-column'] }),
    /names/,
  );
  await assert.rejects(
    readGeoParquetRows(file, { readLimits: { parquetFooterBytes: 5 } }),
    /footer/i,
  );
  await assert.rejects(
    readGeoParquetRows(file, { signal: AbortSignal.abort() }),
    { name: 'AbortError' },
  );
  await assert.rejects(
    readGeoParquetRows(file.subarray(0, -4)),
    /footer|magic/i,
  );
  const broken = { size: file.length, readRange: () => new Uint8Array(0) };
  await assert.rejects(readGeoParquetRows(broken), /Expected .*bytes/);
  await assert.rejects(
    readParquet(file, {
      filter: { op: 'bbox', column: 'id', bbox: [0, 0, 4, 4] },
    }),
    /WKB/,
  );
});

test('full validation catches understated covering values and wrong nullability', async () => {
  const keys = ['xmin', 'ymin', 'xmax', 'ymax'];
  const bbox = Object.fromEntries(keys.map((k) => [k, ['bbox', k]]));
  const geo = JSON.stringify({
    version: '1.1.0',
    primary_column: 'g',
    columns: {
      g: { encoding: 'WKB', geometry_types: [], covering: { bbox } },
    },
  });
  const values = { xmin: 0, ymin: 0, xmax: 1, ymax: 1 };
  const schema = [
    { name: 'g', type: 'binary' },
    {
      name: 'bbox',
      type: {
        type: 'struct',
        fields: keys.map((name) => ({ name, type: 'double' })),
      },
    },
  ];
  const bytes = encodeWKB({ type: 'Point', coordinates: [5, 5] });
  for (const row of [
    { g: bytes, bbox: values },
    { g: bytes, bbox: null },
    { g: null, bbox: values },
  ]) {
    const file = writeParquet(schema, [row], { metadata: { geo } });
    await assert.rejects(validateGeoParquet(file), /covering/);
  }
});

test('projected bbox scans retain exact IDs, WKB byte orders and empty points', async () => {
  const fields = [
    { name: 'id', type: 'long' },
    { name: 'position', type: 'binary' },
  ];
  const ids = [-9223372036854775808n, 9007199254740993n, 9223372036854775807n];
  const source = ids.map((id, i) => {
    const point = { type: 'Point', coordinates: i === 1 ? [] : [-4, 7] };
    const wkb = encodeWKB(point, { littleEndian: i !== 0 });
    const packet = new Uint8Array(wkb.length + 13).fill(255);
    packet.set(wkb, 5);
    return { id, position: packet.subarray(5, 5 + wkb.length) };
  });
  const file = writeParquet(fields, source, { pageRowLimit: 1 });
  for (const edges of ['planar', 'spherical']) {
    assert.deepEqual(await readParquet(file, {
      columns: ['id'],
      filter: { op: 'bbox', column: 'position', bbox: [-4, 7, -4, 7], edges },
    }), [{ id: ids[0] }, { id: ids[2] }]);
  }
});

test('bbox filtering reports non-finite coordinates even with no output columns', async () => {
  const fields = [{ name: 'position', type: 'binary' }];
  const cases = [
    [{ type: 'Point', coordinates: [1, 2] }, 13],
    [{ type: 'Point', coordinates: [1, 2, 3] }, 21],
    [{ type: 'MultiPoint', coordinates: [[1, 2], [3, 4]] }, 22],
    [{ type: 'LineString', coordinates: [[1, 2], [3, 4]] }, 9],
  ];
  for (const [geometry, offset] of cases) {
    for (const value of [NaN, Infinity, -Infinity]) {
      const position = encodeWKB(geometry);
      new DataView(position.buffer).setFloat64(offset, value, true);
      const file = writeParquet(fields, [{ position }]);
      for (const edges of ['planar', 'spherical']) {
        await assert.rejects(readParquet(file, {
          columns: [],
          filter: {
            op: 'bbox', column: 'position', bbox: [-5, -5, 5, 5], edges,
          },
        }), /Invalid WKB/);
      }
    }
  }
});
