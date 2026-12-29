import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  readParquet, readParquetLayout, streamParquet, streamParquetBatches,
  writeParquet,
} from 'parquet-typescript';

const binary = n => Uint8Array.of(n, 1, 2);
const schema = [
  { name: 'id', type: 'int', required: true },
  { name: 'key', type: 'binary', required: true },
  { name: 'fixed', type: 'fixed[3]' },
  { name: 'items', type: { type: 'list', element: {
    type: 'struct', fields: [
      { name: 'payload', type: 'binary' },
      { name: 'other', type: 'string' },
    ],
  } } },
  { name: 'pairs', type: { type: 'map', key: 'binary', value: 'binary' } },
];
const rows = Array.from({ length: 130 }, (_, id) => ({
  id, key: binary(1), fixed: id % 4 === 3 ? null : binary(2),
  items: [
    { payload: binary(3), other: 'a' }, null,
    { payload: binary(3), other: 'b' },
  ],
  pairs: new Map([[binary(4), binary(5)]]),
}));
const file = writeParquet(schema, rows);
const filter = { column: 'key', op: 'eq', value: binary(1) };

test('each occurrence of dictionary bytes belongs to its result', async () => {
  const { metadata } = await readParquetLayout(file);
  const key = metadata.row_groups[0].columns[1].meta_data;
  assert.ok(key.encodings.includes('RLE_DICTIONARY'));
  const result = await readParquet(file, {
    columns: ['fixed', ['items', 'payload'], 'pairs', 'key'],
  });
  const [a, b] = result;
  const [[mapKey, mapValue]] = a.pairs;
  for (const value of [a.key, a.fixed, a.items[0].payload, mapKey, mapValue]) {
    value.fill(99);
  }
  assert.deepEqual(a.items[2], { payload: binary(3) });
  assert.deepEqual(b, {
    key: binary(1), fixed: binary(2),
    items: [{ payload: binary(3) }, null, { payload: binary(3) }],
    pairs: new Map([[binary(4), binary(5)]]),
  });
  assert.equal(result[3].fixed, null);
  assert.deepEqual(await readParquet(file), rows);
});

test('editing a returned key preserves later filter matches', async () => {
  const columns = ['id', 'key'];
  const stream = streamParquet(file, { filter, columns });
  const first = (await stream.next()).value;
  first.key.fill(9);
  assert.deepEqual(await Array.fromAsync(stream), rows.slice(1)
    .map(({ id, key }) => ({ id, key })));

  const batches = streamParquetBatches(file, { filter, columns, batchRows: 2 });
  const batch = (await batches.next()).value;
  batch.columns.key[0].fill(9);
  assert.deepEqual(batch.columns.key[1], binary(1));
  const rest = await Array.fromAsync(batches);
  assert.deepEqual(rest.flatMap(b => b.columns.key),
    rows.slice(2).map(row => row.key));
});

for (const type of ['binary', 'fixed[3]']) {
  test('plain ' + type + ' can be transferred during a read', async () => {
    const input = Array.from({ length: 256 }, (_, i) => ({ x: binary(i) }));
    const bytes = writeParquet([{ name: 'x', type, required: true }], input, {
      compression: 'uncompressed', columnEncodings: { x: 'plain' },
    });
    const source = Uint8Array.from(bytes);
    const stream = streamParquet(bytes);
    const first = (await stream.next()).value.x;
    assert.equal(first.buffer.byteLength, first.length);
    const moved = structuredClone(first, { transfer: [first.buffer] });
    assert.deepEqual(moved, input[0].x);
    assert.deepEqual((await stream.next()).value, input[1]);
    await stream.return();

    const batches = streamParquetBatches(bytes, { batchRows: 1 });
    const item = (await batches.next()).value.columns.x[0];
    structuredClone(item, { transfer: [item.buffer] });
    assert.deepEqual((await batches.next()).value.columns.x, [input[1].x]);
    await batches.return();
    assert.deepEqual(bytes, source);
  });
}

test('abort stops buffered rows with and without a filter', async () => {
  for (const options of [{}, { limit: 3 }, { filter }]) {
    const controller = new AbortController();
    const stream = streamParquet(file, {
      ...options, signal: controller.signal,
    });
    assert.deepEqual((await stream.next()).value, rows[0]);
    const reason = new Error('stop buffered rows');
    controller.abort(reason);
    await assert.rejects(stream.next(), error => error === reason);
  }
});
