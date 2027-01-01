import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  readParquet, readParquetLayout, streamParquet, writeParquet,
} from 'parquet-typescript';

function countedFile(bytes) {
  return {
    size: bytes.length,
    fetched: 0,
    async read(offset, length) {
      this.fetched += length;
      return bytes.subarray(offset, offset + length);
    },
  };
}

test('reads only matching payload pages when every key page spans the target', async () => {
  const rows = Array.from({ length: 4096 }, (_, id) => ({
    key: id === 1703 || id === 3526 ? 1 : id % 2 * 4,
    payload: new Uint8Array(1024).fill(id % 251),
  }));
  const bytes = writeParquet([
    { name: 'key', type: 'int', required: true },
    { name: 'payload', type: 'binary', required: true },
  ], rows, {
    compression: 'uncompressed', pageRowLimit: 128,
    columnEncodings: { key: 'plain', payload: 'plain' },
  });
  const { metadata } = await readParquetLayout(bytes);
  assert.equal(metadata.row_groups.length, 1);
  const file = countedFile(bytes);
  const result = await readParquet(file, {
    columns: ['payload'], filter: { op: 'eq', column: 'key', value: 1 },
  });
  assert.deepEqual(result, [1703, 3526].map(id => ({
    payload: rows[id].payload,
  })));
  assert.ok(file.fetched < bytes.length / 4, 'read ' + file.fetched + ' bytes');

  const stream = countedFile(bytes);
  const selected = streamParquet(stream, {
    columns: ['payload', 'key'], limit: 1,
    filter: { op: 'in', column: 'key', values: [1, 2, 1] },
  });
  assert.deepEqual(await Array.fromAsync(selected), [rows[1703]]);
  assert.ok(stream.fetched < bytes.length / 4);

  const miss = countedFile(bytes);
  assert.deepEqual(await readParquet(miss, {
    filter: { op: 'in', column: 'key', values: [2, 3] },
  }), []);
  assert.ok(miss.fetched < bytes.length / 16);
});

test('reads sparse payloads for nested predicates on the same column', async () => {
  const rows = Array.from({ length: 4096 }, (_, id) => ({
    id,
    key: id % 2 * 4,
    payload: new Uint8Array(512).fill(id % 251),
  }));
  rows[1703].key = 1;
  rows[1801].key = 2;
  rows[3526].key = null;
  const bytes = writeParquet([
    { name: 'id', type: 'int', required: true },
    { name: 'key', type: 'int' },
    { name: 'payload', type: 'binary', required: true },
  ], rows, {
    compression: 'uncompressed', pageRowLimit: 128,
    columnEncodings: { key: 'plain', payload: 'plain' },
  });
  const filter = { op: 'or', predicates: [
    { op: 'is-null', column: 'key' },
    { op: 'and', predicates: [
      { op: 'in', column: 'key', values: [1, 2] },
      { op: 'neq', column: 'key', value: 2 },
    ] },
  ] };
  const file = countedFile(bytes);
  const result = await readParquet(file, { columns: ['payload'], filter });
  assert.deepEqual(result, [1703, 3526].map(id => ({
    payload: rows[id].payload,
  })));
  assert.ok(file.fetched < bytes.length / 4, 'read ' + file.fetched + ' bytes');
  const stream = countedFile(bytes);
  const selected = streamParquet(stream, { filter, limit: 1 });
  assert.deepEqual(await Array.fromAsync(selected), [rows[1703]]);
  assert.ok(stream.fetched < bytes.length / 4);

  const mixed = { op: 'or', predicates: [
    filter, { op: 'eq', column: 'id', value: 19 },
  ] };
  assert.deepEqual(await readParquet(bytes, { filter: mixed }),
    [rows[19], rows[1703], rows[3526]]);
});

test('checks compound filters before fetching wide payload pages', async () => {
  const rows = Array.from({ length: 4096 }, (_, id) => ({
    key: id === 1703 || id === 3526 ? 1 : id % 2 * 4,
    region: id % 2,
    payload: new Uint8Array(1024).fill(id % 251),
  }));
  const bytes = writeParquet([
    { name: 'key', type: 'int', required: true },
    { name: 'region', type: 'int', required: true },
    { name: 'payload', type: 'binary', required: true },
  ], rows, {
    compression: 'uncompressed', pageRowLimit: 128,
    columnEncodings: { key: 'plain', region: 'plain', payload: 'plain' },
  });
  const points = { op: 'or', predicates: [
    { column: 'key', op: 'eq', value: 2 },
    { column: 'key', op: 'in', values: [1, 3] },
  ] };
  const interval = { op: 'and', predicates: [
    { column: 'key', op: 'gt', value: 0 },
    { column: 'key', op: 'lt', value: 4 },
  ] };
  for (const filter of [points, interval]) {
    const file = countedFile(bytes);
    const options = { columns: ['payload'], filter };
    assert.deepEqual(await readParquet(file, options),
      [1703, 3526].map(id => ({ payload: rows[id].payload })));
    assert.ok(file.fetched < bytes.length / 4, 'read ' + file.fetched);
  }

  // The first key match fails the other condition. Apply the limit last.
  const region = { column: 'region', op: 'lt', value: 1 };
  const file = countedFile(bytes);
  const result = streamParquet(file, {
    columns: ['payload'], limit: 1,
    filter: { op: 'and', predicates: [region, points] },
  });
  assert.deepEqual(await Array.fromAsync(result),
    [{ payload: rows[3526].payload }]);
  assert.ok(file.fetched < bytes.length / 4, 'read ' + file.fetched);

  // Either branch can qualify a row. Neither key alone is mandatory here.
  const mixed = { op: 'or', predicates: [points, region] };
  assert.deepEqual(await readParquet(bytes, { filter: mixed }),
    rows.filter(row => row.key === 1 || row.region === 0));
});

test('prunes OR branches by a shared key and rechecks each branch before limit', async () => {
  const rows = Array.from({ length: 4096 }, (_, id) => ({
    key: id % 2 * 4, region: id % 2,
    payload: new Uint8Array(1024).fill(id % 251),
  }));
  // Every page spans both keys. The first two hits have the wrong region.
  rows[303].key = 1;
  rows[512].key = 3;
  rows[1703].key = 3;
  rows[3526].key = 1;
  const bytes = writeParquet([
    { name: 'key', type: 'int', required: true },
    { name: 'region', type: 'int', required: true },
    { name: 'payload', type: 'binary', required: true },
  ], rows, {
    compression: 'uncompressed', pageRowLimit: 128,
    columnEncodings: { key: 'plain', region: 'plain', payload: 'plain' },
  });
  const first = { op: 'and', predicates: [
    { column: 'key', op: 'eq', value: 1 },
    { column: 'region', op: 'lt', value: 1 },
  ] };
  const second = { op: 'and', predicates: [
    { column: 'region', op: 'gt', value: 0 },
    { column: 'key', op: 'in', values: [2, 3] },
  ] };
  const filter = { op: 'or', predicates: [first, second] };
  const options = { columns: ['payload'], filter };
  const expected = [1703, 3526].map(id => ({ payload: rows[id].payload }));
  const file = countedFile(bytes);
  assert.deepEqual(await readParquet(file, options), expected);
  assert.ok(file.fetched < bytes.length / 4, 'read ' + file.fetched);
  const stream = countedFile(bytes);
  const result = streamParquet(stream, { ...options, limit: 1 });
  assert.deepEqual(await Array.fromAsync(result), [expected[0]]);
  assert.ok(stream.fetched < bytes.length / 4, 'read ' + stream.fetched);

  // A branch with a different key can also match outside the chosen pages.
  const other = { column: 'region', op: 'eq', value: 1 };
  const mixed = { op: 'or', predicates: [first, other] };
  assert.deepEqual(await readParquet(bytes, {
    columns: ['payload'], filter: mixed, limit: 1,
  }), [{ payload: rows[1].payload }]);
});

test('projects matching rows in order across groups and uneven page boundaries', async () => {
  const schema = [
    { name: 'id', type: 'long', required: true },
    { name: 'key', type: 'string' },
    { name: 'score', type: 'double' },
    { name: '__proto__', type: 'int', required: true },
  ];
  const rows = Array.from({ length: 2048 }, (_, id) => ({
    id: 9007199254740993n + BigInt(id),
    key: id % 17 ? '🚀' + (id % 31) : null,
    score: [NaN, -0, 0, null, 1.25, 2.5][id % 6],
    ['__proto__']: id,
  }));
  const bytes = writeParquet(schema, rows, {
    rowGroupSizeBytes: 8192, pageSizeBytes: 256, pageRowLimit: 83,
  });
  assert.ok((await readParquetLayout(bytes)).metadata.row_groups.length > 1);
  const keys = Array.from({ length: 12 }, (_, i) => '🚀' + (i * 2));
  const ids = rows.filter((_, i) => i % 47 === 0).map(row => row.id);
  for (const [filter, matches] of [
    [{ op: 'in', column: 'key', values: keys }, row => keys.includes(row.key)],
    [{ op: 'in', column: 'id', values: ids }, row => ids.includes(row.id)],
    [{ op: 'gte', column: '__proto__', value: 100 },
      row => row.__proto__ >= 100],
    [{ op: 'is-null', column: 'key' }, row => row.key === null],
    [{ op: 'is-nan', column: 'score' }, row => Number.isNaN(row.score)],
    [{ op: 'in', column: 'score', values: [0, 1, 2, 3, 4, 5, 6, 7, 8] },
      row => row.score === 0],
  ]) {
    const picked = rows.filter(matches);
    const options = {
      filter, columns: ['__proto__', 'id'], limit: 113n,
      rowGroupConcurrency: 3,
    };
    const expected = picked.slice(0, 113).map(row => ({
      ['__proto__']: row.__proto__, id: row.id,
    }));
    const projected = await readParquet(bytes, options);
    assert.deepEqual(projected, expected);
    assert.deepEqual(Object.keys(projected[0]), options.columns);
    const stream = streamParquet(countedFile(bytes), options);
    assert.deepEqual(await Array.fromAsync(stream), expected);
    assert.deepEqual(await readParquet(bytes, { filter }), picked);
    assert.deepEqual(await readParquet(bytes, {
      filter, columns: [], limit: 2,
    }), [{}, {}]);
  }
});

test('keeps pruning sparse groups after a dense group', async () => {
  const rows = Array.from({ length: 6144 }, (_, id) => ({
    key: id < 768 ? id % 2 : id % 2 * 4,
    payload: new Uint8Array(512).fill(id % 251),
  }));
  rows[4567].key = 1;
  const bytes = writeParquet([
    { name: 'key', type: 'int', required: true },
    { name: 'payload', type: 'binary', required: true },
  ], rows, {
    compression: 'uncompressed', pageRowLimit: 64,
    rowGroupSizeBytes: 512 * 1024,
    columnEncodings: { key: 'plain', payload: 'plain' },
  });
  const { metadata } = await readParquetLayout(bytes);
  assert.ok(metadata.row_groups.length >= 4);
  const options = {
    columns: ['payload'], filter: { column: 'key', op: 'eq', value: 1 },
  };
  const expected = rows.filter(row => row.key === 1)
    .map(({ payload }) => ({ payload }));
  const file = countedFile(bytes);
  assert.deepEqual(await readParquet(file, options), expected);
  assert.ok(file.fetched < bytes.length / 2, 'read ' + file.fetched);
});

test('falls back to a full projection for dense keys without rereading the key', async () => {
  const rows = Array.from({ length: 2048 }, (_, id) => ({
    key: id % 2, payload: new Uint8Array(256).fill(id % 251),
  }));
  const bytes = writeParquet([
    { name: 'key', type: 'int', required: true },
    { name: 'payload', type: 'binary', required: true },
  ], rows, {
    compression: 'uncompressed', pageRowLimit: 128,
    columnEncodings: { key: 'plain', payload: 'plain' },
  });
  const file = countedFile(bytes);
  const selected = await readParquet(file, {
    columns: ['payload'], filter: { column: 'key', op: 'eq', value: 1 },
  });
  assert.deepEqual(selected, rows.filter(row => row.key === 1)
    .map(({ payload }) => ({ payload })));
  assert.ok(file.fetched <= bytes.length, 'read ' + file.fetched + ' bytes');
});

test('keeps clustered matches selective beyond 256 runs and filters gaps before limit', async () => {
  const rows = Array.from({ length: 8192 }, (_, id) => ({
    key: id % 4096 < 640 && id % 2 === 0 ? 1 : id % 2 * 4,
    payload: new Uint8Array(256).fill(id % 251),
  }));
  const bytes = writeParquet([
    { name: 'key', type: 'int', required: true },
    { name: 'payload', type: 'binary', required: true },
  ], rows, {
    compression: 'uncompressed', pageRowLimit: 128,
    columnEncodings: { key: 'plain', payload: 'plain' },
  });
  const expected = rows.filter(row => row.key === 1).map(({ payload }) => ({ payload }));
  const options = { columns: ['payload'], filter: { column: 'key', op: 'eq', value: 1 } };
  const file = countedFile(bytes);
  assert.deepEqual(await readParquet(file, options), expected);
  assert.ok(file.fetched < bytes.length / 3, 'read ' + file.fetched);
  const stream = streamParquet(countedFile(bytes), { ...options, limit: 333 });
  assert.deepEqual(await Array.fromAsync(stream), expected.slice(0, 333));
});
