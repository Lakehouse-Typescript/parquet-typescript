import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  readParquet, readParquetLayout, streamParquet, writeParquet,
  writeParquetStream,
} from 'parquet-typescript';

function source(bytes, onRead) {
  return {
    size: bytes.length,
    async read(offset, length) {
      onRead?.(offset, length);
      return bytes.subarray(offset, offset + length);
    },
  };
}

async function check(bytes, options, expected) {
  assert.deepEqual(await readParquet(bytes, options), expected);
  const stream = streamParquet(source(bytes), options);
  assert.deepEqual(await Array.fromAsync(stream), expected);
}

const fields = [
  { name: 'id', type: 'int', required: true },
  { name: 'status', type: 'string' },
];

test('streamed Bloom filters preserve matches across concurrent groups', async () => {
  const rows = Array.from({ length: 500 }, (_, id) => ({
    id, status: [null, 'A', 'B', 'C'][id % 4],
  }));
  const chunks = writeParquetStream(fields, rows, {
    batchRows: 25, pageRowLimit: 7, bloomFilterColumns: ['id', 'status'],
  });
  const bytes = Buffer.concat(await Array.fromAsync(chunks));
  const values = Array.from({ length: 2000 }, (_, i) => 6097 - i * 3);
  const filter = {
    op: 'and',
    predicates: [
      { column: 'id', op: 'in', values: [...values, 103, 103] },
      { op: 'or', predicates: [
        { column: 'status', op: 'is-null' },
        { column: 'status', op: 'in', values: ['B', 'C', 'C'] },
      ] },
    ],
  };
  const options = { filter, rowGroupConcurrency: 3, limit: 14n };
  const expected = rows.filter(row =>
    values.includes(row.id) && row.status !== 'A',
  ).slice(0, 14);
  assert.equal(expected.length, 14);
  await check(bytes, options, expected);
  await check(bytes, { ...options, columns: ['id'] },
    expected.map(({ id }) => ({ id })));
  await check(bytes, { ...options, columns: [] }, expected.map(() => ({})));
  await check(bytes, { filter: { op: 'in', column: 'id', values: [] } }, []);
});

test('Bloom probes preserve decimal, zero, date and binary matches', async () => {
  const schema = [
    { name: 'id', type: 'long' }, { name: 'data', type: 'binary' },
    { name: 'price', type: 'decimal(12,2)' }, { name: 'day', type: 'date' },
    { name: 'x', type: 'double' }, { name: 'a.b', type: 'string' },
  ];
  const bytes = writeParquet(schema, [0, 1, 2, 3].map(i => ({
    id: 9007199254740992n + BigInt(i), data: Uint8Array.of(i),
    price: '10.00', day: 1, x: [NaN, -0, 0, null][i], 'a.b': '🚀',
  })), { bloomFilterColumns: schema.map(field => field.name) });
  const binary = Uint8Array.of(1);
  const predicates = [
    { op: 'in', column: 'data', values: [binary, Uint8Array.of(2)] },
    { op: 'in', column: 'price', values: ['10', '10.0'] },
    { op: 'in', column: 'day', values: ['1970-01-02'] },
    { op: 'in', column: 'x', values: [0] },
    { op: 'in', column: 'a.b', values: ['\ue000', '🚀'] },
  ];
  const options = { filter: { op: 'and', predicates }, columns: ['id'] };
  const expected = [{ id: 9007199254740993n }, { id: 9007199254740994n }];
  await check(bytes, options, expected);
  await check(bytes, { ...options, filter: predicates[3] }, expected);
  const pending = readParquet(bytes, options);
  binary[0] = 3;
  predicates[0].values.length = 0;
  assert.deepEqual(await pending, expected);
});

test('Bloom filters skip absent keys inside bounds and fall back on read errors', async () => {
  const rows = Array.from({ length: 4096 }, (_, i) => ({
    id: i * 2, status: String(i).padStart(100, 'x'),
  }));
  const options = {
    bloomFilterColumns: ['id'], compression: 'uncompressed',
    columnEncodings: { id: 'plain', status: 'plain' },
  };
  const bytes = writeParquet(fields, rows, options);
  const { metadata } = await readParquetLayout(bytes);
  assert.equal(metadata.row_groups.length, 1);
  const [key, payload] = metadata.row_groups[0].columns;
  const offset = Number(key.meta_data.bloom_filter_offset);
  assert.ok(key.meta_data.bloom_filter_length > 32);
  assert.equal(payload.meta_data.bloom_filter_offset, undefined);
  const plain = await readParquetLayout(writeParquet(fields, rows));
  const first = plain.metadata.row_groups[0].columns[0];
  assert.equal(first.meta_data.bloom_filter_offset, undefined);
  for (const filter of [
    { column: 'id', op: 'eq', value: 101 },
    { column: 'id', op: 'in', values: [4093, 101] },
  ]) {
    const reads = [];
    const file = source(bytes, (start, length) => reads.push([start, length]));
    assert.deepEqual(await readParquet(file, { filter }), []);
    assert.ok(reads.some(([start]) => start === offset));
    assert.ok(reads.every(([start]) => start < 4 || start >= offset));
  }
  const filter = { column: 'id', op: 'in', values: [101, 2000, 8000] };
  const expected = [rows[1000], rows[4000]];
  await check(bytes, { filter }, expected);
  let attempted = false;
  const file = source(bytes, start => {
    if (start === offset) {
      attempted = true;
      throw new Error('Optional index is unavailable');
    }
  });
  assert.deepEqual(await readParquet(file, { filter }), expected);
  assert.ok(attempted);
});

test('rejects invalid Bloom columns before requesting input', async () => {
  const schema = [
    ...fields, { name: 'flag', type: 'boolean' },
    { name: 'tags', type: { type: 'list', element: 'string' } },
  ];
  const invalid = { icebergCode: 'INVALID_ARGUMENT' };
  function* unexpected() {
    yield assert.fail('read input before validating writer options');
  }
  for (const bloomFilterColumns of [
    'id', ['id', 'id'], ['missing'], ['tags'], ['flag'], [1],
  ]) {
    const options = { bloomFilterColumns };
    assert.throws(() => writeParquet(schema, [], options), invalid);
    const stream = writeParquetStream(schema, unexpected(), options);
    await assert.rejects(stream.next(), invalid);
  }
});

test('sizes Bloom filters per batch and omits all-null chunks', async () => {
  const rows = Array.from({ length: 768 }, (_, id) => ({
    id, status: id < 512 ? 'paid' : 'order-' + id,
  }));
  for (const row of rows.slice(0, 256)) {
    row.status = null;
  }
  const chunks = writeParquetStream(fields, rows, {
    batchRows: 256, bloomFilterColumns: ['status'],
  });
  const bytes = Buffer.concat(await Array.fromAsync(chunks));
  const { metadata } = await readParquetLayout(bytes);
  const lengths = metadata.row_groups.map(group =>
    group.columns[1].meta_data.bloom_filter_length,
  );
  assert.equal(lengths.length, 3);
  assert.equal(lengths[0], undefined);
  assert.ok(lengths[1] > 32 && lengths[1] < lengths[2]);
  await check(bytes, {
    filter: { op: 'eq', column: 'status', value: 'order-717' },
  }, [rows[717]]);
  await check(bytes, {
    filter: { op: 'is-null', column: 'status' },
  }, rows.slice(0, 256));
});
