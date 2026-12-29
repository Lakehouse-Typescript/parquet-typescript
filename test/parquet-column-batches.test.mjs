import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import {
  readParquet, readParquetLayout, streamParquetBatches,
  writeParquet, writeParquetStream,
} from 'parquet-typescript';

const clocks = [{ name: 'clock', type: 'time_ns' }];

test('preserves time64[ns] from PyArrow through both writers', async () => {
  const bytes = await readFile(
    new URL('./fixtures/pyarrow-time-nanos.parquet', import.meta.url),
  );
  const rows = [123n, 123456789n, null, 86399999999999n].map(
    clock => ({ clock }),
  );
  assert.deepEqual(await readParquet(bytes), rows);
  const streamed = await Array.fromAsync(writeParquetStream(clocks, rows, {
    batchRows: 2,
  }));
  const direct = writeParquet(clocks, rows, { bloomFilterColumns: ['clock'] });
  for (const file of [bytes, Buffer.concat(streamed), direct]) {
    const { tree } = await readParquetLayout(file);
    const field = tree.children[0].element;
    assert.equal(field.type, 'INT64');
    assert.equal(field.logical_type.type, 'TIME');
    assert.equal(field.logical_type.unit, 'NANOS');
    assert.equal(field.converted_type, undefined);
    assert.deepEqual(await readParquet(file), rows);
    const selected = await Array.fromAsync(streamParquetBatches(file, {
      filter: { op: 'eq', column: 'clock', value: '00:00:00.123456789' },
    }));
    assert.deepEqual(selected, [
      { rowCount: 1, columns: { clock: [123456789n] } },
    ]);
  }
});

test('validates clock boundaries and keeps microsecond units', async () => {
  const file = writeParquet([...clocks, { name: 'us', type: 'time' }], [
    { clock: '00:00:00', us: '00:00:00.000123' },
    { clock: '23:59:59.999999999', us: '23:59:59.999999' },
  ]);
  assert.deepEqual(await readParquet(file), [
    { clock: 0n, us: 123n },
    { clock: 86399999999999n, us: 86399999999n },
  ]);
  for (const clock of [-1n, 86400000000000n, '24:00', '00:00:00.1234567899']) {
    assert.throws(() => writeParquet(clocks, [{ clock }]));
  }
  assert.throws(() => writeParquet([{ name: 'clock', type: 'time' }], [
    { clock: '00:00:00.000000001' },
  ]));
});

const schema = [
  { name: 'id', type: 'int', required: true },
  { name: 'name', type: 'string' },
  { name: 'tags', type: { type: 'list', element: 'string' } },
];
const rows = Array.from({ length: 103 }, (_, id) => ({
  id, name: id % 3 ? String(id) : null, tags: id % 2 ? ['a', null] : [],
}));
const bytes = writeParquet(schema, rows, { pageRowLimit: 7 });

test('bounded vectors preserve projection, nulls, filtering and order', async () => {
  const filter = {
    op: 'and', predicates: [
      { op: 'not-null', column: 'name' },
      { op: 'gte', column: 'id', value: 22 },
    ],
  };
  for (const options of [
    {}, { columns: ['id'] }, { columns: [] },
    { columns: ['tags', 'name'], limit: 41n, filter },
    { columns: [], limit: 3, filter },
    { columns: ['id'], filter: { op: 'eq', column: 'name', value: '101' } },
    { columns: ['name', 'id'], limit: 2n, filter },
    { columns: ['tags'], filter: { op: 'eq', column: 'id', value: -1 } },
  ]) {
    const input = {
      size: bytes.length,
      readRange: (start, length) => bytes.subarray(start, start + length),
    };
    const batches = await Array.fromAsync(streamParquetBatches(input, {
      ...options, batchRows: 5, rowGroupConcurrency: 2,
    }));
    const actual = [];
    for (const { rowCount, columns } of batches) {
      assert.ok(rowCount > 0 && rowCount <= 5);
      for (const vector of Object.values(columns)) {
        assert.equal(vector.length, rowCount);
      }
      for (let i = 0; i < rowCount; i++) {
        actual.push(Object.fromEntries(
          Object.entries(columns).map(([name, column]) => [name, column[i]]),
        ));
      }
    }
    assert.deepEqual(actual, await readParquet(bytes, options));
  }
});

test('batch filters keep offsets, projections and residual tests', async () => {
  const input = Array.from({ length: 301 }, (_, i) => ({
    id: i, key: i % 11, amount: 5 - i,
  }));
  const file = writeParquet(['id', 'key', 'amount'].map(name => ({
    name, type: 'int', required: true,
  })), input, { pageRowLimit: 37 });
  const key = { op: 'in', column: 'key', values: [0, 4, 8] };
  const bound = { op: 'lt', column: 'key', value: 8 };
  const min = { op: 'gte', column: 'id', value: 11 };
  for (const filter of [
    key, bound, { op: 'and', predicates: [key, bound] },
    { op: 'and', predicates: [key, min] },
    { op: 'or', predicates: [key, min] },
  ]) {
    for (const columns of [[], ['amount', 'id'], ['key', 'id']]) {
      const options = { columns, filter, limit: 41n };
      const batches = await Array.fromAsync(streamParquetBatches(file, {
        ...options, batchRows: 13,
      }));
      const actual = batches.flatMap(batch => {
        assert.ok(batch.rowCount > 0 && batch.rowCount <= 13);
        assert.deepEqual(Object.keys(batch.columns), columns);
        return Array.from({ length: batch.rowCount }, (_, i) =>
          Object.fromEntries(columns.map(name =>
            [name, batch.columns[name][i]])));
      });
      assert.deepEqual(actual, await readParquet(file, options));
    }
  }
});

test('column batches own their values and stop on cancellation', async () => {
  const controller = new AbortController();
  const ids = rows.slice(0, 5).map(({ id }) => ({ id }));
  const integers = writeParquet(schema.slice(0, 1), ids);
  const batches = streamParquetBatches(integers, {
    columns: ['id'], batchRows: 2, signal: controller.signal,
  });
  const first = (await batches.next()).value;
  assert.ok(first.columns.id instanceof Int32Array);
  first.columns.id[0] = -1;
  assert.deepEqual([...(await batches.next()).value.columns.id], [2, 3]);
  controller.abort();
  await assert.rejects(batches.next(), { name: 'AbortError' });
  assert.equal((await readParquet(integers))[0].id, 0);
  for (const batchRows of [0, -1, 1.5, NaN, Infinity]) {
    assert.throws(() => streamParquetBatches(bytes, { batchRows }));
  }
  const file = { size: 50, readRange: () => assert.fail('unexpected read') };
  assert.deepEqual(await Array.fromAsync(streamParquetBatches(file, {
    limit: 0,
  })), []);
});
