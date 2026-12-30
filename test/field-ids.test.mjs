import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  readParquet, readParquetLayout, writeParquet, writeParquetStream,
} from 'parquet-typescript';

async function* files(fields, rows) {
  yield writeParquet(fields, rows);
  const chunks = writeParquetStream(fields, rows, { batchRows: 1 });
  yield Buffer.concat(await Array.fromAsync(chunks));
}

async function ids(file) {
  const { metadata } = await readParquetLayout(file);
  return metadata.schema
    .filter(field => field.field_id !== undefined)
    .map(field => [field.name, field.field_id]);
}

test('field IDs follow renamed and reordered columns in both writers', async () => {
  const event = { id: 81, name: 'event', type: 'long', required: true };
  const tenant = { id: 23, name: 'tenant', type: 'string' };
  const row = { event: 9007199254740993n, tenant: 'north' };
  for await (const bytes of files([event, tenant], [row])) {
    assert.deepEqual(await ids(bytes), [['event', 81], ['tenant', 23]]);
    assert.deepEqual(await readParquet(bytes), [row]);
  }
  const fields = [tenant, { ...event, name: 'reading' }];
  for await (const bytes of files(fields, [])) {
    assert.deepEqual(await ids(bytes), [['tenant', 23], ['reading', 81]]);
  }
});

test('implicit IDs skip explicit IDs throughout lists, structs and maps', async () => {
  const fields = [
    { name: 'extra', type: 'int' },
    { id: 81, name: 'values', type: {
      type: 'map', keyId: 23, key: 'string', valueId: 3,
      value: { type: 'list', elementId: 1, element: {
        type: 'struct', fields: [{ id: 100, name: 'inner', type: 'long' }],
      } },
    } },
    { name: 'after', type: 'int' },
  ];
  const values = new Map([['x', [{ inner: -9223372036854775808n }, null]]]);
  const rows = [
    { extra: 1, values, after: 2 },
    { extra: 3, values: new Map(), after: 4 },
    { extra: 5, values: null, after: null },
  ];
  for await (const bytes of files(fields, rows)) {
    assert.deepEqual(await ids(bytes), [
      ['extra', 2], ['values', 81], ['key', 23], ['value', 3],
      ['element', 1], ['inner', 100], ['after', 4],
    ]);
    assert.deepEqual(await readParquet(bytes), rows);
    assert.deepEqual(await readParquet(bytes, { columns: ['values'] }),
      rows.map(({ values }) => ({ values })));
  }
});

test('file fields reserve the contiguous IDs of all their children', async () => {
  const file = { name: 'file', type: 'file' };
  const marker = { name: 'status', type: 'int' };
  const implicit = writeParquet([file, { ...marker, id: 5 }], []);
  assert.deepEqual(await ids(implicit), [
    ['file', 6], ['uri', 7], ['offset', 8], ['size', 9],
    ['content_type', 10], ['checksum', 11], ['inline', 12], ['status', 5],
  ]);
  const explicit = writeParquet([{ ...file, id: 1 }, marker], []);
  assert.deepEqual((await ids(explicit)).at(-1), ['status', 8]);
});

test('collisions and out-of-range field IDs fail before data is consumed', async () => {
  const id = { name: 'id', id: 8, type: 'long' };
  for (const fields of [
    ...[0, -1, 1.5, 2147483647, null, '8'].map(n => [{ ...id, id: n }]),
    [id, { ...id, name: 'duplicate' }],
    [id, { name: 'items', type: { type: 'list', elementId: 8,
      element: 'int' } }],
    [id, { name: 'file', type: 'file', id: 2 }],
  ]) {
    assert.throws(() => writeParquet(fields, []), /field ID/);
    function* rows() { yield assert.fail('read before validation'); }
    await assert.rejects(writeParquetStream(fields, rows()).next(), /field ID/);
  }
});
