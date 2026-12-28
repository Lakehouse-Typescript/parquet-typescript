import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readParquet, writeParquet } from 'parquet-typescript';

const key = 'field "name" \n \\';
const fields = [
  { name: 'id', type: 'long', required: true },
  { name: key, type: 'string' },
  { name: 'units', type: 'int' },
  { name: 'ok', type: 'boolean' },
  { name: 'price', type: 'double' },
];
const rows = Array.from({ length: 513 }, (_, i) => ({
  id: i % 2 ? BigInt(i) : i, [key]: i % 3 ? '東京' : null,
  units: i - 256, ok: i % 2 === 0, price: i / 2,
}));

test('mixed scalar writes honor field order, defaults and single reads', async () => {
  const input = rows.slice();
  const calls = [];
  input[256] = {
    get units() { calls.push('units'); return -0; },
    get id() { calls.push('id'); delete this[key]; return 1n << 54n; },
    get [key]() { return assert.fail('read removed key'); },
    price: 2.5,
  };
  const result = await readParquet(writeParquet(fields, input));
  assert.deepEqual(calls, ['id', 'units']);
  const expected = rows.map(row => ({ ...row, id: BigInt(row.id) }));
  expected[256] = {
    id: 1n << 54n, [key]: null, units: 0, ok: null, price: 2.5,
  };
  assert.deepEqual(result, expected);
});

test('mixed scalar writes validate before reading later fields and rows', () => {
  const input = rows.slice();
  input[511] = {
    id: 1n << 63n, get units() { return assert.fail('later field'); },
  };
  input[512] = { get id() { return assert.fail('later row'); } };
  assert.throws(() => writeParquet(fields, input), /64-bit integer/);
  input[511] = { id: 1n, [key]: '\ud800' };
  assert.throws(() => writeParquet(fields, input), /unpaired surrogate/);
  input[511] = { id: 1n, extra: true };
  assert.throws(() => writeParquet(fields, input), /Unknown field extra/);
  input[511] = { id: 1n };
  const required = fields.map(field => ({ ...field, required: true }));
  assert.throws(() => writeParquet(required, input), /Missing required field/);
});
