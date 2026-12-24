import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readParquet, streamParquet, writeParquet } from '../dist/index.js';

test('rejects unsupported read filters instead of returning unfiltered rows', async () => {
  const bytes = writeParquet([{ name: 'id', type: 'int' }], [{ id: 1 }]);
  assert.throws(() => readParquet(bytes, { filter: { id: 2 } }), /Unsupported Parquet read option: filter/);
  const file = { size: bytes.length, async read(offset, length) { return bytes.subarray(offset, offset + length); } };
  assert.throws(() => streamParquet(file, { filter: { id: 2 } }), /Unsupported Parquet read option: filter/);
  assert.deepEqual(await readParquet(bytes), [{ id: 1 }]);
});
