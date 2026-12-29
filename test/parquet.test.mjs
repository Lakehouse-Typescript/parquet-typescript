import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { readParquet, streamParquet, writeParquet } from 'parquet-typescript';

const schema = [
  { name: 'id', type: 'long', required: true },
  {
    name: 'nested',
    type: {
      type: 'struct',
      fields: [
        { name: 'price', type: 'decimal(12,2)' },
        { name: 'flags', type: { type: 'list', element: 'boolean' } },
      ],
    },
  },
  { name: 'attrs', type: { type: 'map', key: 'string', value: 'int' } },
];
const rows = [
  {
    id: 9007199254740993n,
    nested: { price: '123.45', flags: [false, null, true] },
    attrs: new Map([['a', 1], ['b', null]]),
  },
  { id: -1n, nested: null, attrs: null },
  { id: 0n, nested: { price: null, flags: [] }, attrs: new Map() },
];

for (const compression of [
  'uncompressed', 'snappy', 'gzip', 'zstd', 'brotli', 'lzo', 'lz4', 'lz4_raw',
]) {
  test('round trips nested rows with ' + compression, async () => {
    const bytes = writeParquet(schema, rows, { compression });
    assert.deepEqual(await readParquet(bytes), rows);
  });
}

test('reads independently written dictionary data without field IDs', async () => {
  const bytes = await readFile(
    new URL('./fixtures/duckdb-padded-runs.parquet', import.meta.url),
  );
const expected = Array.from({ length: 25 }, (_, i) => {
  let value = 'C';
  if (i % 3 === 0) {value = 'B';}
  if (i % 5 === 0) {value = 'A';}
  let label;
  if (i % 7 === 0) {
    label = null;
  } else if (i % 2 === 0) {
    label = 'even';
  } else {
    label = 'odd';
  }
  return { value, label };
});
  assert.deepEqual(await readParquet(bytes), expected);
  const file = {
    size: bytes.length,
    async read(offset, length) {
      return bytes.subarray(offset, offset + length);
    },
  };
  const projected = await Array.fromAsync(streamParquet(file, {
    columns: ['label'], limit: 10,
  }));
  assert.deepEqual(
    projected,
    expected.slice(0, 10).map(({ label }) => ({ label })),
  );
});

test('range projection avoids fetching a large unselected column', async () => {
  const bytes = writeParquet([
    { name: 'id', type: 'int' },
    { name: 'payload', type: 'binary' },
  ], [
    { id: 7, payload: new Uint8Array(1024 * 1024) },
  ], { compression: 'uncompressed' });
  let fetched = 0;
  const file = {
    size: bytes.length,
    async read(offset, length) {
      fetched += length;
      return bytes.subarray(offset, offset + length);
    },
  };
  assert.deepEqual(await readParquet(file, { columns: ['id'] }), [{ id: 7 }]);
  assert.ok(fetched < bytes.length / 4);
  const previous = fetched;
  assert.deepEqual(await readParquet(file, { limit: 0 }), []);
  assert.equal(fetched, previous);
});

test('rejects a corrupt footer and unknown projected columns', async () => {
  await assert.rejects(
    readParquet(new Uint8Array(16)),
    /Parquet.*(?:header|magic)/,
  );
  const bytes = writeParquet(schema, rows);
  await assert.rejects(
    readParquet(bytes, { columns: ['missing'] }),
    /Unknown Parquet column/,
  );
});

test('browser bundle exports the same standalone API', async () => {
  const browser = await import('../dist/browser.js');
  assert.deepEqual(
    await browser.readParquet(browser.writeParquet(schema, rows)),
    rows,
  );
});

test('preserves the full unsigned integer range in PyArrow files', async () => {
  const bytes = await readFile(
    new URL('./fixtures/pyarrow-unsigned.parquet', import.meta.url),
  );
  assert.deepEqual(await readParquet(bytes), [
    { u32: 4294967295, u64: 18446744073709551615n },
  ]);
});

test('Brotli defaults to level 4 and respects explicit levels', async () => {
  const fields = [{ name: 'value', type: 'string' }];
  const input = Array.from({ length: 1000 }, (_, i) => ({
    value: 'orders-' + (i % 29) + '-item-' + i,
  }));
  const write = (compressionLevel) => writeParquet(fields, input, {
    compression: 'brotli',
    compressionLevel,
  });
  const bytes = write();
  assert.deepEqual(bytes, write(4));
  for (const level of [0, 11]) {
    const explicit = write(level);
    assert.notDeepEqual(bytes, explicit);
    assert.deepEqual(await readParquet(explicit), input);
  }
  assert.throws(() => write(12), /Invalid compression level/);
  assert.deepEqual(await readParquet(bytes), input);
});
