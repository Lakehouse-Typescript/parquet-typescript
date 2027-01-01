import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import {
  readParquet, readParquetLayout, streamParquet, streamParquetBatches,
} from 'parquet-typescript';
import { parquetCompressors } from '../dist/parquet/read/compressors.js';
import { readLevelsV2 } from '../dist/parquet/read/levels.js';

async function fixture(name) {
  return readFile(new URL('./fixtures/' + name + '.parquet', import.meta.url));
}

async function checkReaders(bytes, expected, options = {}) {
  assert.deepEqual(await readParquet(bytes, options), expected);
  const source = {
    size: bytes.length,
    readRange: (offset, length) => bytes.subarray(offset, offset + length),
  };
  const rows = await Array.fromAsync(streamParquet(source, options));
  assert.deepEqual(rows, expected);
  const batches = await Array.fromAsync(streamParquetBatches(source, {
    ...options, batchRows: 3,
  }));
  const collected = batches.flatMap(({ columns, rowCount }) =>
    Array.from({ length: rowCount }, (_, i) => Object.fromEntries(
      Object.entries(columns).map(([name, values]) => [name, values[i]]),
    )));
  assert.deepEqual(collected, expected);
}

test('legacy LZ4 reads raw dictionary and data blocks', async () => {
  const bytes = await fixture('non-hadoop-lz4-compressed');
  const abc = Uint8Array.of(97, 98, 99);
  const def = Uint8Array.of(100, 101, 102);
  await checkReaders(bytes, [
    { c0: 1593604800n, c1: abc, v11: 42 },
    { c0: 1593604800n, c1: def, v11: 7.7 },
    { c0: 1593604801n, c1: abc, v11: 42.125 },
    { c0: 1593604801n, c1: def, v11: 7.7 },
  ]);
  await checkReaders(bytes, [{ v11: 42.125 }], {
    columns: ['v11'], filter: { column: 'c0', op: 'eq', value: 1593604801n },
    limit: 1,
  });
  await assert.rejects(readParquet(bytes, {
    readLimits: { parquetDecodedPageBytes: 8 },
  }), { icebergCode: 'DATA_SIZE_LIMIT' });
});

test('legacy LZ4 keeps size checks and rejects damaged Hadoop framing', () => {
  const decode = parquetCompressors.LZ4;
  assert.deepEqual(decode(Uint8Array.of(0x10, 42), 1), Buffer.of(42));
  assert.deepEqual(decode(Uint8Array.of(0), 0), Buffer.alloc(0));
  assert.throws(() => decode(Uint8Array.of(0x20, 1, 2), 1),
    { icebergCode: 'DATA_SIZE_LIMIT' });
  assert.throws(() => decode(Uint8Array.of(0x20, 1), 2),
    /Invalid LZ4 literals/);
  assert.throws(() => decode(Uint8Array.of(0, 0, 0, 2, 0, 0, 0, 9), 2),
    /Invalid Hadoop LZ4 chunk size/);
});

test('V2 flat RLE booleans preserve nulls and explicit zero levels', async () => {
  const bytes = await fixture('rle-boolean-encoding');
  const bits =
    '10-110011100110-1100110-11001110000110-110011100-11001110110-1100111';
  const expected = Array.from(bits, bit => ({
    datatype_boolean: bit === '-' ? null : bit === '1',
  }));
  await checkReaders(bytes, expected);
  const nulls = expected.filter(row => row.datatype_boolean === null);
  await checkReaders(bytes, nulls,
    { filter: { column: 'datatype_boolean', op: 'is-null' } });
});

test('explicit zero-width runs account for exactly the declared values', () => {
  assert.equal(readLevelsV2(Uint8Array.of(2, 4), 3, 0), undefined);
  for (const bytes of [[0], [2], [8], [6, 2], [6, 0], [3, 0], [128]]) {
    assert.throws(() => readLevelsV2(Uint8Array.from(bytes), 3, 0),
      { icebergCode: 'CORRUPT_DATA' });
  }
});

test('bare repeated fields yield lists at the root and in a struct', async () => {
  const bytes = await fixture('repeated-primitive-no-list');
  const ids = [[0, 1, 2, 3], [], [4], [5, 6, 7, 8]];
  const names = [
    ['foo', 'zero', 'one', 'two'], ['three'], ['four'],
    ['five', 'six', 'seven', 'eight'],
  ];
  await checkReaders(bytes, ids.map((ints, i) => ({
    Int32_list: ints, String_list: names[i], group_of_lists: {
      Int32_list_in_group: ints, String_list_in_group: names[i],
    },
  })));
  await checkReaders(bytes, ids.slice(0, 2).map(ints => ({
    group_of_lists: { Int32_list_in_group: ints },
  })), { columns: [['group_of_lists', 'Int32_list_in_group']], limit: 2 });
  await checkReaders(bytes, [], {
    filter: { column: 'Int32_list', op: 'is-null' },
  });
  await assert.rejects(readParquet(bytes, {
    filter: { column: 'Int32_list', op: 'eq', value: 4 },
  }), { icebergCode: 'INVALID_ARGUMENT' });
  const { tree } = await readParquetLayout(bytes);
  assert.equal(tree.children[0].element.repetition_type, 'REPEATED');
});

// PyArrow 15 and 27 wrote the same timestamps with different day splits.
// The plain column includes -1 ns and -1001 ns. The dictionary column
// includes dates outside the range of a signed 64-bit nanosecond count.
for (const split of ['signed', 'normalized']) {
  test('INT96 reads ' + split + ' day remainders in microseconds', async () => {
    const bytes = await fixture('pyarrow-int96-' + split);
    await checkReaders(bytes, [
      { event: -1n, recorded: -30_610_224_000_000_001n },
      { event: -1n, recorded: -1n },
      { event: -2n, recorded: -1n },
      { event: -86_400_000_000n, recorded: -86_400_000_000n },
      { event: -86_400_000_001n, recorded: -86_400_000_001n },
      { event: null, recorded: null },
      { event: 0n, recorded: 0n },
      { event: 123_456n, recorded: 32_503_680_000_000_001n },
    ], { rowGroupConcurrency: 2 });
    await checkReaders(bytes, [{ event: -1n }, { event: -2n }], {
      columns: ['event'], filter: { column: 'recorded', op: 'eq', value: -1n },
    });
    await checkReaders(bytes, [{ recorded: -86_400_000_001n }], {
      columns: ['recorded'],
      filter: { column: 'event', op: 'lt', value: '1969-12-31T00:00:00' },
    });
  });
}

for (const split of ['signed', 'normalized']) {
  test('INT96 preserves ' + split + ' nanoseconds across all readers', async () => {
    const bytes = await fixture('pyarrow-int96-' + split);
    const options = { columns: ['event'], int96Unit: 'ns' };
    const ticks = [
      -1000n, -1n, -1001n, -86400000000000n, -86400000000001n, null, 0n, 123456789n,
    ];
    await checkReaders(bytes, ticks.map(event => ({ event })), options);
    await checkReaders(bytes, [{ event: -1n }], {
      ...options, filter: { column: 'event', op: 'eq', value: -1n },
    });
    await assert.rejects(readParquet(bytes, { int96Unit: 'ns', columns: ['recorded'] }), /64-bit/);
    assert.throws(() => readParquet(bytes, { int96Unit: 'ms' }), /int96Unit/);
  });
}
