import assert from 'node:assert/strict';
import test from 'node:test';
import { readParquet } from '../dist/index.js';
import {
  parquetWrite, parquetWriteFragments,
} from '../dist/internal.js';

function encode(width, data, annotation, pageRows = 2, required = false) {
  const input = {
    schema: [
      { name: 'table', num_children: 1 },
      {
        name: 'id', type: 'INT' + width, field_id: 1,
        repetition_type: required ? 'REQUIRED' : 'OPTIONAL',
        ...annotation,
      },
    ],
    columns: [{ name: 'id', data }],
    count: data.length,
    properties: {
      'write.parquet.page-row-limit': String(pageRows),
      'write.parquet.compression-codec': 'uncompressed',
    },
  };
  const { bytes, metadata } = parquetWrite.encodeParquetColumns(input);
  const fragment = parquetWriteFragments.encodeColumnFragment(input);
  const chunk = metadata.row_groups[0].columns[0].meta_data;
  const { statistics } = chunk;
  assert.deepEqual(fragment.group.columns[0].meta_data.statistics, statistics);
  return {
    bytes, statistics, index: fragment.indexes[0]?.columnIndex,
    encodings: chunk.encodings,
  };
}

for (const width of [32, 64]) {
  const logical = {
    logical_type: { type: 'INTEGER', bitWidth: width, isSigned: false },
  };
  const converted = { converted_type: 'UINT_' + width };
  const word = width === 32 ? Number : BigInt;
  const max = word((1n << BigInt(width)) - 1n);
  const read = bytes => width === 32
    ? Buffer.from(bytes).readUInt32LE()
    : Buffer.from(bytes).readBigUInt64LE();

  test('UINT' + width + ' extrema use unsigned order in both writers',
    async () => {
      const cases = [logical, converted, { ...logical, ...converted }];
      for (const annotation of cases) {
        const data = [0, 1, -1, 99].map(word);
        const { bytes, statistics, index } = encode(width, data, annotation);
        assert.deepEqual(statistics, {
          min_value: word(0), max_value: word(-1), null_count: 0n,
        });
        assert.deepEqual(index.min_values.map(read), [word(0), word(99)]);
        assert.deepEqual(index.max_values.map(read), [word(1), max]);
        assert.equal(index.boundary_order, 'ASCENDING');
        const rows = await readParquet(bytes);
        assert.deepEqual(
          rows.map(row => row.id), [word(0), word(1), max, word(99)],
        );
      }
    });

  test('UINT' + width + ' orders nullable pages across the sign bit', () => {
    const data = [word(-2), word(-1), null, null, word(5), null];
    const { index, statistics } = encode(width, data, logical);
    assert.equal(index.boundary_order, 'DESCENDING');
    assert.deepEqual(index.null_pages, [false, true, false]);
    assert.deepEqual(index.null_counts, [0n, 2n, 1n]);
    assert.equal(index.min_values[1].length, 0);
    assert.equal(read(index.max_values[0]), max);
    assert.deepEqual(statistics, {
      min_value: word(5), max_value: word(-1), null_count: 3n,
    });
  });

  test('INT' + width + ' retains signed order on identical words', () => {
    const data = [1, 2, -5, -2].map(word);
    const { index, statistics } = encode(width, data, {});
    assert.deepEqual(statistics, {
      min_value: word(-5), max_value: word(2), null_count: 0n,
    });
    assert.equal(index.boundary_order, 'DESCENDING');
    const positive = encode(width, [1, 7, 4, 5].map(word), logical);
    assert.deepEqual(positive.statistics, {
      min_value: word(1), max_value: word(7), null_count: 0n,
    });
  });

  test('UINT' + width + ' dictionary indexes preserve logical bounds', () => {
    const words = width === 32 ? Int32Array : BigInt64Array;
    const data = words.from({ length: 4096 }, (_, i) => word(i % 2 ? -1 : 3));
    const { statistics, index, encodings } =
      encode(width, data, logical, 1024, true);
    assert.ok(encodings.includes('RLE_DICTIONARY'));
    assert.equal(statistics.min_value, word(3));
    assert.equal(statistics.max_value, word(-1));
    assert.deepEqual(index.min_values.map(read), Array(4).fill(word(3)));
    assert.deepEqual(index.max_values.map(read), Array(4).fill(max));
  });
}

test('UINT32 delta encoding crosses from negative words through zero', () => {
  const data = Int32Array.from({ length: 256 }, (_, i) => i - 64);
  const { statistics, index, encodings } =
    encode(32, data, { converted_type: 'UINT_32' }, 128, true);
  assert.ok(encodings.includes('DELTA_BINARY_PACKED'));
  assert.equal(statistics.min_value, 0);
  assert.equal(statistics.max_value, -1);
  assert.equal(Buffer.from(index.min_values[0]).readUInt32LE(), 0);
  assert.equal(Buffer.from(index.max_values[0]).readUInt32LE(), 0xffffffff);
});
