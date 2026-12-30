import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  readParquet, readParquetLayout, streamParquet, streamParquetBatches,
  writeParquet,
} from 'parquet-typescript';

const schema = [
  { name: 'id', type: 'long' },
  { name: 'payload', type: 'string' },
  { name: 'city', type: 'string' },
  { name: 'extra', type: 'int' },
  { name: 'empty', type: 'int' },
];

async function fixture(compression, pageRowLimit) {
  const rows = Array.from({ length: 48 }, (_, i) => ({
    id: -9007199254741093n + BigInt(i),
    payload: 'unused'.repeat(12) + String(i),
    city: i % 3 ? 'Oslo' : null,
    extra: i * 4,
    empty: null,
  }));
  const bytes = writeParquet(schema, rows, {
    compression, rowGroupRowLimit: 16, pageRowLimit,
  });
  const { metadata } = await readParquetLayout(bytes);
  const skipped = metadata.row_groups.flatMap(group =>
    [1, 3].map(i => {
      const column = group.columns[i].meta_data;
      const from = Number(column.dictionary_page_offset ??
        column.data_page_offset);
      return [from, from + Number(column.total_compressed_size)];
    }));
  const reads = [];
  const source = {
    size: bytes.length,
    readRange(offset, length) {
      reads.push([offset, length]);
      for (const [start, end] of skipped) {
        assert.ok(offset >= end || offset + length <= start,
          `overlap with skipped bytes ${start} to ${end}`);
      }
      return bytes.subarray(offset, offset + length);
    },
  };
  return { source, rows, reads, bytes };
}

for (const compression of ['uncompressed', 'snappy', 'zstd']) {
  test(`exact ranges skip small chunks in ${compression} files`, async () => {
    for (const pages of [4, 16]) {
      const { source, rows, reads } = await fixture(compression, pages);
      const columns = ['city', 'empty', 'id'];
      const exact = { columns, exactRanges: true };
      const select = ({ id, city, empty }) => ({ city, empty, id });
      assert.deepEqual(await readParquet(source, exact), rows.map(select));
      const options = {
        ...exact,
        filter: { column: 'id', op: 'gte', value: rows[18].id },
        limit: 3,
      };
      const expected = rows.slice(18, 21).map(select);
      assert.deepEqual(await readParquet(source, options), expected);
      assert.deepEqual(await Array.fromAsync(streamParquet(source, options)),
        expected);
      const stream = streamParquetBatches(source, { ...options, batchRows: 2 });
      const actual = [];
      for await (const { columns, rowCount } of stream) {
        for (let i = 0; i < rowCount; i++) {
          actual.push({
            city: columns.city[i], empty: columns.empty[i], id: columns.id[i],
          });
        }
      }
      assert.deepEqual(actual, expected);
      assert.ok(reads.length > 0);
    }
  });
}

test('exact prefixes skip gaps and honor zero limits', async () => {
  const { source, rows, reads, bytes } = await fixture('snappy', 4);
  const opts = {
    columns: ['id', 'city'], exactRanges: true, rowGroupConcurrency: 2,
  };
  assert.deepEqual(await readParquet(source, { ...opts, limit: 0 }), []);
  assert.deepEqual(reads, []);
  const expected = rows.slice(0, 1).map(({ id, city }) => ({ id, city }));
  assert.deepEqual(await readParquet(source, { ...opts, limit: 1 }), expected);
  assert.deepEqual(await readParquet(bytes, {
    ...opts, exactRanges: false, limit: 1,
  }), expected);
});

test('exactRanges accepts booleans and validates before storage reads', () => {
  const input = { size: 1024, readRange: assert.fail };
  for (const exactRanges of [null, 0, 'true', []]) {
    assert.throws(() => streamParquet(input, { exactRanges }),
      { icebergCode: 'INVALID_ARGUMENT' });
  }
});
