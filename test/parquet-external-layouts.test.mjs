import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import {
  readParquet, readParquetLayout, streamParquet, streamParquetBatches,
} from 'parquet-typescript';

test('DuckDB TIMETZ preserves normalized clock values across midnight', async () => {
  const bytes = await readFile(
    new URL('./fixtures/duckdb-time-utc.parquet', import.meta.url),
  );
  // DuckDB exported TIME WITH TIME ZONE alongside the local wall clock.
  const rows = [
    { utc: 40_445_100_000n, local_clock: 47_645_100_000n },
    { utc: null, local_clock: null },
    { utc: 86_399_999_999n, local_clock: 1_799_999_999n },
    { utc: 0n, local_clock: 82_800_000_000n },
  ];
  assert.deepEqual(await readParquet(bytes), rows);
  const options = {
    columns: ['local_clock'],
    filter: { column: 'utc', op: 'eq', value: '23:59:59.999999' },
  };
  assert.deepEqual(await Array.fromAsync(streamParquet(bytes, options)),
    [{ local_clock: rows[2].local_clock }]);
  const batches = streamParquetBatches(bytes, { batchRows: 2 });
  assert.deepEqual((await Array.fromAsync(batches)).flatMap(b => b.columns.utc),
    rows.map(r => r.utc));
});

async function projectedSource(allowed) {
  const bytes = await readFile(
    new URL('./fixtures/pyarrow-null-struct.parquet', import.meta.url),
  );
  const { metadata } = await readParquetLayout(bytes);
  const skipped = metadata.row_groups.flatMap(group => group.columns)
    .map(chunk => chunk.meta_data)
    .filter(data => !allowed.includes(data.path_in_schema.join('.')));
  return {
    size: bytes.length,
    readRange(offset, length) {
      for (const data of skipped) {
        const start = Number(data.dictionary_page_offset ??
          data.data_page_offset);
        const end = start + Number(data.total_compressed_size);
        assert.ok(offset + length <= start || offset >= end,
          'Unexpected read of ' + data.path_in_schema.join('.'));
      }
      return bytes.subarray(offset, offset + length);
    },
  };
}

test('a PyArrow null field carries its own parent definition levels', async () => {
  const source = await projectedSource(['event.marker']);
  const options = { columns: [['event', 'marker']] };
  const present = { marker: null };
  const events = [null, present, present, present, null, present];
  const rows = events.map(event => ({ event }));
  assert.deepEqual(await readParquet(source, options), rows);
  assert.deepEqual(await Array.fromAsync(streamParquet(source, options)), rows);
  const batches = await Array.fromAsync(streamParquetBatches(source, {
    ...options, batchRows: 2,
  }));
  assert.deepEqual(batches.flatMap(b => b.columns.event), events);
});

test('a projected sibling already supplies the null field’s parent levels', async () => {
  const source = await projectedSource(['id', 'event.valid']);
  const rows = await readParquet(source, {
    columns: [['event', 'marker'], ['event', 'valid']],
    filter: { column: 'id', op: 'in', values: [2, 3, 4] },
  });
  assert.deepEqual(rows, [
    { event: { marker: null, valid: null } },
    { event: { marker: null, valid: 2 } },
    { event: null },
  ]);
});
