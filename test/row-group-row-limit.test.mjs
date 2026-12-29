import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  readParquet,
  readParquetMetadata,
  writeParquet,
  writeParquetStream,
} from 'parquet-typescript';

const schema = [{ name: 'id', type: 'int' }];
const rows = Array.from({ length: 17 }, (_, id) => ({ id }));

test('both writers cap rows per group independently of the byte target', async () => {
  const options = { rowGroupRowLimit: 4, compression: 'snappy' };
  const stream = writeParquetStream(schema, rows, {
    ...options, batchRows: 12,
  });
  for (const bytes of [
    writeParquet(schema, rows, options),
    Buffer.concat(await Array.fromAsync(stream)),
  ]) {
    const { rowGroups } = await readParquetMetadata(bytes);
    assert.deepEqual(
      rowGroups.map(group => group.rowCount), [4n, 4n, 4n, 4n, 1n],
    );
    assert.deepEqual(await readParquet(bytes), rows);
  }
  const tiny = writeParquet(schema, rows, {
    ...options, rowGroupSizeBytes: 1,
  });
  const { rowGroups } = await readParquetMetadata(tiny);
  assert.equal(rowGroups.length, rows.length);
});

test('row group row limits accept positive safe integers', () => {
  for (const rowGroupRowLimit of [0, -1, 2.5, 2 ** 53]) {
    assert.throws(() => writeParquet(schema, [], { rowGroupRowLimit }),
      { icebergCode: 'INVALID_ARGUMENT' });
  }
});
