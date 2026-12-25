import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readParquetMetadata, writeParquet } from '../dist/index.js';

test('byte and range inputs use the same metadata limits', async () => {
  const bytes = writeParquet([{ name: 'id', type: 'long', required: true }], [{ id: 1n }, { id: 2n }]);
  const size = bytes.byteLength;
  const length = new DataView(bytes.buffer, bytes.byteOffset).getUint32(size - 8, true);
  const file = { size, async read(start, count) { return bytes.subarray(start, start + count); } };
  for (const input of [bytes, file]) {
    const inspect = parquetFooterBytes => readParquetMetadata(input, { readLimits: { parquetFooterBytes } });
    const metadata = await inspect(length);
    assert.equal(metadata.rowCount, 2n);
    assert.equal(metadata.footerBytes, length);
    assert.equal(metadata.rowGroups[0].rowCount, 2n);
    for (const limit of [0, -1, 0.5, Infinity, NaN, length - 1]) {
      await assert.rejects(inspect(limit));
    }
    await assert.rejects(readParquetMetadata(input, { signal: AbortSignal.abort() }), { name: 'AbortError' });
  }
});
