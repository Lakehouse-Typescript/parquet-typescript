import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readParquetLayout, readParquetMetadata, writeParquet } from '../dist/index.js';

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

test('layout exposes the physical schema while leaving data pages unread', async () => {
  const bytes = writeParquet([{ name: 'id', type: 'long', required: true }], [{ id: 5n }]);
  const size = bytes.byteLength;
  const length = new DataView(bytes.buffer, bytes.byteOffset).getUint32(size - 8, true);
  const file = {
    size,
    async read(start, count) {
      assert.ok(start + count <= 4 || start >= size - length - 8);
      return bytes.subarray(start, start + count);
    },
  };
  for (const input of [file, bytes]) {
    const { metadata, tree } = await readParquetLayout(input, { readLimits: { parquetFooterBytes: length } });
    assert.equal(metadata.num_rows, 1n);
    assert.deepEqual(tree.children.map(child => child.element.name), ['id']);
    await assert.rejects(readParquetLayout(input, { readLimits: { parquetFooterBytes: length - 1 } }));
    await assert.rejects(readParquetLayout(input, { signal: AbortSignal.abort() }), { name: 'AbortError' });
  }
});
