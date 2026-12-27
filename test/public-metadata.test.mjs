import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  readParquet, readParquetLayout, readParquetMetadata,
  streamParquet, writeParquet,
} from '../dist/index.js';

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

test('readRange receives the signal from each reader', async () => {
  const rows = [{ id: 9007199254740993n }];
  const bytes = writeParquet(
    [{ name: 'id', type: 'long', required: true }], rows,
  );
  const { signal } = new AbortController();
  const source = {
    size: bytes.length,
    readRange(offset, length, received) {
      assert.ok(received instanceof AbortSignal);
      received.throwIfAborted();
      assert.ok(offset >= 0 && offset + length <= this.size);
      return bytes.subarray(offset, offset + length);
    },
  };
  const layout = await readParquetLayout(source, { signal });
  assert.equal(layout.metadata.num_rows, 1n);
  assert.equal((await readParquetMetadata(source, { signal })).rowCount, 1n);
  assert.deepEqual(await readParquet(source, { signal }), rows);
  const stream = streamParquet(source, { signal });
  assert.deepEqual(await Array.fromAsync(stream), rows);
  assert.deepEqual(await Array.fromAsync(streamParquet(bytes)), rows);
});

test('a cancelled readRange sees the original reason', async () => {
  const controller = new AbortController();
  const reason = new Error('caller stopped reading');
  const source = {
    size: 128,
    readRange(offset, length, signal) {
      controller.abort(reason);
      assert.equal(signal.reason, reason);
      signal.throwIfAborted();
    },
  };
  const result = readParquetMetadata(source, { signal: controller.signal });
  await assert.rejects(result, error => error === reason);
});

test('an existing range file keeps its read method', async () => {
  const schema = [{ name: 'id', type: 'long', required: true }];
  const bytes = writeParquet(schema, [{ id: 2n }]);
  const source = {
    size: bytes.length,
    async read(offset, length) {
      return bytes.subarray(offset, offset + length);
    },
    readRange: assert.fail,
  };
  assert.deepEqual(await readParquet(source), [{ id: 2n }]);
});
