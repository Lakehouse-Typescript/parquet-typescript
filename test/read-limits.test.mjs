import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  isParquetReadLimitError, ParquetError, ParquetReadLimitError,
  readParquet, readParquetLayout, readParquetMetadata, streamParquet,
  streamParquetBatches, validateParquetReadLimits, writeParquet,
} from 'parquet-typescript';
import { isParquetReadLimitError as isLimit } from 'parquet-typescript/errors';

test('validates named budgets before metadata, row and batch reads', async () => {
  for (const limits of [undefined, {}, { parquetFooterBytes: 2 ** 31 - 1 }]) {
    validateParquetReadLimits(limits);
  }
  for (const limits of [
    null, [], 'file', { parquetPageVales: 1 }, { parquetFooterBytes: 2 ** 31 },
    ...[0, -1, 0.1, Infinity, NaN, 2 ** 53, '1', 1n, null].map(
      (parquetPageValues) => ({ parquetPageValues }),
    ),
  ]) {
    assert.throws(() => validateParquetReadLimits(limits), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
  let reads = 0;
  const file = {
    size: 1024,
    async read() {
      reads++;
      return new Uint8Array();
    },
  };
  const invalid = { readLimits: { parquetFooterBytes: 0 } };
  for (const read of [
    () => readParquetMetadata(file, invalid),
    () => readParquetLayout(file, invalid),
    () => readParquet(file, { ...invalid, limit: 0 }),
    () => Array.fromAsync(streamParquet(file, invalid)),
    () => Array.fromAsync(streamParquetBatches(file, invalid)),
  ]) {
    await assert.rejects(async () => read(), {
      icebergCode: 'INVALID_ARGUMENT', message: /parquetFooterBytes/u,
    });
  }
  assert.equal(reads, 0);
});

test('captures footer limits and exposes measured errors', async () => {
  const bytes = writeParquet([{ name: 'id', type: 'int' }], [{ id: 1 }]);
  const { footerBytes } = await readParquetMetadata(bytes);
  const readLimits = { parquetFooterBytes: footerBytes - 1 };
  const rows = streamParquet(bytes, { readLimits });
  const metadata = readParquetMetadata(bytes, { readLimits });
  readLimits.parquetFooterBytes = footerBytes;
  const matches = (error) => {
    assert.ok(error instanceof ParquetError);
    assert.ok(error instanceof ParquetReadLimitError);
    assert.ok(isLimit(error));
    assert.ok(isParquetReadLimitError(error, 'Parquet footer', 'other'));
    assert.equal(isLimit(error, 'other'), false);
    assert.equal(error.icebergCode, 'DATA_SIZE_LIMIT');
    assert.equal(error.resource, 'Parquet footer');
    assert.equal(error.limitName, 'parquetFooterBytes');
    assert.equal(error.actual, footerBytes);
    assert.equal(error.limit, footerBytes - 1);
    assert.equal(error.unit, 'bytes');
    return true;
  };
  await Promise.all([
    assert.rejects(Array.fromAsync(rows), matches),
    assert.rejects(metadata, matches),
  ]);
  assert.equal(isLimit(new ParquetError('DATA_SIZE_LIMIT', 'write')), false);
  assert.equal(isLimit(null), false);
  const legacy = new ParquetReadLimitError('internal', 2, 1);
  assert.equal(legacy.limitName, undefined);
  assert.ok(isLimit(legacy, 'internal'));
  assert.deepEqual(await readParquet(bytes, { readLimits }), [{ id: 1 }]);
  assert.deepEqual(await readParquet(bytes, { readLimits, limit: 0 }), []);
});

test('captures inherited and non-enumerable limits on streamed reads', async () => {
  const bytes = writeParquet([{ name: 'id', type: 'int' }], [{ id: 1 }]);
  let accesses = 0;
  class Settings {
    get parquetFooterBytes() {
      accesses++;
      return 1;
    }
  }
  for (const readLimits of [
    new Settings(),
    Object.defineProperty({}, 'parquetFooterBytes', { value: 1 }),
  ]) {
    const rows = streamParquet(bytes, { readLimits });
    await assert.rejects(Array.fromAsync(rows), {
      resource: 'Parquet footer', limit: 1,
    });
  }
  assert.equal(accesses, 1);
});

test('page checks identify their setting across encodings', async () => {
  for (const plain of [false, true]) {
    const bytes = writeParquet(
      [{ name: 'id', type: 'int' }],
      Array.from({ length: 40 }, (_, i) => ({ id: i % 2 })),
      plain ? { columnEncodings: { id: 'plain' } } : {},
    );
    for (const limitName of [
      'parquetStoredPageBytes', 'parquetDecodedPageBytes', 'parquetPageValues',
    ]) {
      const readLimits = { [limitName]: 1 };
      await assert.rejects(readParquet(bytes, { readLimits }), (error) => {
        assert.ok(isParquetReadLimitError(error));
        assert.equal(error.limitName, limitName);
        assert.equal(error.limit, readLimits[error.limitName]);
        if (limitName === 'parquetPageValues') {
          assert.equal(error.resource, plain
            ? 'Parquet page value count' : 'Parquet dictionary value count');
        }
        return true;
      });
    }
  }
});
