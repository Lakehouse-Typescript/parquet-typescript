import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  ParquetError, isParquetError,
} from 'parquet-typescript/errors';
import { isParquetError as fromRoot } from 'parquet-typescript';

test('isParquetError matches the public class and icebergCode', () => {
  assert.equal(fromRoot, isParquetError);
  const error = new ParquetError('CORRUPT_DATA', 'Truncated page');
  assert.ok(isParquetError(error));
  assert.ok(isParquetError(error, 'CORRUPT_DATA'));
  assert.ok(isParquetError(error, 'different', 'CORRUPT_DATA'));
  assert.equal(isParquetError(error, 'different'), false);
  assert.equal(isParquetError({ icebergCode: 'CORRUPT_DATA' }), false);
  assert.equal(isParquetError(null), false);
});
