import { IcebergError } from './errors.js';

export function checkBatchRows(batchRows: number): void {
  if (!Number.isSafeInteger(batchRows) || batchRows < 1) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'batchRows must be a positive safe integer',
    );
  }
}
