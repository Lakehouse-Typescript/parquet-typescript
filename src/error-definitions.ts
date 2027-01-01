import { IcebergError } from './errors.js';

export class TruncatedAvroRecord extends IcebergError<'CORRUPT_DATA'> {
  constructor() {
    super('CORRUPT_DATA', 'Truncated Avro record');
  }
}

export class InvalidWkb extends Error {}

export class ParquetDataSizeLimitError extends Error {
  readonly icebergCode = 'DATA_SIZE_LIMIT';

  constructor(
    readonly rows: number,
    readonly bytes: number,
    readonly rowsBeforeGroup: number,
    readonly bytesBeforeGroup: number,
  ) {
    super('Parquet data pages exceed the file size target');
  }
}

export class ParquetEncryptionSizeError extends Error {
  readonly icebergCode = 'DATA_SIZE_LIMIT';
}
