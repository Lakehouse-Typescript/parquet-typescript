# Parquet range reads and file inspection

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Quick start](../README.md) · [Stream a preview](#stream-a-preview) ·
[Inspect a file before reading rows](#inspect-a-file-before-reading-rows)

## Stream a preview

Append this code to the [in-memory example](../README.md#quickstart).
`streamParquet` accepts a range reader and yields rows as you iterate.
Here the reader serves slices of the existing bytes. The projection and
limit return just `started`.

```js
import { streamParquet } from 'parquet-typescript';

const file = {
  size: bytes.length,
  readRange(offset, length) {
    return bytes.subarray(offset, offset + length);
  },
};
const preview = streamParquet(file, {
  columns: ['message'], limit: 1, exactRanges: true,
});
for await (const row of preview) {
  console.log(row.message);
}
```

Use `exactRanges: true` to save bandwidth when other columns sit between the
selected columns. The reader fetches the trailer and footer separately and
merges adjacent or overlapping data ranges. The default for flat columns
also combines nearby reads to reduce the number of requests.

For a struct, pass `columns: [['event', 'id']]` to fetch the ID and skip
sibling data such as a large payload.
[Read nested fields](api.md#select-fields-inside-a-struct).

All four readers accept a `Uint8Array`, an `ArrayBuffer` or a `RangeSource`
like `file` above. The same adapter works with Arrow IPC and Avro files.
Start at a zero-based byte offset and return exactly `length` bytes as a
`Uint8Array` or a promise for one. For remote reads, forward the optional
third argument, `signal`, to the storage client. Parquet also accepts
`read(offset, length)` and uses it when both methods are present.

## Inspect a file before reading rows

Use `readParquetLayout(file, options)` for physical schema inspection. The
result exposes `tree.children` in file order and `metadata.row_groups` for scan
planning. With a range reader it requests only the header, trailer and footer.
It uses the same byte limits and abort signal as `readParquetMetadata`.

To set a footer budget, pass bytes or a range reader as `file`.

```js
import { readParquetMetadata } from 'parquet-typescript';

const readLimits = { parquetFooterBytes: 1048576 };
const metadata = await readParquetMetadata(file, { readLimits });
```

The result reports `rowCount` as a bigint,
`footerBytes` as a number and each row group's row count and uncompressed
size. The footer budget applies to the serialized metadata. Use `limit` on
`readParquet` or `streamParquet` to bound the rows decoded afterward.

Set each budget to a positive safe integer. Readers capture these settings at
the call site, so a stream keeps its original budget across iterations.
`validateParquetReadLimits(value)` checks names and values before a read and
narrows configuration from JSON to `ParquetReadLimits | undefined`. Omitted
settings use the reader defaults. A row `limit` of zero returns an empty result.

## Narrow caught errors

Import `isParquetError` from `parquet-typescript` or
`parquet-typescript/errors`. `isParquetError(error, 'CORRUPT_DATA')` narrows
`error.icebergCode` to `'CORRUPT_DATA'`. Pass several values to match any of
them, or just `error` to match the class.

Use `isParquetReadLimitError(error)` from either entry point to inspect a
measured read. The error carries `resource`, `actual`, `limit`, and `unit`,
along with the `DATA_SIZE_LIMIT` code. For configurable budgets,
`error.limitName` identifies a key in `ParquetReadLimits`. Both dictionary
and data pages report `parquetPageValues` for their value count. The
`resource` field identifies which page triggered the check. Internal
ceilings can leave `limitName` undefined.

```js
import { isParquetReadLimitError } from 'parquet-typescript';

try {
  await readParquetMetadata(file, { readLimits });
} catch (error) {
  if (isParquetReadLimitError(error) &&
      error.limitName === 'parquetFooterBytes') {
    console.log(error.resource, error.actual, error.limit, error.unit);
  }
  throw error;
}
```

## Development

Build and check the package from a local checkout.

```sh
npm install
npm run build
npm test
```

### Validate a range adapter

Use the same source for metadata, layout, row and stream reads. Each request
expects exactly the requested byte count. A short or oversized response
reports `INVALID_RESPONSE` at the storage boundary.

```sh
npm run build
node --test test/public-metadata.test.mjs
```
