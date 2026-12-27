# Parquet TypeScript — Apache Parquet files and streams

Read, write, and stream Apache Parquet files in TypeScript and JavaScript.
Select individual columns, inspect file metadata, or process rows as a stream.

[![npm version][npm-version]][npm-package]
[![weekly downloads][npm-downloads]][npm-package]
[![license][npm-license]][license-file]
[![TypeScript types][npm-types]][npm-package]

Node.js 22.15+ · [`parquet-typescript` on npm][lh-pkg] · [Ecosystem][lh-hub]

[npm-version]: https://img.shields.io/npm/v/parquet-typescript
[npm-downloads]: https://img.shields.io/npm/dw/parquet-typescript
[npm-license]: https://img.shields.io/npm/l/parquet-typescript
[npm-types]: https://img.shields.io/npm/types/parquet-typescript
[npm-package]: https://www.npmjs.com/package/parquet-typescript
[license-file]: LICENSE

[Quick start](#quickstart) ·
[Inspect a file](#inspect-a-file-before-reading-rows) ·
[Features][features] · [Guides](#documentation) ·
[Development](#development) · [License](#license)

[features]:
https://github.com/Lakehouse-Typescript/parquet-typescript/blob/main/FEATURES.md

- **Node.js 22.15 or later.** Read and write local Parquet files.
- **Browsers and Workers.** Use the same package import with a bundler.

## Quickstart

Install [parquet-typescript from npm][npm-package].

```sh
npm install parquet-typescript
```

Save this as `example.mjs` in your app. It writes two rows to Parquet bytes in
memory, then reads only the `message` column. Selecting columns at read time
lets the reader skip decoding `id`.

```js
import { readParquet, writeParquet } from 'parquet-typescript';

/** @type {import('parquet-typescript').ParquetSchema} */
const schema = [
  { name: 'id', type: 'long', required: true },
  { name: 'message', type: 'string' },
];

const bytes = writeParquet(schema, [
  { id: 1n, message: 'started' },
  { id: 2n, message: 'finished' },
]);

const rows = await readParquet(bytes, { columns: ['message'] });
for (const row of rows) console.log(row.message);
```

Run `node example.mjs`. You should see `started` and `finished` on separate
lines. To save the bytes to disk, follow the
[file example](docs/api.md#read-and-write-a-local-file).

To preview a larger file, append this example. `streamParquet` accepts a
range reader and yields rows as you iterate. Here the reader serves slices
of the existing bytes. The projection and limit return just `started`.

```js
import { streamParquet } from 'parquet-typescript';

const file = {
  size: bytes.length,
  readRange(offset, length) {
    return bytes.subarray(offset, offset + length);
  },
};
const preview = streamParquet(file, { columns: ['message'], limit: 1 });
for await (const row of preview) {
  console.log(row.message);
}
```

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

## Documentation

- Generate the public API reference with `npm run docs:api`. CI uploads the
  HTML as the `api-reference` artifact.
- Read a local file or read rows one at a time.
  [Read and write files](docs/api.md)
- Set read limits, pick compression, or use ALP for numbers.
  [Reader and writer options](docs/api.md#read-options)
- Run checks, verify a package archive, or port a change.
  [Development guide](docs/development.md)

## Lakehouse TypeScript ecosystem

Open-source data infrastructure libraries for TypeScript and JavaScript.

- [iceberg-typescript](https://www.npmjs.com/package/iceberg-typescript)
  — Apache Iceberg tables.
- [delta-typescript](https://www.npmjs.com/package/delta-typescript)
  — Delta Lake tables.
- [iceberg-sql](https://www.npmjs.com/package/iceberg-sql) — Embedded SQL.
- [iceberg-catalog](https://www.npmjs.com/package/iceberg-catalog)
  — REST catalog and SQL server.
- [parquet-typescript](https://www.npmjs.com/package/parquet-typescript)
  — Parquet files.
- [avro-type](https://www.npmjs.com/package/avro-type)
  — Avro files and serialization.

## Narrow caught errors

Import `isParquetError` from `parquet-typescript` or
`parquet-typescript/errors`. `isParquetError(error, 'CORRUPT_DATA')` narrows
`error.icebergCode` to `'CORRUPT_DATA'`. Pass several values to match any of
them, or just `error` to match the class.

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

## License

[License](LICENSE) · [Third-party notices](THIRD_PARTY_NOTICES)

[lh-pkg]: https://www.npmjs.com/package/parquet-typescript
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
