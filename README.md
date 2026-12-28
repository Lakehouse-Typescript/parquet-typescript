# Parquet TypeScript — Read, write and stream Apache Parquet files

Select columns or nested struct fields, inspect row groups and process
Parquet data one row at a time. Use the same package in Node.js, browsers
and Workers with a compatible bundler.

[![npm version][npm-version]][npm-package]
[![weekly downloads][npm-downloads]][npm-package]
[![license][npm-license]][license-file]
[![TypeScript types][npm-types]][npm-package]

[npm-version]: https://img.shields.io/npm/v/parquet-typescript
[npm-downloads]: https://img.shields.io/npm/dw/parquet-typescript
[npm-license]: https://img.shields.io/npm/l/parquet-typescript
[npm-types]: https://img.shields.io/npm/types/parquet-typescript
[npm-package]: https://www.npmjs.com/package/parquet-typescript
[license-file]: LICENSE

Node.js 22.15+ · [`parquet-typescript` on npm][npm-package] ·
[Features][features] · [Ecosystem][ecosystem] · [Apache 2.0](LICENSE)

[features]:
https://github.com/Lakehouse-Typescript/parquet-typescript/blob/main/FEATURES.md
[ecosystem]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs

## Quickstart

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

## Inspect a file before reading rows

Use `readParquetMetadata` to check row counts and `readParquetLayout` to
inspect the physical schema. With a range reader, layout inspection requests
the header, trailer and footer.
[Stream a preview and set a footer budget](docs/range-reads.md).

[Nested fields](docs/api.md#select-fields-inside-a-struct) ·
[Reader and writer options](docs/api.md#read-options) ·
[Development](docs/development.md) · [Third-party notices](THIRD_PARTY_NOTICES)
