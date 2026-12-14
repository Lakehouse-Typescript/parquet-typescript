# parquet-typescript

[![npm version](https://img.shields.io/npm/v/parquet-typescript)](https://www.npmjs.com/package/parquet-typescript)
[![weekly downloads](https://img.shields.io/npm/dw/parquet-typescript)](https://www.npmjs.com/package/parquet-typescript)
[![license](https://img.shields.io/npm/l/parquet-typescript)](https://github.com/Lakehouse-Typescript/parquet-typescript/blob/main/LICENSE)
[![TypeScript types](https://img.shields.io/npm/types/parquet-typescript)](https://www.npmjs.com/package/parquet-typescript)

Read and write Apache Parquet files from TypeScript and JavaScript apps. Select the columns your app needs or stream rows one at a time.

- **Node.js 22.15 or later.** Read and write local Parquet files.
- **Browsers and Workers.** Use the same package import with a bundler.

## Quickstart

Install [parquet-typescript from npm][npm-package].

[npm-package]: https://www.npmjs.com/package/parquet-typescript

```sh
npm install parquet-typescript
```

Save this as `example.mjs` in your app. It writes two rows to Parquet bytes in
memory, then reads only the `message` column.

```js
import { readParquet, writeParquet } from 'parquet-typescript';

const schema = [
  { name: 'id', type: 'long', required: true },
  { name: 'message', type: 'string' },
];

const bytes = writeParquet(schema, [
  { id: 1n, message: 'started' },
  { id: 2n, message: 'finished' },
]);

const rows = await readParquet(bytes, { columns: ['message'] });
console.log(rows.map((row) => row.message).join('\n'));
```

Run `node example.mjs`. You should see `started` and `finished` on separate
lines. To save the bytes to disk, follow the
[file example](https://github.com/Lakehouse-Typescript/parquet-typescript/blob/main/docs/api.md#read-and-write-a-local-file).

## Documentation

- Generate the public API reference with `npm run docs:api`; CI uploads the HTML
  as the `api-reference` artifact.
- Read a local file or read rows one at a time.
  [Read and write files](https://github.com/Lakehouse-Typescript/parquet-typescript/blob/main/docs/api.md)
- Set read limits, pick compression, or use ALP for numbers.
  [Reader and writer options](https://github.com/Lakehouse-Typescript/parquet-typescript/blob/main/docs/api.md#read-options)
- Run checks, verify a package archive, or port a change.
  [Development guide](https://github.com/Lakehouse-Typescript/parquet-typescript/blob/main/docs/development.md)

## Lakehouse TypeScript ecosystem

Open-source data infrastructure libraries for TypeScript and JavaScript.

- [iceberg-typescript](https://www.npmjs.com/package/iceberg-typescript) — Apache Iceberg tables.
- [delta-typescript](https://www.npmjs.com/package/delta-typescript) — Delta Lake tables.
- [iceberg-sql](https://www.npmjs.com/package/iceberg-sql) — Embedded SQL.
- [iceberg-catalog](https://www.npmjs.com/package/iceberg-catalog) — REST catalog and SQL server.
- [parquet-typescript](https://www.npmjs.com/package/parquet-typescript) — Parquet files.
- [avro-type](https://www.npmjs.com/package/avro-type) — Avro files and serialization.

## License

[License](https://github.com/Lakehouse-Typescript/parquet-typescript/blob/main/LICENSE) · [Third-party notices](https://github.com/Lakehouse-Typescript/parquet-typescript/blob/main/THIRD_PARTY_NOTICES)
