# Parquet TypeScript - Read and write Apache Parquet and GeoParquet files

Write Apache Parquet files and read back just the columns or nested fields you
need. Inspect row groups before a scan or stream rows one at a time. The
package runs in Node.js and, with a compatible bundler, in browsers and
Workers.

Node.js 22.15+ · [`parquet-typescript` on npm][npm-package] ·
[Quick start](#quick-start) · [Install from source](#install-from-source) ·
[CLI](#command-line) · [Features][features] ·
[Ecosystem][ecosystem] ·
[Apache 2.0](LICENSE)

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

[features]:
https://github.com/Lakehouse-Typescript/parquet-typescript/blob/main/FEATURES.md
[ecosystem]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs

<a id="quickstart"></a>

## Quick start

Write two rows to an in-memory Parquet file, then read just the `message` column.

```sh
npm install parquet-typescript
```

Save this as `example.mjs`.
`message` column. Both `id` values stay in the file.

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

Run `node example.mjs` to see `started` and `finished` on separate lines. The
[file example](docs/api.md#read-and-write-a-local-file) shows how to save the
bytes to disk.

TypeScript infers the projected field names for `readParquet`,
`streamParquet`, and `streamParquetBatches`. In this example, each row has
a `message` field. Use `as const` to preserve names in a reusable column list.
For names chosen at runtime, check each vector before using it, for example
`batch.columns.id?.length`. Row values have type `unknown` until you check them
against the file schema.

## Read and write GeoParquet

Convert a GeoJSON collection and select places by bounding box.

```sh
npx geoparquet from-geojson cities.geojson --covering -o cities.parquet
npx geoparquet preview cities.parquet --bbox 13,52,14,53
```

The [GeoParquet guide](docs/geoparquet.md) covers the TypeScript API,
streaming, spatial filters, coordinate systems and file validation.
Use [`parquet-typescript/arrow`](docs/geoparquet.md#exchange-geoarrow-tables)
to read and write GeoArrow tables with the optional `arrow-typescript` peer.

## Inspect a file before reading rows

Use `readParquetMetadata` for row counts and `readParquetLayout` for the
physical schema. With a range reader, `readParquetLayout` fetches just the
header, trailer and footer.

[Stream a preview and set a footer budget](docs/range-reads.md) to control
how much data the reader fetches.

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/quickstart.mjs). The selected column contains `started` and `finished`.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `geoparquet`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `geoparquet` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/geoparquet" --version
```

## Command line

Use `npx geoparquet --help` for options and `npx geoparquet --version` to
check the installed version.

After creating `cities.parquet`, run
`npx geoparquet info cities.parquet --json` to inspect the geometry metadata.
Use `npx geoparquet validate cities.parquet` to check the file before sharing
it.

[Nested fields](docs/api.md#select-fields-inside-a-struct) ·
[Reader and writer options](docs/api.md#read-options) ·
[Development](docs/development.md) · [Third-party notices](THIRD_PARTY_NOTICES)
