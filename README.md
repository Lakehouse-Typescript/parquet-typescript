# parquet-typescript

Read and write Parquet files in TypeScript or JavaScript. A Parquet file stores
data in columns. You can read the columns you need and read rows one at a time.

- **Node.js 22.15 or later.** Read and write local Parquet files.
- **Browsers and Workers.** Use the same package import with a bundler.

## Quickstart

From the repository directory, build the package archive.

```sh
npm ci
npm pack
```

From your app's directory, install the archive. Replace the example path with
the path to the file from the previous step.

```sh
npm install /path/to/parquet-typescript-0.1.0-rc.1.tgz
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
lines. To save the bytes to disk, follow the [file example](docs/api.md#read-and-write-a-local-file).

## Documentation

- Read a local file or read rows one at a time. [Read and write files](docs/api.md)
- Set read limits, pick compression, or use ALP for numbers.
  [Reader and writer options](docs/api.md#read-options)
- Run checks, verify a package archive, or port a change.
  [Development guide](docs/development.md)

## License

[License](LICENSE) · [Third-party notices](THIRD_PARTY_NOTICES)
