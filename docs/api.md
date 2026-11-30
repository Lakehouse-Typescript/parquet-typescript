# Parquet API

Import the reader and writer from `parquet-typescript`. The examples use
unencrypted files. Use Node.js 22.15 or later for the local file example.

## Read and write a local file

This example writes a file, then reads its first 100 rows. The library reads
the column types from the file. Give the columns names and types when you
write.

```ts
import { readFile, writeFile } from 'node:fs/promises';
import { readParquet, writeParquet, type ParquetSchema } from 'parquet-typescript';

const schema = [
  { name: 'id', type: 'long', required: true },
  { name: 'message', type: 'string' },
] satisfies ParquetSchema;

const bytes = writeParquet(schema, [{ id: 1n, message: 'ready' }]);
await writeFile('events.parquet', bytes);

const rows = await readParquet(await readFile('events.parquet'), {
  columns: ['message'],
  limit: 100,
});
console.log(rows); // [{ message: 'ready' }]
```

## Read rows one at a time

Use `streamParquet` when you want to process each row as it arrives. It takes
a `RangeFile`, which tells the reader the file size and how to read a part of
the file. The `read` function receives a starting byte offset and a length.
Return exactly that many bytes, or throw an error.

For example, use a browser `File` or `Blob` as a source.

```ts
import { streamParquet, type RangeFile } from 'parquet-typescript';

async function showIds(file: Blob) {
  const source: RangeFile = {
    size: file.size,
    async read(offset, length, signal) {
      signal?.throwIfAborted();
      const part = file.slice(offset, offset + length);
      const bytes = new Uint8Array(await part.arrayBuffer());
      signal?.throwIfAborted();
      if (bytes.length !== length) {
        throw new Error('Unexpected end of file');
      }
      return bytes;
    },
  };

  for await (const row of streamParquet(source, {
    columns: ['id'],
    limit: 100,
  })) {
    console.log(row.id);
  }
}
```

Call `showIds(file)` with a file selected in a browser.

You can also pass a `RangeFile` to `readParquet` to collect the rows in an
array. For an HTTP source, send a byte range request from `offset` through
`offset + length - 1`. Pass `signal` to your HTTP request.

## Read options

| Option | What it does |
| --- | --- |
| `columns` | Reads only the top-level columns you name. Omit it to read all columns. |
| `limit` | Sets the maximum number of rows to return. Use `0` to skip file reads. |
| `signal` | Cancels the read. The reader passes the signal to your range source. |
| `rowGroupConcurrency` | Lets the reader load several row groups at once. It still returns rows in file order. |
| `readLimits` | Controls how much data the reader can read or decode. |

A **row group** is a block of rows in a Parquet file. A **page** is a smaller
block of data for one column. The **footer** is the information at the end of
the file that describes its columns and row groups.

| Field in `readLimits` | What it limits |
| --- | --- |
| `parquetFooterBytes` | Bytes in the footer. The default is 256 MiB. |
| `parquetStoredPageBytes` | Bytes in one page as stored in the file. |
| `parquetDecodedPageBytes` | Bytes in one page after decompression. |
| `parquetPageValues` | Number of values in one page. |
| `inFlightReadBytes` | Total bytes requested by reads that are still running. Set it high enough for each individual request. |
| `readAheadBufferBytes` | Bytes used to read and keep data before it is needed. |

## Values returned by the reader

| File value | JavaScript value |
| --- | --- |
| Signed or unsigned 64-bit integer | `bigint` |
| Decimal | String, such as `'12.50'` |
| Map | `Map` |
| Date | Number of days since 1970-01-01 |
| Timestamp | `bigint` in microseconds for millisecond and microsecond timestamps, or in nanoseconds for nanosecond timestamps |
| Legacy INT96 timestamp | `bigint` in microseconds |

The reader can also read LZO-compressed pages. Time-of-day values are supported
with millisecond or microsecond precision and returned as microseconds.

## Write options

`writeParquet` returns a `Uint8Array` with the file bytes. A column can have
null values unless you set `required: true`. Use a nested schema to describe
structs, lists, and maps.

| Option | What it does |
| --- | --- |
| `compression` | Chooses how data is compressed. The default is `snappy`. |
| `compressionLevel` | Sets the compression level for a codec that supports it. |
| `rowGroupSizeBytes` | Sets the target size of a row group. |
| `pageSizeBytes` | Sets the target page size. |
| `pageRowLimit` | Sets the maximum number of rows per page. |
| `pageVersion` | Selects `v1` or `v2` data pages. The default is `v2`. |
| `columnEncodings` | Chooses how to store values in specific columns. |

Writer compression choices are `uncompressed`, `snappy`, `gzip`, `zstd`,
`brotli`, `lz4`, and `lz4_raw`. Use Node.js for Brotli writes. Prefer
`lz4_raw` for new files. The legacy `lz4` codec is available for older tools.

For floating-point numbers, you can choose `alp` if the tools that read your
files support it. Use dots in a column path for nested fields.

```ts
import { writeParquet } from 'parquet-typescript';

const file = writeParquet(
  [{ name: 'reading', type: 'double' }],
  [{ reading: 1.25 }, { reading: null }],
  {
    compression: 'zstd',
    columnEncodings: { reading: 'alp' },
  },
);
```

Other column encodings are `plain`, `byte-stream-split`,
`delta-binary-packed`, `delta-length-byte-array`, and `delta-byte-array`.
Choose an encoding that supports the column's type. Use the exact column
path so the writer can apply the override.

See [Development](development.md) for package checks.
