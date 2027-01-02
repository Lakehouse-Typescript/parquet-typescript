# Parquet API

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Read and write a local file](#read-and-write-a-local-file) · [Keep an all-null column](#keep-an-all-null-column) · [Write a file in batches](#write-a-file-in-batches) · [Read rows one at a time](#read-rows-one-at-a-time) · [Select fields inside a struct](#select-fields-inside-a-struct) · [Read column batches](#read-column-batches) · [Filter rows before reading the result](#filter-rows-before-reading-the-result) · [Read options](#read-options) · [Values returned by the reader](#values-returned-by-the-reader) · [Write options](#write-options)

Import the reader and writer from `parquet-typescript`. This guide shows how
to read and write local files and how to read browser files. The examples use
unencrypted files. Use Node.js 22.15 or later for the local file example.

## Integrate a storage engine

The package provides four entry points for engines that manage Parquet
columns, metadata, or Variant values directly.

| Entry point | Use |
| --- | --- |
| `parquet-typescript/format` | Interpret format constants, schema elements, and Thrift fields. |
| `parquet-typescript/read` | Parse footers and read column chunks from byte ranges. |
| `parquet-typescript/write` | Encode columns and assemble fragments into a file. |
| `parquet-typescript/variant` | Encode, decode, and plan Variant values, including typed scalars. |

Use the same imports in Node.js, browsers, and workers. For TypeScript
integrations, include `@types/node` for the low-level buffer types.
For row and batch operations, import directly from `parquet-typescript`.

## Read and write a local file

This example writes a file, then reads its first 100 rows. The library reads
the column types from the file. Give the columns names and types when you
write.

```ts
import { readFile, writeFile } from 'node:fs/promises';
import {
  readParquet,
  writeParquet,
  type ParquetSchema,
} from 'parquet-typescript';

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

## Keep an all-null column

Use `unknown` for an optional field whose values are all null. Both writers
store the field with Parquet's `UNKNOWN` annotation, so readers can discover
its name and select it even in an empty file.

```ts
const bytes = writeParquet([
  { name: 'id', type: 'int' },
  { name: 'reviewedAt', type: 'unknown' },
], [{ id: 1, reviewedAt: null }, { id: 2 }]);

console.log(await readParquet(bytes, { columns: ['reviewedAt'] }));
// [{ reviewedAt: null }, { reviewedAt: null }]
```

The same type works for optional struct fields, list elements and map
values. Use a concrete type such as `timestamp` when the field can hold
values in later batches of the file.

## Write a file in batches

`writeParquetStream` accepts an iterable or async iterable of rows and yields
chunks of one Parquet file. Write the chunks in order to a destination.
The writer captures each row before requesting the next one. A generator can
reuse the row, its nested values, and byte buffers when it resumes after
`yield`.

```ts
import { createWriteStream } from 'node:fs';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { writeParquetStream } from 'parquet-typescript';

await pipeline(
  Readable.from(writeParquetStream(schema, rows, { batchRows: 8192 })),
  createWriteStream('events.parquet'),
);
```

The writer retains the current batch and file metadata. Pass an `AbortSignal`
as `signal` to stop writing. Package errors are available as `ParquetError`.

## Read rows one at a time

Use `streamParquet` to process rows as they arrive. A `RangeSource` supplies
the file size and a function that reads a requested byte range. The function
receives a starting byte offset and a length. Return exactly that many bytes,
or throw an error.

For example, use a browser `File` or `Blob` as a source.

```ts
import { streamParquet, type RangeSource } from 'parquet-typescript';

async function showIds(file: Blob) {
  const source: RangeSource = {
    size: file.size,
    async readRange(offset, length, signal) {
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

You can also pass this source to `readParquet` to collect the rows in an
array. For an HTTP source, send a byte range request from `offset` through
`offset + length - 1`. Pass `signal` to your HTTP request.

## Select fields inside a struct

Pass a path as an array of names. A string always selects a literal
top-level name, including any dots. These options work with `readParquet`,
`streamParquet` and `streamParquetBatches`.

```ts
const options = {
  columns: [['event', 'id'], ['event', 'user', 'name'], 'event.id'],
  limit: 10,
} as const;
const events = await readParquet(bytes, options);
// { event: { id: 7, user: { name: 'Ada' } }, 'event.id': 'A7' }
```

Paths sharing a parent produce one struct in the result. The reader
preserves null parents and selects only the requested leaves. For each
struct, choose the whole field or individual children. Select maps as whole
fields. Filters use top-level names.

To read one field from each record in a list, use the record's field name
directly. The path passes through each list level and preserves the shape of
the result, including empty lists, null lists and null elements.

```ts
const orders = await readParquet(bytes, {
  columns: ['id', ['items', 'sku']],
});
// { id: 7, items: [{ sku: 'A7' }, null, { sku: 'B2' }] }
```

On a range source the reader skips the other item fields. Use
`['items', 'price', 'currency']` to select a field inside a nested struct.

## Read column batches

TypeScript tracks the names in a literal projection. A fixed name stays
available before or after a spread of optional columns. Use optional chaining
for names chosen at runtime or read from the file schema.

```ts
const extra: ('price' | 'sku')[] = includePrice ? ['price'] : [];
for await (const batch of streamParquetBatches(bytes, {
  columns: ['id', ...extra],
})) {
  console.log(batch.columns.id.length, batch.columns.price?.length);
}
```

Use `streamParquetBatches` for analytics that consume whole columns. Each
batch owns its vectors and contains at most `batchRows` rows (default 8192).
The reader uses column cursors where available. Required integer projections
can produce `Int32Array` vectors. Other vectors use arrays of decoded values.
Filtering, projection, limits, range reads and cancellation work like
`streamParquet`. An empty projection still provides the matching row count.

Each returned binary or fixed-width byte array owns its visible bytes. You can
edit a value or transfer its buffer while reading the next row or batch. This
also applies to bytes in nested records, lists, map keys and map values.

```ts
import { streamParquetBatches } from 'parquet-typescript';

for await (const { columns, rowCount } of streamParquetBatches(bytes, {
  columns: ['id'], batchRows: 4096,
})) {
  console.log(rowCount, columns.id?.[0]);
}
```

## Filter rows before reading the result

The [GeoParquet guide](geoparquet.md) shows how to combine a spatial
`bbox` predicate with property filters, projections and limits.

Pass the same `filter` to `readParquet` or `streamParquet`. This query returns
the first 20 matching messages in file order. The reader uses `id` for
filtering and returns the `message` column.

```ts
import { readParquet, type ParquetFilter } from 'parquet-typescript';

const filter = {
  op: 'and',
  predicates: [
    { column: 'id', op: 'gte', value: 1000n },
    { column: 'id', op: 'lt', value: 2000n },
    { column: 'message', op: 'not-null' },
  ],
} satisfies ParquetFilter;

const messages = await readParquet(bytes, {
  columns: ['message'],
  filter,
  limit: 20,
});
```

- Use exact top-level column names. Compare scalar values with `eq`, `neq`,
  `lt`, `lte`, `gt` or `gte`. Use `bigint` for large integers, strings for
  decimals and `Uint8Array` for binary data. Strings use UTF-8 byte order.
- Comparisons exclude nulls and NaN, including for `neq`. Both signs of zero
  compare equal. Use `is-null` or `not-null` on their own to test nulls.
- Use `in` with a `values` array for a set of possible values. Each value
  follows the same rules as `eq`. An empty array returns an empty result.
  Each matching row appears once, even for repeated keys.
- Test floats and doubles with `is-nan` or `not-nan`. The latter includes
  nulls. Combine it with `not-null` to exclude both null and NaN values.
- Combine conditions with `and` or `or` and a nonempty `predicates` array.
  Filters accept up to 64 levels. Invalid filters raise `INVALID_ARGUMENT`.
- The reader can skip row groups and indexed pages when statistics rule out
  a match. It checks the remaining rows individually, including when the
  writer omitted statistics. A range source fetches the selected data.
  Sorted columns usually give the most selective bounds.

### Look up several keys

```ts
const matches = await readParquet(bytes, {
  filter: { column: 'id', op: 'in', values: [42n, 1001n, 4096n] },
  columns: ['message'],
});
```

The reader sorts and deduplicates the requested keys once, then checks
candidate rows in file order. For `eq` and `in`, a Bloom filter or a complete
dictionary can rule out a row group even if its minimum and maximum span the
requested keys. Missing or inconclusive indexes leave the group eligible.

For wide rows, the reader can check a single column first and fetch only
the payload pages that contain matches. This also works for conditions on
the same column joined by `and` or `or`, such as a range on `id`. When an
`and` filter involves several columns, the reader can use a key lookup to
skip pages. An `or` of multiple conditions can also skip pages if every
branch uses the same key, even when the other conditions differ. The reader
checks the full filter before counting a row toward the limit.

### Write Bloom filters for key lookups

Use `bloomFilterColumns` on `writeParquet` or `writeParquetStream` when you
often look up a few keys in unsorted data. A Bloom filter can rule out
a row group even if the key falls between the group's minimum and maximum.
The reader checks candidate rows individually for an exact match.

```ts
import { readParquet, writeParquet } from 'parquet-typescript';

const bytes = writeParquet([
  { name: 'id', type: 'long', required: true },
  { name: 'message', type: 'string' },
], [
  { id: 42n, message: 'ready' },
  { id: 7n, message: 'waiting' },
  { id: 99n, message: 'sent' },
], { bloomFilterColumns: ['id'] });

const rows = await readParquet(bytes, {
  columns: ['message'],
  filter: { column: 'id', op: 'in', values: [99n, 42n, 42n] },
});
// [{ message: 'ready' }, { message: 'sent' }]
```

Bloom filters are opt-in. They trade additional write time, storage and
range requests for more selective lookups. Choose unique names of top-level
scalar columns, excluding boolean, nested, geospatial and variant types.
The writer sizes each filter from the distinct
hashes in that row group, up to 1 MiB per column per group. It skips
all-null chunks.

## Read options

| Option | What it does |
| --- | --- |
| `columns` | Selects literal names or struct paths. Omit for all fields. |
| `filter` | Tests rows before projection and the output limit. |
| `limit` | Maximum matching rows to return. `0` skips file reads. |
| `signal` | Cancels the read and is passed to the range source. |
| `exactRanges` | Merge only adjacent or overlapping data ranges. |
| `rowGroupConcurrency` | Loads row groups in parallel, preserving file order. |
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
| `inFlightReadBytes` | Bytes requested by reads that are still running. |
| `readAheadBufferBytes` | Bytes read and retained before they are needed. |

## Values returned by the reader

| File value | JavaScript value |
| --- | --- |
| Signed or unsigned 64-bit integer | `bigint` |
| Decimal | String, such as `'12.50'` |
| Map | `Map` |
| Date | Number of days since 1970-01-01 |
| Timestamp | `bigint` in microseconds or nanoseconds, based on precision |
| Legacy INT96 timestamp | `bigint` in microseconds by default, nanoseconds with `int96Unit: 'ns'` |

The reader handles INT96 timestamps before 1970 from both older and newer
Arrow writers. Set `int96Unit: 'ns'` to retain each nanosecond for exact joins
and filters within the signed 64-bit nanosecond range. The default rounds
down to whole microseconds. For example, one
nanosecond before 1970-01-01T00:00:00 reads as `-1n`.

### Keep decimal values exact

Use `decimal(precision,scale)` with 1 to 76 digits of precision and a scale
from zero through the precision. Both writers accept decimal strings and
whole-number `bigint` values. Read results use strings with the declared
number of fractional digits. Use the same input forms for filter values.

```ts
const account = '170141183460469231731687303715884105727';
const payments = writeParquet([
  { name: 'account', type: 'decimal(39,0)' },
  { name: 'amount', type: 'decimal(60,4)' },
], [{ account, amount: '-9007199254740993.01' }]);

const [payment] = await readParquet(payments, {
  filter: { column: 'account', op: 'eq', value: account },
});
console.log(payment.amount); // '-9007199254740993.0100'
```

### Maps and times

A [key-only Parquet map][parquet-maps] reads as a JavaScript `Map` with
`null` for each value. An empty map reads as `new Map()`, and a null map
reads as `null`.

[parquet-maps]:
https://parquet.apache.org/docs/file-format/types/logicaltypes/#maps

The reader can also read LZO-compressed pages. A millisecond or microsecond
time of day reads as a `bigint` in microseconds since midnight. A nanosecond
time of day reads as a `bigint` in nanoseconds since midnight. Use `time` or
`time_ns` respectively to write these values or compare clock strings such as
`'23:59:59.999999999'` with a nanosecond column. For a Parquet `TIME` column
with `isAdjustedToUTC` set, midnight means midnight UTC. For example, a DuckDB
`TIMETZ` value of `00:30:00+01` reads as `84_600_000_000n` (23:30 UTC).

## Write options

`writeParquet` returns a `Uint8Array` with the file bytes. A column can have
null values unless you set `required: true`. Use a nested schema to describe
structs, lists, and maps.

Use `id` to keep a field's identity across renames and changes in column order.
For lists, set `elementId` alongside `element`. Maps use `keyId` and `valueId`.
Both writers reserve supplied IDs throughout the schema, then allocate unused
positive integers for the remaining fields. Each ID belongs to one field.

```ts
const fields = [
  { id: 81, name: 'reading', type: 'long', required: true },
  { id: 23, name: 'tags', type: { type: 'list', elementId: 47, element: 'string' } },
] as const;
const file = writeParquet(fields, [{ reading: 9007199254740993n, tags: ['cold'] }]);
```

| Option | What it does |
| --- | --- |
| `metadata` | Writes UTF-8 string keys and values in the file footer. |
| `compression` | Chooses how data is compressed. The default is `snappy`. |
| `compressionLevel` | Sets the level for codecs that support it. |
| `rowGroupSizeBytes` | Sets the target size of a row group. |
| `rowGroupRowLimit` | Caps the number of rows in each row group. |
| `pageSizeBytes` | Sets the target page size. |
| `pageRowLimit` | Sets the maximum number of rows per page. |
| `pageVersion` | Selects `v1` or `v2` data pages. The default is `v2`. |
| `columnEncodings` | Chooses how to store values in specific columns. |
| `bloomFilterColumns` | Adds Bloom filters for selected columns. |

Writer compression choices are `uncompressed`, `snappy`, `gzip`, `zstd`,
`brotli`, `lzo`, `lz4`, and `lz4_raw`. Use Node.js for Brotli writes. Prefer
`lz4_raw` for new files. The legacy `lz4` codec is available for older tools.

Brotli writes default to level 4 for faster compression. Use
`{ compression: 'brotli', compressionLevel: 11 }` for the previous default
when file size matters more than write time. Explicit levels from 0 to 11
are supported. The default codec remains Snappy.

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
