import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import {
  readParquet, readParquetLayout, streamParquet, streamParquetBatches,
} from 'parquet-typescript';
import { compactStruct, readCompactStruct } from 'parquet-typescript/format';
import { encodeParquet } from 'parquet-typescript/write';

// Apache Parquet Java 1.17.1 wrote both a legacy entries.label key and
// a nested key_value.key. The final row repeats a key.
const fixture = new URL(
  './fixtures/java-key-only-map.parquet', import.meta.url,
);

test('Java key-only maps preserve nulls, empty maps and nested keys', async () => {
  const bytes = await readFile(fixture);
  const both = new Map([['cat', null], ['猫', null]]);
  const features = new Map([[77n, null]]);
  const rows = [
    { tags: null, id: 0, event: null },
    { tags: new Map(), id: 1, event: { features: null } },
    { tags: new Map([['cat', null]]), id: 2, event: { features: new Map() } },
    { tags: both, id: 3, event: { features } },
    { tags: both, id: 4, event: { features } },
  ];
  assert.deepEqual(await readParquet(bytes), rows);
  const source = {
    size: bytes.length,
    readRange: (offset, length) => bytes.subarray(offset, offset + length),
  };
  const selected = streamParquet(source, {
    columns: ['tags'], filter: { column: 'id', op: 'gte', value: 1 }, limit: 3,
  });
  assert.deepEqual(await Array.fromAsync(selected),
    rows.slice(1, 4).map(({ tags }) => ({ tags })));
  const batches = await Array.fromAsync(streamParquetBatches(source, {
    columns: [['event', 'features']], batchRows: 2,
  }));
  assert.deepEqual(batches.flatMap(batch => batch.columns.event),
    rows.map(row => row.event));
});

test('reads key-only files produced by the table writer', async () => {
  const type = {
    type: 'map', key: 'string', 'key-id': 2, value: 'unknown',
    'value-id': 3, 'value-required': false,
  };
  const schema = {
    type: 'struct', 'schema-id': 0,
    fields: [{ id: 1, name: 'tags', required: false, type }],
  };
  const rows = [
    { tags: null }, { tags: new Map() }, { tags: new Map([['a', null]]) },
  ];
  const bytes = encodeParquet(schema, rows);
  const { metadata } = await readParquetLayout(bytes);
  assert.equal(metadata.schema[2].num_children, 1);
  assert.deepEqual(await readParquet(bytes), rows);
});

test('a key-only map requires repeated entries with required keys', async () => {
  const bytes = await readFile(fixture);
  const offset = bytes.length - 8 - bytes.readUInt32LE(bytes.length - 8);
  for (const index of [2, 3]) {
    const footer = readCompactStruct({
      view: new DataView(bytes.buffer, bytes.byteOffset, bytes.length), offset,
    });
    footer.field_2[index].field_3 = 1; // OPTIONAL
    const encoded = compactStruct(footer);
    const trailer = Buffer.from(bytes.subarray(-8));
    trailer.writeUInt32LE(encoded.length);
    const bad = Buffer.concat([bytes.subarray(0, offset), encoded, trailer]);
    await assert.rejects(readParquet(bad), {
      icebergCode: 'CORRUPT_DATA', message: 'Invalid Parquet map',
    });
  }
});
