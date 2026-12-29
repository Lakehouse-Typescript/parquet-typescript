import assert from 'node:assert/strict';
import { test } from 'node:test';
import { writeParquet, writeParquetStream } from 'parquet-typescript';
import {
  parquetThrift, parquetWriteByte, parquetWriteFile,
} from 'parquet-typescript/internal';

import { columnMetadata }
  from '../dist/parquet/write/column-metadata.js';

const { compactStruct, readCompactStruct } = parquetThrift;
const { ByteWriter } = parquetWriteByte;
const { ParquetWriter, writeOffsetIndex } = parquetWriteFile;

function decode(bytes) {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  return readCompactStruct({ view, offset: 0 });
}

function emptyFooterLists(bytes) {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const length = view.getUint32(bytes.length - 8, true);
  const footer = bytes.subarray(bytes.length - 8 - length, -8);
  const { field_1, field_2, field_3, field_4 } = decode(footer);
  assert.equal(field_3, 0n);
  assert.deepEqual(field_4, []);
  // Skip the prefix up to its STOP marker. Decoded [] alone cannot tell a
  // list<struct> (0x0c) from list<byte> (0x03) in the Compact Protocol.
  const prefix = compactStruct({ field_1, field_2, field_3 });
  return footer.subarray(prefix.length - 1);
}

test('empty files declare a struct list for row groups in both writers', async () => {
  const schema = [{ name: 'items', type: { type: 'list', element: 'int' } }];
  for (const options of [{}, { metadata: { source: 'orders' } }]) {
    const stream = writeParquetStream(schema, [], options);
    for (const bytes of [
      writeParquet(schema, [], options),
      Buffer.concat(await Array.fromAsync(stream)),
    ]) {
      const lists = emptyFooterLists(bytes);
      assert.deepEqual([...lists.subarray(0, 2)], [0x19, 0x0c]);
    }
  }
});

test('empty key-value metadata and page locations are struct lists', () => {
  const writer = new ByteWriter();
  new ParquetWriter({
    writer,
    schema: [
      { name: 'root', num_children: 1 },
      { name: 'id', type: 'INT32', repetition_type: 'OPTIONAL' },
    ],
    codec: 'UNCOMPRESSED',
    kvMetadata: [],
  }).finish();
  const lists = emptyFooterLists(writer.getBytes());
  assert.deepEqual([...lists.subarray(0, 4)], [0x19, 0x0c, 0x19, 0x0c]);

  const index = new ByteWriter();
  writeOffsetIndex(index, []);
  assert.deepEqual([...index.getBytes()], [0x19, 0x0c, 0]);
});

test('rewriting a footer preserves empty list types alongside nonempty lists', () => {
  // I32, I64, binary, struct and a final list containing one struct.
  const input = Uint8Array.of(
    0x19, 5, 0x19, 6, 0x19, 8, 0x19, 12, 0x19, 0x1c, 0, 0,
  );
  const wire = decode(input);
  assert.deepEqual(wire.field_4, []);
  assert.deepEqual(compactStruct(wire), input);
});

test('empty column metadata lists keep their declared element types', () => {
  const wire = columnMetadata({
    type: 'BYTE_ARRAY', codec: 'UNCOMPRESSED',
    encodings: [], path_in_schema: ['shape'], data_page_offset: 4n,
    key_value_metadata: [], encoding_stats: [],
    size_statistics: {
      repetition_level_histogram: [], definition_level_histogram: [],
    },
    geospatial_statistics: { geospatial_types: [] },
  }, { name: 'shape', type: 'BYTE_ARRAY' });
  const writer = new ByteWriter();
  parquetThrift.writeCompactStruct(writer, wire, true);
  assert.deepEqual(decode(writer.getBytes()).field_8, []);
  for (const [list, type] of [
    [wire.field_2, 5], [wire.field_8, 12], [wire.field_13, 12],
    [wire.field_16.field_2, 6], [wire.field_16.field_3, 6],
    [wire.field_17.field_2, 5],
  ]) {
    assert.deepEqual([...compactStruct({ field_1: list })], [0x19, type, 0]);
  }
});
