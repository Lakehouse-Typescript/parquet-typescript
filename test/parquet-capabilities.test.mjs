import assert from 'node:assert/strict';
import { test } from 'node:test';
import { crc32 } from 'node:zlib';
import { readParquet, streamParquet, writeParquet } from 'parquet-typescript';
import {
  parseParquetFooter, readParquetFooter,
} from '../dist/parquet/read/footer.js';
import { compactStruct } from '../dist/parquet/thrift.js';
import { readParquetAlp } from '../dist/parquet/read/alp.js';
import { encodeParquetAlp } from '../dist/parquet/write/alp.js';

function footerOf(file) {
  const bytes = Buffer.from(file);
  const start = bytes.length - 8 - bytes.readUInt32LE(bytes.length - 8);
  return { bytes, start, ...parseParquetFooter(bytes.subarray(start, -8)) };
}

test('writes ALP floats and doubles in both page versions', async () => {
  const schema = [
    { name: 'float', type: 'float' },
    { name: 'double', type: 'double' },
  ];
  const rows = Array.from({ length: 1_029 }, (_, index) => ({
    float: index < 4
      ? [null, -0, NaN, Infinity][index]
      : Math.fround(index / 8),
    double: index < 4 ? [null, -0, NaN, -Infinity][index] : index / 10,
  }));
  for (const pageVersion of ['v1', 'v2']) {
    const file = writeParquet(schema, rows, {
      compression: 'uncompressed',
      pageVersion,
      pageRowLimit: 2_048,
      columnEncodings: { float: 'alp', double: 'alp' },
    });
    const { metadata } = footerOf(file);
    for (const { meta_data: column } of metadata.row_groups[0].columns) {
      assert.ok(column.encodings.includes('ALP'));
      assert.ok(!column.encodings.includes('RLE_DICTIONARY'));
      assert.equal(column.encoding_stats.at(-1).page_type,
        pageVersion === 'v1' ? 'DATA_PAGE' : 'DATA_PAGE_V2');
    }
    assert.deepEqual(await readParquet(file), rows);
  }
  assert.throws(
    () => writeParquet([{ name: 'id', type: 'int' }], [{ id: 1 }], {
      columnEncodings: { id: 'alp' },
    }),
    /Invalid Parquet encoding/,
  );
});

test('reads multiple row groups in order with explicit budgets', async () => {
  const rows = Array.from({ length: 300 }, (_, id) => ({ id, label: 'row' }));
  const file = writeParquet(
    [{ name: 'id', type: 'int' }, { name: 'label', type: 'string' }], rows,
    { rowGroupSizeBytes: 100, pageSizeBytes: 64, pageRowLimit: 7 },
  );
  assert.ok(footerOf(file).metadata.row_groups.length > 1);
  const source = {
    size: file.byteLength,
    async read(offset, length) {
      return file.subarray(offset, offset + length);
    },
  };
  assert.deepEqual(await Array.fromAsync(streamParquet(source, {
    columns: ['id'],
    limit: 100,
    rowGroupConcurrency: 2,
    readLimits: { inFlightReadBytes: 65536, readAheadBufferBytes: 65536 },
  })), rows.slice(0, 100).map(({ id }) => ({ id })));
  assert.throws(() => streamParquet(source, { rowGroupConcurrency: 0 }), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});

test('rejects an oversized footer before requesting its remaining bytes', async () => {
  const file = writeParquet([{ name: 'id', type: 'int' }], [{ id: 1 }]);
  const { bytes, start, wire } = footerOf(file);
  wire.field_37 = Buffer.alloc(2 * 1024 * 1024, 17);
  const footer = compactStruct(wire);
  const trailer = Buffer.alloc(8);
  trailer.writeUInt32LE(footer.length);
  trailer.write('PAR1', 4);
  const expanded = Buffer.concat([bytes.subarray(0, start), footer, trailer]);
  const reads = [];
  const source = {
    size: expanded.length,
    async read(offset, length) {
      reads.push(length);
      const range = Buffer.alloc(length === 4096 ? 65536 : length)
        .subarray(0, length);
      range.set(expanded.subarray(offset, offset + length));
      return range;
    },
  };
  await assert.rejects(readParquet(source, {
    readLimits: { parquetFooterBytes: 4096 },
  }), { icebergCode: 'DATA_SIZE_LIMIT' });
  assert.ok(reads.every((length) => length <= 4104));
  await assert.rejects(readParquet(expanded, {
    readLimits: { parquetFooterBytes: 4096 },
  }), { icebergCode: 'DATA_SIZE_LIMIT' });

  const retained = await readParquetFooter(source, undefined, 4096);
  assert.equal(retained.suffix.buffer.byteLength, retained.suffix.byteLength);
  assert.deepEqual(await readParquet(source), [{ id: 1 }]);
});

test('preserves exact NaN payloads in ALP exception values', () => {
  const floats = new Float32Array(1029).map((_, index) => index / 8);
  const doubles = new Float64Array(1025).map((_, index) => index / 10);
  new Uint32Array(floats.buffer)[1025] = 0x7fc00055;
  new BigUint64Array(doubles.buffer)[1023] = 0x7ff8000000000055n;
  for (const [type, input] of [['FLOAT', floats], ['DOUBLE', doubles]]) {
    const encoded = encodeParquetAlp(input, type, 65536, 'reading');
    const decoded = readParquetAlp(encoded, input.length, type);
    assert.deepEqual(
      new Uint8Array(decoded.buffer),
      new Uint8Array(input.buffer),
    );
  }
});

function lzoFixture(payload) {
  const magic = Buffer.from('PAR1');
  const page = Buffer.concat([
    compactStruct({
      field_1: 0,
      field_2: 4,
      field_3: payload.length,
      field_4: crc32(payload) | 0,
      field_5: { field_1: 1, field_2: 0, field_3: 3, field_4: 3 },
    }),
    payload,
  ]);
  const offset = BigInt(magic.length);
  const size = BigInt(page.length);
  const column = {
    field_2: offset,
    field_3: {
      field_1: 1,
      field_2: [0],
      field_3: ['value'],
      field_4: 3,
      field_5: 1n,
      field_6: size,
      field_7: size,
      field_9: offset,
    },
  };
  const footer = compactStruct({
    field_1: 1,
    field_2: [
      { field_4: 'table', field_5: 1 },
      { field_1: 1, field_3: 0, field_4: 'value' },
    ],
    field_3: 1n,
    field_4: [{ field_1: [column], field_2: size, field_3: 1n }],
  });
  const length = Buffer.alloc(4);
  length.writeUInt32LE(footer.length);
  return Buffer.concat([magic, page, footer, length, magic]);
}

test('reads a Parquet LZO page and rejects a truncated payload', async () => {
  const payload = Buffer.from([21, 42, 0, 0, 0, 17, 0, 0]);
  assert.deepEqual(await readParquet(lzoFixture(payload)), [{ value: 42 }]);
  await assert.rejects(readParquet(lzoFixture(Buffer.from([18, 42]))), {
    icebergCode: 'CORRUPT_DATA',
  });
});
