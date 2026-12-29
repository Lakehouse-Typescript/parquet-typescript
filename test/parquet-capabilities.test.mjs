import assert from 'node:assert/strict';
import { test } from 'node:test';
import { crc32 } from 'node:zlib';
import { readParquet, streamParquet, writeParquet } from 'parquet-typescript';
import {
  decodeParquetLzo, encodeLzoBlock, lzoBlock,
} from '../dist/compression/lzo.js';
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

test('uses integer delta encoding in DataPageV1', async () => {
  const schema = [
    { name: 'id', type: 'int', required: true },
    { name: 'sequence', type: 'long', required: true },
    { name: 'nullableId', type: 'int' },
  ];
  const rows = Array.from({ length: 100_000 }, (_, id) => ({
    id,
    sequence: BigInt(id) * 10n,
    nullableId: id % 17 === 0 ? null : id,
  }));
  const file = writeParquet(schema, rows, {
    compression: 'uncompressed',
    pageVersion: 'v1',
  });
  const { metadata } = footerOf(file);
  for (const { meta_data: column } of metadata.row_groups[0].columns) {
    assert.ok(column.encoding_stats.some(({
      page_type: pageType,
      encoding,
    }) => pageType === 'DATA_PAGE' && encoding === 'DELTA_BINARY_PACKED'));
  }
  assert.deepEqual(await readParquet(file), rows);
});

test('packs INT64 deltas across the 32-bit range boundary', async () => {
  const schema = [{ name: 'ts', type: 'long', required: true }];
  const rows = [{ ts: (1n << 63n) - 2n }];
  // Include signed wraparound, wide minima and a partial final miniblock.
  function block(minimum, span, count = 128) {
    for (let i = 0; i < count; i++) {
      const delta = minimum + (i % 2 ? span : 0n);
      rows.push({ ts: BigInt.asIntN(64, rows.at(-1).ts + delta) });
    }
  }
  block(99n, 2n);
  block((1n << 48n) - 2n, 0xffff_ffffn);
  block(-(1n << 50n), 0x1_0000_0000n);
  block(-0x8000_0001n, 7n, 37);
  for (const pageVersion of ['v1', 'v2']) {
    const file = writeParquet(schema, rows, {
      compression: 'uncompressed',
      columnEncodings: { ts: 'delta-binary-packed' },
      pageVersion,
    });
    assert.deepEqual(await readParquet(file), rows);
  }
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

test('filters individual rows when the writer omitted statistics', async () => {
  const file = writeParquet([
    { name: 'id', type: 'int' }, { name: 'kind', type: 'string' },
  ], [{ id: 1, kind: null }, { id: 2, kind: 'a' }, { id: 3, kind: 'b' }]);
  const { bytes, start, wire } = footerOf(file);
  // Remove the column index location and statistics for each column chunk.
  for (const chunk of wire.field_4[0].field_1) {
    delete chunk.field_6;
    delete chunk.field_7;
    delete chunk.field_3.field_12;
  }
  const footer = compactStruct(wire);
  const trailer = Buffer.alloc(8);
  trailer.writeUInt32LE(footer.length);
  trailer.write('PAR1', 4);
  const input = Buffer.concat([bytes.subarray(0, start), footer, trailer]);
  assert.deepEqual(await readParquet(input, {
    columns: ['id'],
    filter: { op: 'or', predicates: [
      { column: 'kind', op: 'is-null' },
      { column: 'kind', op: 'eq', value: 'b' },
    ] },
  }), [{ id: 1 }, { id: 3 }]);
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

function word(value) {
  const bytes = Buffer.alloc(4);
  bytes.writeUInt32BE(value);
  return bytes;
}

function framedBlock(chunks, blockLength = 4) {
  return Buffer.concat([
    word(blockLength),
    ...chunks.flatMap((chunk) => [word(chunk.length), chunk]),
  ]);
}

const corruptionCode = (error) =>
  ['CORRUPT_DATA', 'DATA_SIZE_LIMIT'].includes(error.icebergCode);

test('decodes empty, raw, and Hadoop framed Parquet LZO blocks', () => {
  const raw = Buffer.from([21, 42, 0, 0, 0, 17, 0, 0]);
  const expected = Buffer.from([42, 0, 0, 0]);
  assert.deepEqual(decodeParquetLzo(Buffer.alloc(0), 0), Buffer.alloc(0));
  assert.deepEqual(decodeParquetLzo(word(0), 0), Buffer.alloc(0));
  assert.deepEqual(decodeParquetLzo(raw, expected.length), expected);

  const framed = Buffer.concat([
    framedBlock([raw, raw], expected.length * 2),
    word(0),
  ]);
  assert.deepEqual(
    decodeParquetLzo(framed, expected.length * 2),
    Buffer.concat([expected, expected]),
  );

  const multiple = Buffer.concat([
    framedBlock([raw]),
    framedBlock([raw]),
    word(0),
  ]);
  assert.deepEqual(
    decodeParquetLzo(multiple, expected.length * 2),
    Buffer.concat([expected, expected]),
  );
});

test('rejects incomplete LZO markers and Hadoop frame headers', () => {
  assert.throws(
    () => lzoBlock(Buffer.alloc(0), 4),
    /Truncated LZO block/,
  );
  assert.throws(
    () => lzoBlock(Buffer.from([16, 1, 0, 0]), 4),
    /Invalid LZO end marker/,
  );
  assert.throws(
    () => decodeParquetLzo(Buffer.from([1, 0, 0, 0]), 4),
    corruptionCode,
  );
  assert.throws(
    () => decodeParquetLzo(framedBlock([Buffer.from([21, 42])]), 4),
    corruptionCode,
  );
  assert.throws(
    () => lzoBlock(Buffer.from([20, 97, 98, 99]), 2),
    { icebergCode: 'DATA_SIZE_LIMIT' },
  );
});

test('covers LZO match states and Hadoop frame boundaries', () => {
  assert.deepEqual(
    lzoBlock(Buffer.from([18, 97, 0, 0, 17, 0, 0]), 3),
    Buffer.from('aaa'),
  );

  const literalHeader = Buffer.from([0, ...Array(8).fill(0), 1]);
  const literals = Buffer.alloc(2059, 97);
  const match = Buffer.from([0, 0, 17, 0, 0]);
  const longMatch = lzoBlock(
    Buffer.concat([literalHeader, literals, match]),
    2062,
  );
  assert.equal(longMatch.length, 2062);

  const raw = Buffer.from([21, 42, 0, 0, 0, 17, 0, 0]);
  const truncatedHeader = Buffer.concat([
    word(4), word(2), Buffer.from([21, 42, 0, 1]),
  ]);
  const emptyChunk = framedBlock([Buffer.alloc(0)]);
  const oversizedChunk = Buffer.concat([
    word(4), word(3), Buffer.from([21, 42]),
  ]);
  const oversizedBlock = framedBlock([raw], 8);
  const wrongDecodedLength = framedBlock([raw]);
  for (const [frame, length] of [
    [truncatedHeader, 4],
    [emptyChunk, 4],
    [oversizedChunk, 4],
    [oversizedBlock, 4],
    [wrongDecodedLength, 5],
  ]) {
    assert.throws(() => decodeParquetLzo(frame, length), corruptionCode);
  }
  assert.throws(
    () => decodeParquetLzo(Buffer.from([17, 0, 0]), 1),
    /decoded fewer than 1 bytes/,
  );
});

test('encodes LZO1X literals, matches, and trailing bytes', () => {
  assert.deepEqual([...encodeLzoBlock(Buffer.from('abcdabcd!'))], [
    21, 97, 98, 99, 100, 34, 13, 0, 33, 17, 0, 0,
  ]);
  for (const length of [0, 1, 2, 3, 4, 18, 19, 238, 239, 273, 274, 65536]) {
    const input = Buffer.alloc(length);
    for (let i = 0; i < length; i++) {
      input[i] = i % 251;
    }
    for (const suffix of ['', 'a', 'ab', 'abc', 'abcd', 'xyz'.repeat(99)]) {
      const data = Buffer.concat([input, input, Buffer.from(suffix)]);
      const encoded = encodeLzoBlock(data);
      assert.deepEqual(decodeParquetLzo(encoded, data.length), data);
      if (length === 65536) {
        assert.ok(encoded.length < data.length / 10);
      }
    }
  }
});
