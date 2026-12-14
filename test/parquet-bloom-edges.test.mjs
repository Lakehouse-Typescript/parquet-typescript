import assert from 'node:assert/strict';
import { test } from 'node:test';
import { compactStruct } from '../dist/parquet/thrift.js';
import { parquetGcmModuleOverhead } from '../dist/parquet/format.js';
import {
  parquetBloomProbe,
  parquetBloomValue,
  plaintextParquetBloomModules,
  readParquetBloom,
} from '../dist/parquet/read/bloom.js';

function bloomHeader(size) {
  return Buffer.from(compactStruct({
    field_1: size,
    field_2: { field_1: {} },
    field_3: { field_1: {} },
    field_4: { field_1: {} },
  }));
}

function rangeFile(bytes) {
  return {
    size: bytes.length,
    async read(offset, length) {
      return Buffer.from(bytes.subarray(offset, offset + length));
    },
  };
}

function bloomFile(size = 512, withLength = true) {
  const header = bloomHeader(size);
  const bitset = Buffer.alloc(size);
  for (let index = 0; index < size; index++) {
    bitset[index] = index % 251;
  }
  const bytes = Buffer.concat([
    Buffer.from('PAR1'), header, bitset, Buffer.alloc(32),
  ]);
  const footerOffset = 4 + header.length + bitset.length;
  const column = {
    bloom_filter_offset: 4n,
    ...(withLength && { bloom_filter_length: header.length + size }),
  };
  return { bytes, column, footerOffset, header, bitset };
}

test('covers optional bloom ranges and physical paths', async () => {
  const offsetOnly = bloomFile(64, false);
  assert.deepEqual(
    plaintextParquetBloomModules(
      offsetOnly.bytes, offsetOnly.column, offsetOnly.footerOffset,
    ).bitset,
    offsetOnly.bitset,
  );
  assert.equal(
    plaintextParquetBloomModules(
      offsetOnly.bytes,
      { ...offsetOnly.column, bloom_filter_offset: 3n },
      offsetOnly.footerOffset,
    ),
    undefined,
  );
  assert.equal(
    plaintextParquetBloomModules(
      offsetOnly.bytes,
      {
        ...offsetOnly.column,
        bloom_filter_length: offsetOnly.header.length + 63,
      },
      offsetOnly.footerOffset,
    ),
    undefined,
  );

  const truncated = Buffer.concat([
    Buffer.from('PAR1'), Buffer.from([0x8f]), Buffer.alloc(4),
  ]);
  assert.equal(
    plaintextParquetBloomModules(
      truncated,
      { bloom_filter_offset: 4n },
      5,
    ),
    undefined,
  );

  const shortEncrypted = rangeFile(Buffer.from('PAR1\0'));
  assert.equal(
    await readParquetBloom(
      shortEncrypted, { bloom_filter_offset: 4n }, 5, () => Buffer.alloc(0),
    ),
    undefined,
  );
  const shortHeader = rangeFile(Buffer.concat([
    Buffer.from('PAR1'), Buffer.alloc(64),
  ]));
  assert.equal(
    await readParquetBloom(
      shortHeader,
      { bloom_filter_offset: 4n, bloom_filter_length: 32 },
      36,
      () => Buffer.alloc(0),
    ),
    undefined,
  );

  const mismatched = bloomFile(64, false);
  assert.equal(
    await readParquetBloom(
      rangeFile(Buffer.concat([mismatched.bytes, Buffer.alloc(64)])),
      {
        ...mismatched.column,
        bloom_filter_length: mismatched.header.length + 65,
      },
      4 + mismatched.header.length + 65,
    ),
    undefined,
  );

  const size = 64;
  const header = bloomHeader(size);
  const headerModuleLength = header.length + parquetGcmModuleOverhead;
  const headerEnvelope = Buffer.alloc(headerModuleLength);
  headerEnvelope.writeUInt32LE(headerModuleLength - 4, 0);
  const moduleLength = headerModuleLength + size + parquetGcmModuleOverhead;
  const encryptedFile = rangeFile(Buffer.concat([
    Buffer.from('PAR1'), headerEnvelope,
    Buffer.alloc(size + parquetGcmModuleOverhead),
  ]));
  assert.equal(
    await readParquetBloom(
      encryptedFile,
      { bloom_filter_offset: 4n, bloom_filter_length: moduleLength },
      4 + moduleLength,
      (input, isHeader) => isHeader
        ? Buffer.concat([header, Buffer.alloc(parquetGcmModuleOverhead)])
        : Buffer.alloc(size - 1),
    ),
    undefined,
  );

  assert.throws(
    () => parquetBloomValue({ name: 'ratio', type: 'FLOAT' }, true),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.deepEqual(
    parquetBloomValue({ name: 'flag', type: 'BOOLEAN' }, false),
    Buffer.of(0),
  );
  assert.deepEqual(
    parquetBloomValue(
      { name: 'payload', type: 'BYTE_ARRAY' }, Uint8Array.of(1),
    ),
    Buffer.of(1),
  );

  const legacyMillis = parquetBloomProbe({
    name: 'created', type: 'INT64', converted_type: 'TIMESTAMP_MILLIS',
  }, 'timestamp');
  assert.deepEqual(legacyMillis('timestamp', 1_234_000n), [
    parquetBloomValue({ name: 'created', type: 'INT64' }, 1_234n),
  ]);
  assert.equal(
    parquetBloomProbe({ name: 'created', type: 'INT64' }, 'timestamp')(
      'timestamp', 1n,
    ),
    undefined,
  );
  assert.equal(parquetBloomProbe({
    name: 'created',
    type: 'INT64',
    logical_type: { type: 'TIMESTAMP', unit: 'NANOS' },
  }, 'timestamp')('timestamp', 1n), undefined);
  const legacyMicrosNs = parquetBloomProbe({
    name: 'created', type: 'INT64', converted_type: 'TIMESTAMP_MICROS',
  }, 'timestamp_ns');
  assert.deepEqual(legacyMicrosNs('timestamp_ns', 42_000n), [
    parquetBloomValue({ name: 'created', type: 'INT64' }, 42n),
  ]);

  assert.deepEqual(
    parquetBloomProbe({ name: 'count', type: 'INT64' }, 'long')('long', 4n),
    [parquetBloomValue({ name: 'count', type: 'INT64' }, 4n)],
  );
  assert.deepEqual(
    parquetBloomProbe({ name: 'time', type: 'INT64' }, 'time')('time', 4n),
    [parquetBloomValue({ name: 'time', type: 'INT64' }, 4n)],
  );
  assert.equal(
    parquetBloomProbe({ name: 'count', type: 'INT32' }, 'boolean'),
    undefined,
  );
  assert.equal(
    parquetBloomProbe({ name: 'ratio', type: 'DOUBLE' }, 'float'),
    undefined,
  );
  assert.deepEqual(
    parquetBloomProbe({ name: 'ratio', type: 'FLOAT' }, 'float')('float', 1.5),
    [parquetBloomValue({ name: 'ratio', type: 'FLOAT' }, 1.5)],
  );
  assert.equal(
    parquetBloomProbe({ name: 'flag', type: 'BOOLEAN' }, 'string'),
    undefined,
  );
  const stringProbe = parquetBloomProbe({
    name: 'label', type: 'BYTE_ARRAY',
  }, 'string');
  assert.deepEqual(stringProbe('string', 'iceberg'), [Buffer.from('iceberg')]);
  assert.equal(parquetBloomProbe({
    name: 'label',
    type: 'FIXED_LEN_BYTE_ARRAY',
    type_length: 4,
  }, 'string')('string', 'iceberg'), undefined);
});
