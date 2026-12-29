import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  readParquet, readParquetLayout, streamParquet, streamParquetBatches,
  writeParquet, writeParquetStream,
} from 'parquet-typescript';
import { parquetThrift } from 'parquet-typescript/internal';

const schema = [
  { name: 'account', type: 'decimal(39,0)' },
  { name: 'amount', type: 'decimal(76,4)' },
];
const account = 10n ** 39n - 1n;
const whole = '9'.repeat(72);
const amounts = [
  '-' + whole + '.9999', '-0.0001', null, '0.0000', '0.0001',
  whole + '.9998', whole + '.9999', whole + '.9999',
];
const rows = amounts.map((amount, index) => ({
  account: account - BigInt(index), amount,
}));
const expected = rows.map(row => ({ ...row, account: String(row.account) }));

test('both writers preserve adjacent 39- and 76-digit decimals across pages', async () => {
  const options = {
    pageRowLimit: 2, bloomFilterColumns: ['account', 'amount'],
  };
  const stream = writeParquetStream(schema, rows, {
    ...options, batchRows: 3, pageVersion: 'v1',
  });
  for (const bytes of [
    writeParquet(schema, rows, options),
    Buffer.concat(await Array.fromAsync(stream)),
  ]) {
    const { metadata } = await readParquetLayout(bytes);
    const fields = metadata.schema.slice(1);
    assert.deepEqual(fields.map(f => f.type_length), [17, 32]);
    for (const field of fields) {
      assert.equal(field.type, 'FIXED_LEN_BYTE_ARRAY');
      assert.equal(field.converted_type, 'DECIMAL');
      assert.deepEqual(field.logical_type, {
        type: 'DECIMAL', precision: field.precision, scale: field.scale,
      });
    }
    assert.deepEqual(await readParquet(bytes), expected);
    const batches = await Array.fromAsync(streamParquetBatches(bytes, {
      batchRows: 2,
    }));
    assert.deepEqual(batches.flatMap(batch => batch.columns.amount), amounts);
    for (const [filter, ids] of [
      [{ column: 'account', op: 'eq', value: account - 4n }, [4]],
      [{ op: 'eq', value: whole + '.99980' }, [5]],
      [{ op: 'in', values: [amounts[0], '1e-4', amounts[7]] }, [0, 4, 6, 7]],
      [{ op: 'lt', value: 0n }, [0, 1]],
      [{ op: 'gt', value: amounts[5] }, [6, 7]],
    ]) {
      const selected = {
        columns: ['account'], filter: { column: 'amount', ...filter },
      };
      const matches = ids.map(i => ({ account: expected[i].account }));
      assert.deepEqual(await readParquet(bytes, selected), matches);
      assert.deepEqual(await Array.fromAsync(streamParquet(bytes, selected)),
        matches);
    }
  }
});

test('decimal scale can cover every digit, including inside lists', async () => {
  const smallest = '0.' + '0'.repeat(75) + '1';
  const values = [smallest, null, '-' + smallest];
  const bytes = writeParquet([{
    name: 'values', type: { type: 'list', element: 'decimal(76,76)' },
  }], [{ values: ['1e-76', null, '-1e-76'] }, { values: [] }]);
  assert.deepEqual(await readParquet(bytes), [{ values }, { values: [] }]);
});

test('both writers and filters enforce decimal precision and scale', async () => {
  for (const type of ['decimal(77,0)', 'decimal(76,77)']) {
    const fields = [{ name: 'amount', type }];
    const error = { icebergCode: 'INVALID_METADATA' };
    assert.throws(() => writeParquet(fields, []), error);
    const stream = writeParquetStream(fields, []);
    await assert.rejects(Array.fromAsync(stream), error);
  }
  const bytes = writeParquet(schema, rows);
  for (const value of ['1e72', '-1e72', '0.00001', 0.1]) {
    const error = { icebergCode: 'INVALID_ARGUMENT' };
    const input = [{ amount: value }];
    assert.throws(() => writeParquet(schema, input), error);
    const stream = writeParquetStream(schema, input);
    await assert.rejects(Array.fromAsync(stream), error);
    const filter = { column: 'amount', op: 'eq', value };
    await assert.rejects(readParquet(bytes, { filter }), error);
  }
});

function editField(input, edit) {
  const bytes = Buffer.from(input);
  const offset = bytes.length - 8 - bytes.readUInt32LE(bytes.length - 8);
  const footer = parquetThrift.readCompactStruct({
    view: new DataView(bytes.buffer, bytes.byteOffset, bytes.length), offset,
  });
  edit(footer.field_2[1]);
  const encoded = parquetThrift.compactStruct(footer);
  const trailer = Buffer.from(bytes.subarray(-8));
  trailer.writeUInt32LE(encoded.length);
  return Buffer.concat([bytes.subarray(0, offset), encoded, trailer]);
}

test('decimal metadata requires sufficient physical capacity even for empty files', async () => {
  for (const [type, precision] of [
    ['decimal(9,0)', 10], ['decimal(18,0)', 19],
    ['decimal(38,0)', 39], ['decimal(76,0)', 77],
  ]) {
    const bytes = writeParquet([{ name: 'x', type }], []);
    for (const legacy of [true, false]) {
      const invalid = editField(bytes, field => {
        field.field_8 = precision;
        if (legacy) {delete field.field_10;}
        else {field.field_10.field_5.field_2 = precision;}
      });
      await assert.rejects(readParquetLayout(invalid),
        { icebergCode: 'CORRUPT_DATA' });
    }
  }
});

test('legacy byte-array decimals use signed big-endian integers and default scale zero', async () => {
  const binary = writeParquet([{ name: 'x', type: 'binary' }],
    [[0x80], [0], [0, 0x80]].map(bytes => ({ x: Uint8Array.from(bytes) })));
  const bytes = editField(binary, field => {
    field.field_6 = 5; // ConvertedType.DECIMAL
    field.field_8 = 76;
  });
  assert.deepEqual(await readParquet(bytes),
    [{ x: '-128' }, { x: '0' }, { x: '128' }]);
});

test('readers can skip a valid decimal beyond the supported precision', async () => {
  const binary = writeParquet([
    { name: 'x', type: 'binary' }, { name: 'id', type: 'int' },
  ], [{ x: Uint8Array.of(1), id: 7 }]);
  const bytes = editField(binary, field => {
    field.field_6 = 5;
    field.field_8 = 77;
  });
  assert.deepEqual(await readParquet(bytes, { columns: ['id'] }), [{ id: 7 }]);
  await assert.rejects(readParquet(bytes),
    { icebergCode: 'UNSUPPORTED_FEATURE' });
});

test('invalid decimal scales fail while reading the footer', async () => {
  const binary = writeParquet([{ name: 'x', type: 'binary' }], []);
  for (const scale of [-1, 40, false]) {
    const bytes = editField(binary, field => {
      field.field_6 = 5;
      field.field_7 = scale;
      field.field_8 = 39;
    });
    await assert.rejects(readParquetLayout(bytes),
      { icebergCode: 'CORRUPT_DATA' });
  }
});
