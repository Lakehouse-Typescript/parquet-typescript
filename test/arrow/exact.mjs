import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decimal,
  field,
  timestamp,
  tableFromIPC,
  tableToIPC,
} from 'arrow-typescript';
import { parquetThrift } from 'parquet-typescript/internal';
import {
  writeGeoParquetRows,
  readParquetLayout,
  readParquet,
} from 'parquet-typescript';
import { fromGeoParquet, toGeoParquet } from 'parquet-typescript/arrow';
import { geometryTable, geometryRows } from 'arrow-typescript/geo';

const point = { type: 'Point', coordinates: [13.405, 52.52] };
const fields = [
  field('amount', decimal(26, 4)),
  field('observed', timestamp('us', 'UTC')),
];
const rows = [
  { amount: -(10n ** 26n) + 1n, observed: -1n, geometry: point },
  { amount: null, observed: null, geometry: null },
  { amount: 0n, observed: 0n, geometry: point },
  { amount: -1n, observed: 1n, geometry: null },
  {
    amount: 9007199254740993n,
    observed: 9007199254740993n,
    geometry: point,
  },
  { amount: 10n ** 26n - 1n, observed: (1n << 63n) - 1n, geometry: null },
];

test('decimal and UTC microseconds retain their native annotations, scale, signs and nulls', async () => {
  const batch = geometryTable(rows, { fields, encoding: 'point' });
  const bytes = toGeoParquet(tableFromIPC(tableToIPC(batch, 'file')), {
    rowGroupSize: 2,
  });
  const { metadata } = await readParquetLayout(bytes);
  assert.equal(metadata.row_groups.length, 3);
  const [, amount, observed] = metadata.schema;
  assert.deepEqual(amount.logical_type, {
    type: 'DECIMAL',
    precision: 26,
    scale: 4,
  });
  assert.equal(amount.converted_type, 'DECIMAL');
  assert.equal(amount.type, 'FIXED_LEN_BYTE_ARRAY');
  assert.equal(amount.type_length, 11);
  assert.equal(observed.converted_type, 'TIMESTAMP_MICROS');
  assert.deepEqual(observed.logical_type, {
    type: 'TIMESTAMP',
    unit: 'MICROS',
    isAdjustedToUTC: true,
  });
  const native = await readParquet(bytes, {
    columns: ['amount', 'observed'],
  });
  assert.equal(native[0].amount, '-9999999999999999999999.9999');
  assert.equal(native[0].observed, -1n);
  assert.equal(native[3].amount, '-0.0001');
  assert.equal(native[4].amount, '900719925474.0993');
  for (const encoding of ['point', 'wkb']) {
    const result = await fromGeoParquet(bytes, { encoding });
    assert.deepEqual(result.schema.fields.slice(0, 2), fields);
    assert.deepEqual(geometryRows(tableFromIPC(tableToIPC(result))), rows);
  }
  const selected = await fromGeoParquet(bytes, {
    columns: ['amount'],
    filter: { column: 'observed', op: 'lt', value: 0n },
  });
  assert.deepEqual(geometryRows(selected), [
    { amount: rows[0].amount, geometry: point },
  ]);
  const last = await fromGeoParquet(bytes, {
    columns: ['observed'],
    filter: { column: 'amount', op: 'gt', value: '900719925474.0992' },
    limit: 1,
  });
  assert.deepEqual(geometryRows(last), [
    { observed: rows[4].observed, geometry: point },
  ]);
});

test('int32, int64 and fixed-width decimals keep signed extremes with empty and required fields', async () => {
  for (const [precision, kind] of [
    [1, 'INT32'],
    [9, 'INT32'],
    [10, 'INT64'],
    [18, 'INT64'],
    [19, 'FIXED_LEN_BYTE_ARRAY'],
    [38, 'FIXED_LEN_BYTE_ARRAY'],
    [39, 'FIXED_LEN_BYTE_ARRAY'],
    [76, 'FIXED_LEN_BYTE_ARRAY'],
  ]) {
    const max = 10n ** BigInt(precision) - 1n;
    const width = precision > 38 ? 256 : 128;
    const fields = [
      field('whole', decimal(precision, 0, width), false),
      field('fraction', decimal(precision, precision, width), false),
    ];
    const values = [0n, -max, max, 1n, -1n, max].map((n) => ({
      whole: n,
      fraction: n,
      geometry: null,
    }));
    for (const rows of [values, []]) {
      const bytes = toGeoParquet(geometryTable(rows, { fields }), {
        compression: 'uncompressed',
      });
      const { metadata } = await readParquetLayout(bytes);
      assert.equal(metadata.schema[1].type, kind);
      const result = await fromGeoParquet(bytes);
      assert.deepEqual(result.schema.fields.slice(0, 2), fields);
      assert.deepEqual(geometryRows(result), rows);
    }
  }
});

test('local timestamps remain local, UTC instants remain UTC and all-null groups keep units', async () => {
  const fields = ['us', 'ns'].flatMap((unit) => [
    field('utc_' + unit, timestamp(unit, 'UTC')),
    field('local_' + unit, timestamp(unit)),
  ]);
  const rows = [null, -(1n << 63n), -1n, 0n, 1n, (1n << 63n) - 1n].map(
    (value) => ({
      utc_us: value,
      local_us: value,
      utc_ns: value,
      local_ns: value,
      geometry: null,
    }),
  );
  const result = await fromGeoParquet(
    toGeoParquet(geometryTable(rows, { fields }), { rowGroupSize: 1 }),
  );
  assert.deepEqual(result.schema.fields.slice(0, 4), fields);
  assert.deepEqual(geometryRows(result), rows);
});

test('unsupported Arrow decimal scales and precisions are caught before writing', () => {
  for (const type of [
    decimal(9, -1),
    decimal(9, 10),
    decimal(76, -1, 256),
  ]) {
    const table = geometryTable([], { fields: [field('value', type)] });
    assert.throws(() => toGeoParquet(table), /precision/);
  }
});

// Write actual data pages, then vary only the footer annotations. Native
// writers emit both DECIMAL annotations and refuse incompatible schemas.
function fixture(attr, value) {
  let type = 'long';
  let physical = value;
  if (attr.type === 'INT32') {
    type = 'int';
    physical = Number(value);
  } else if (attr.type === 'FIXED_LEN_BYTE_ARRAY') {
    type = 'fixed[' + attr.type_length + ']';
    physical = new Uint8Array(attr.type_length);
  }
  const bytes = Buffer.from(
    writeGeoParquetRows([{ value: physical, geometry: null }], {
      schema: [{ name: 'value', type }],
    }),
  );
  const offset = bytes.length - 8 - bytes.readUInt32LE(bytes.length - 8);
  const footer = parquetThrift.readCompactStruct({
    view: new DataView(bytes.buffer, bytes.byteOffset, bytes.length),
    offset,
  });
  const field = footer.field_2[1];
  if (attr.converted_type) {
    field.field_6 = { TIMESTAMP_MILLIS: 9, TIMESTAMP_MICROS: 10, DECIMAL: 5 }[attr.converted_type];
  }
  if (attr.scale !== undefined) {
    field.field_7 = attr.scale;
  }
  if (attr.precision !== undefined) {
    field.field_8 = attr.precision;
  }
  const logical = attr.logical_type;
  if (logical?.type === 'DECIMAL') {
    field.field_10 = {
      field_5: { field_1: logical.scale, field_2: logical.precision },
    };
  } else if (logical?.type === 'TIMESTAMP') {
    field.field_10 = {
      field_8: {
        field_1: logical.isAdjustedToUTC,
        field_2: logical.unit === 'MILLIS' ? { field_1: {} } : { field_2: {} },
      },
    };
  }
  const encoded = parquetThrift.compactStruct(footer);
  const trailer = Buffer.from(bytes.subarray(-8));
  trailer.writeUInt32LE(encoded.length);
  return Buffer.concat([bytes.subarray(0, offset), encoded, trailer]);
}

test('legacy converted types and modern logical types can each stand alone', async () => {
  for (const [attribute, type, value] of [
    [
      { type: 'INT64', converted_type: 'TIMESTAMP_MICROS' },
      timestamp('us', 'UTC'),
      -3n,
    ],
    [
      {
        type: 'INT64',
        logical_type: {
          type: 'TIMESTAMP',
          isAdjustedToUTC: false,
          unit: 'MICROS',
        },
      },
      timestamp('us'),
      -5n,
    ],
    [
      { type: 'INT64', converted_type: 'DECIMAL', precision: 18, scale: 3 },
      decimal(18, 3),
      9007199254740993n,
    ],
    [
      {
        type: 'INT64',
        logical_type: { type: 'DECIMAL', precision: 16, scale: 9 },
      },
      decimal(16, 9),
      -7n,
    ],
  ]) {
    const table = await fromGeoParquet(fixture(attribute, value));
    assert.deepEqual(table.schema.fields[0], field('value', type));
    assert.equal(geometryRows(table)[0].value, value);
  }
});

test('incompatible decimal physical and logical metadata fails before row decoding', async () => {
  for (const attribute of [
    { type: 'INT32', converted_type: 'DECIMAL', precision: 10, scale: 2 },
    {
      type: 'INT64',
      converted_type: 'DECIMAL',
      precision: 18,
      scale: 3,
      logical_type: { type: 'DECIMAL', precision: 18, scale: 2 },
    },
    {
      type: 'FIXED_LEN_BYTE_ARRAY',
      type_length: 10,
      converted_type: 'DECIMAL',
      precision: 26,
      scale: 4,
    },
  ]) {
    await assert.rejects(
      fromGeoParquet(fixture(attribute, 1n)),
      /DECIMAL|decimal/,
    );
  }
});

test('second and millisecond attributes convert exactly and preserve instants', async () => {
  const fields = [
    field('instant', timestamp('ms', 'Europe/Berlin')),
    field('wall', timestamp('s')),
  ];
  const rows = [
    { instant: -1234n, wall: 2n, geometry: point },
    { instant: null, wall: null, geometry: null },
  ];
  const source = geometryTable(rows, { fields });
  const result = await fromGeoParquet(toGeoParquet(source));
  assert.deepEqual(result.schema.fields.slice(0, 2), [
    field('instant', timestamp('us', 'UTC')),
    field('wall', timestamp('us')),
  ]);
  assert.deepEqual(geometryRows(result), [
    { instant: -1234000n, wall: 2000000n, geometry: point },
    rows[1],
  ]);
  assert.deepEqual(geometryRows(source), rows);
  for (const wall of [1n << 62n, -(1n << 62n)]) {
    const table = geometryTable([{ instant: null, wall, geometry: point }], { fields });
    assert.throws(() => toGeoParquet(table), /Timestamp overflow in wall/);
  }
});

test('legacy and logical millisecond annotations match the core microsecond reader', async () => {
  for (const [annotation, zone] of [
    [{ converted_type: 'TIMESTAMP_MILLIS' }, 'UTC'],
    [{ logical_type: { type: 'TIMESTAMP', unit: 'MILLIS', isAdjustedToUTC: false } }, undefined],
  ]) {
    const table = await fromGeoParquet(fixture({ type: 'INT64', ...annotation }, -3n));
    assert.deepEqual(table.schema.fields[0], field('value', timestamp('us', zone)));
    assert.equal(geometryRows(table)[0].value, -3000n);
  }
});
