import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import {
  readParquet, readParquetLayout, streamParquet, writeParquet,
} from 'parquet-typescript';
import { encodeParquet } from '../dist/parquet/write/index.js';
import { prepareFilter } from '../dist/public-filter.js';
import { writeSchema } from '../dist/public-schema.js';

function source(bytes) {
  return {
    size: bytes.length,
    reads: [],
    async read(start, length) {
      this.reads.push([start, length]);
      return bytes.subarray(start, start + length);
    },
  };
}

test('same-column OR checks each distinct membership target once', () => {
  const equal = value => ({ op: 'eq', column: 'key', value });
  const choices = Array.from({ length: 64 }, (_, i) => equal(i % 16));
  const filter = prepareFilter({ op: 'or', predicates: [
    ...choices.slice(0, 56),
    { op: 'or', predicates: [
      ...choices.slice(56), equal(0),
      { op: 'in', column: 'key', values: [0, 1, 2] },
    ] },
  ] });
  filter.bind(writeSchema([{ name: 'key', type: 'int' }]));
  let probes = 0;
  assert.equal(filter.pruning.mightMatch({
    recordCount: 100n,
    mightContain() {
      probes++;
      return false;
    },
  }), false);
  assert.equal(probes, 16);
});

test('OR preserves typed equality, validation and mixed-column fallback', async () => {
  const bytes = writeParquet([
    { name: 'id', type: 'int' }, { name: 'key', type: 'binary' },
  ], [null, 1, 2].map((value, id) => ({
    id, key: value === null ? null : Uint8Array.of(value),
  })));
  const eq = { op: 'eq', column: 'key', value: Uint8Array.of(1) };
  const options = other => ({
    columns: ['id'],
    filter: { op: 'or', predicates: [...Array(7).fill(eq), other] },
  });
  const values = [Uint8Array.of(1), Uint8Array.of(2)];
  const stream = streamParquet(bytes,
    options({ op: 'in', column: 'key', values }));
  values[1][0] = 9;
  assert.deepEqual(await Array.fromAsync(stream), [{ id: 1 }, { id: 2 }]);
  const byId = { op: 'eq', column: 'id', value: 0 };
  assert.deepEqual(await readParquet(bytes, options(byId)),
    [{ id: 0 }, { id: 1 }]);
  await assert.rejects(readParquet(bytes, options({ ...eq, value: 1 })), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});

test('IN preserves file order and limits matching rows across groups', async () => {
  const rows = Array.from({ length: 2000 }, (_, id) => ({
    id, key: id % 7 ? 9007199254740993n + BigInt(id) : null,
  }));
  const bytes = writeParquet([
    { name: 'id', type: 'int' }, { name: 'key', type: 'long' },
  ], rows, { rowGroupSizeBytes: 512, pageRowLimit: 23 });
  const values = [1933, 67, 1031, 51, 67, 1560].map(id => rows[id].key);
  const filter = { op: 'and', predicates: [
    { column: 'key', op: 'in', values },
    { column: 'id', op: 'gt', value: 60 },
  ] };
  const options = {
    filter, columns: ['id'], limit: 3n, rowGroupConcurrency: 3,
  };
  const expected = [{ id: 67 }, { id: 1031 }, { id: 1560 }];
  assert.deepEqual(await readParquet(bytes, options), expected);
  const stream = streamParquet(source(bytes), options);
  values.length = 0;
  assert.deepEqual(await Array.fromAsync(stream), expected);
  assert.deepEqual(await readParquet(bytes, options), []);
});

test('IN uses scalar equality for binary, decimal and unsigned values', async () => {
  const bytes = writeParquet([
    { name: 'id', type: 'int' },
    { name: 'key', type: 'binary' },
    { name: 'price', type: 'decimal(8,2)' },
  ], [1, 2, 3].map(id => ({
    id, key: Uint8Array.of(id), price: id + '.00',
  })));
  const key = Uint8Array.of(2);
  const stream = streamParquet(source(bytes), {
    columns: ['id'],
    filter: { op: 'and', predicates: [
      { column: 'price', op: 'in', values: ['10.00', '2.0', '3.00'] },
      { column: 'key', op: 'in', values: [key, Uint8Array.of(1)] },
    ] },
  });
  key[0] = 3;
  assert.deepEqual(await Array.fromAsync(stream), [{ id: 2 }]);
  const unsigned = await readFile(
    new URL('./fixtures/pyarrow-unsigned.parquet', import.meta.url),
  );
  assert.deepEqual(await readParquet(unsigned, {
    filter: { op: 'in', column: 'u64', values: [18446744073709551615n, 1n] },
    columns: ['u32'],
  }), [{ u32: 4294967295 }]);
});

test('decimal and UUID lookups normalize both literals and file values', async () => {
  const a = 'ba5eba11-90ab-4def-abcd-0123456789ab';
  const b = 'ebcd1234-abcd-4321-9876-0123456789ab';
  const bytes = writeParquet([
    { name: 'id', type: 'int' },
    { name: 'price', type: 'decimal(24,2)' },
    { name: 'key', type: 'uuid' },
  ], [
    { id: 0, price: '-0.00', key: a.toUpperCase() },
    { id: 1, price: null, key: null },
    { id: 2, price: '-12.30', key: b },
    { id: 3, price: '9007199254740993.01', key: a },
    { id: 4, price: '9007199254740993.02', key: b },
  ], { pageRowLimit: 2 });
  for (const [filter, ids] of [
    [{ column: 'price', op: 'eq', value: '-123e-1' }, [2]],
    [{ column: 'price', op: 'in',
      values: [0n, '-0', '09007199254740993.010'] }, [0, 3]],
    [{ column: 'key', op: 'eq', value: a.toUpperCase() }, [0, 3]],
    [{ column: 'key', op: 'in', values: [b.toUpperCase(), b] }, [2, 4]],
  ]) {
    const options = { filter, columns: ['id'] };
    const expected = ids.map(id => ({ id }));
    assert.deepEqual(await readParquet(bytes, options), expected);
    const stream = streamParquet(source(bytes), options);
    assert.deepEqual(await Array.fromAsync(stream), expected);
  }
});

test('distinguishes NaN from null and treats signed zeros as equal', async () => {
  const bytes = writeParquet([
    { name: 'id', type: 'int' }, { name: 'x', type: 'double' },
  ], [NaN, -0, 0, null, 2, NaN].map((x, id) => ({ id, x })), {
    pageRowLimit: 1,
  });
  for (const [condition, ids] of [
    [{ op: 'is-nan' }, [0, 5]],
    [{ op: 'not-nan' }, [1, 2, 3, 4]],
    [{ op: 'in', values: [0, -0] }, [1, 2]],
    [{ op: 'in', values: [] }, []],
  ]) {
    const filter = { ...condition, column: 'x' };
    assert.deepEqual(await readParquet(bytes, { filter, columns: ['id'] }),
      ids.map(id => ({ id })));
  }
});

test('rejects malformed or incompatible membership and NaN predicates', async () => {
  const bytes = writeParquet([{ name: 'id', type: 'int' }], [{ id: 1 }]);
  for (const values of [null, 'x', [NaN], [null], [[1]], [1, undefined]]) {
    const filter = { column: 'id', op: 'in', values };
    assert.throws(() => readParquet(bytes, { filter }), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
  for (const filter of [
    { column: 'id', op: 'in', values: [1, 'x'] },
    { column: 'id', op: 'is-nan' },
  ]) {
    await assert.rejects(readParquet(bytes, { filter }), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
});

test('a dictionary or Bloom miss skips payloads inside min/max bounds', async () => {
  const schema = writeSchema([
    { name: 'key', type: 'string' },
    { name: 'payload', type: 'binary' },
  ]);
  const rows = Array.from({ length: 500 }, (_, id) => ({
    key: id % 2 ? 'alpha' : 'zulu',
    payload: new Uint8Array(1024).fill(id),
  }));
  for (const bloom of [false, true]) {
    const bytes = encodeParquet(schema, rows, {
      'write.parquet.compression-codec': 'uncompressed',
      'write.parquet.bloom-filter-enabled.column.key': String(bloom),
      'write.parquet.bloom-filter-max-bytes': '1024',
    });
    const { metadata } = await readParquetLayout(bytes);
    const key = metadata.row_groups[0].columns[0].meta_data;
    const index = bloom ? key.bloom_filter_offset : key.dictionary_page_offset;
    assert.equal(typeof index, 'bigint');
    for (const condition of [
      { op: 'in', values: ['bravo', 'mike'] }, { op: 'eq', value: 'mike' },
    ]) {
      const file = source(bytes);
      const filter = { ...condition, column: 'key' };
      assert.deepEqual(await readParquet(file, { filter }), []);
      assert.ok(file.reads.some(([start]) => start === Number(index)));
      assert.ok(file.reads.every(([start]) =>
        start < Number(key.data_page_offset) ||
        start >= Number(key.data_page_offset + key.total_compressed_size)));
    }
    const hit = { op: 'in', column: 'key', values: ['bravo', 'alpha'] };
    const options = { columns: ['key'], filter: hit, limit: 2 };
    assert.deepEqual(await readParquet(bytes, options),
      [{ key: 'alpha' }, { key: 'alpha' }]);
  }
});

function equalities(column, values) {
  return {
    op: 'or',
    predicates: values.map(value => ({ column, op: 'eq', value })),
  };
}

test('large equality lists probe each distinct Bloom key once', () => {
  const values = [4, 1, 4, 0, 4, 1, 0, 4, 0];
  const plan = prepareFilter(equalities('id', values), ['id']);
  plan.bind(writeSchema([{ name: 'id', type: 'int' }]));
  const probes = [];
  assert.equal(plan.pruning.mightMatch({
    recordCount: 10n,
    mightContain(_id, _type, value) {
      probes.push(value);
      return false;
    },
  }), false);
  assert.deepEqual(probes.sort(), [0, 1, 4]);
});

test('large ORs preserve nulls, signed zero, projection and limits', async () => {
  const bytes = writeParquet([
    { name: 'id', type: 'int' }, { name: 'x', type: 'double' },
  ], [NaN, -0, null, 0, 7, 8, 10].map((x, id) => ({ id, x })), {
    pageRowLimit: 1,
  });
  const filter = equalities('x', [7, 0, 0, 2, 3, 4, 5, 8, 6, 9]);
  const options = { columns: ['id'], filter, limit: 3 };
  const expected = [{ id: 1 }, { id: 3 }, { id: 4 }];
  assert.deepEqual(await readParquet(bytes, options), expected);
  assert.deepEqual(await Array.fromAsync(streamParquet(source(bytes), options)),
    expected);
  for (const extra of [
    { column: 'x', op: 'is-null' },
    { column: 'id', op: 'eq', value: 2 },
  ]) {
    const mixed = { ...filter, predicates: [...filter.predicates, extra] };
    assert.deepEqual(await readParquet(bytes, { ...options, filter: mixed }),
      [{ id: 1 }, { id: 2 }, { id: 3 }]);
  }
});
