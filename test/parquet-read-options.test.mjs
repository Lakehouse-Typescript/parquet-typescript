import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import {
  readParquet, readParquetLayout, streamParquet, writeParquet,
} from 'parquet-typescript';

function ranges(bytes, onRead) {
  return {
    size: bytes.length,
    async read(offset, length) {
      onRead?.(offset, length);
      return bytes.subarray(offset, offset + length);
    },
  };
}

test('rejects malformed filters instead of returning unfiltered rows', async () => {
  const bytes = writeParquet([{ name: 'id', type: 'int' }], [{ id: 1 }]);
  const cyclic = { op: 'and', predicates: [] };
  cyclic.predicates.push(cyclic);
  for (const filter of [
    { id: 2 }, null, false, {}, cyclic,
    { op: 'gt', column: 'id' },
    { op: 'eq', column: 'id', value: null },
    { op: 'in', column: 'id', value: [1] },
    { op: 'lt', column: 'id', value: 5, or: [] },
    { op: 'is-null', column: 'id', value: false },
    { op: 'or', predicates: [] },
    { op: 'and', predicates: [{ op: 'or' }] },
  ]) {
    const invalid = { icebergCode: 'INVALID_ARGUMENT' };
    assert.throws(() => readParquet(bytes, { filter }), invalid);
    assert.throws(() => streamParquet(ranges(bytes), { filter }), invalid);
  }
  assert.throws(() => readParquet(bytes, { filters: [] }),
    /Unsupported Parquet read option: filters/);
  assert.deepEqual(await readParquet(bytes), [{ id: 1 }]);
});

test('checks every filter column and literal against the stored schema', async () => {
  const bytes = writeParquet([
    { name: 'id', type: 'long' },
    { name: 'tags', type: { type: 'list', element: 'string' } },
  ], [{ id: 1n, tags: ['first'] }]);
  for (const filter of [
    { op: 'eq', column: 'id', value: '1' },
    { op: 'gt', column: 'id', value: Number.MAX_SAFE_INTEGER + 1 },
    { op: 'eq', column: 'tags', value: 'first' },
    { op: 'or', predicates: [
      { op: 'eq', column: 'id', value: 1n },
      { op: 'not-null', column: 'absent' },
    ] },
  ]) {
    const invalid = { icebergCode: 'INVALID_ARGUMENT' };
    await assert.rejects(readParquet(bytes, { filter }), invalid);
    const stream = streamParquet(ranges(bytes), { filter });
    await assert.rejects(Array.fromAsync(stream), invalid);
  }
});

test('filters across row groups before projection and limit in file order', async () => {
  const rows = Array.from({ length: 450 }, (_, i) => ({
    id: 9007199254740993n + BigInt(i),
    kind: i % 7 === 0 ? null : String(i % 3),
    detail: { n: i },
  }));
  const bytes = writeParquet([
    { name: 'id', type: 'long', required: true },
    { name: 'kind', type: 'string' },
    { name: 'detail', type: {
      type: 'struct', fields: [{ name: 'n', type: 'int' }],
    } },
  ], rows, { rowGroupSizeBytes: 256, pageRowLimit: 9 });
  assert.ok((await readParquetLayout(bytes)).metadata.row_groups.length > 2);
  const start = rows[274].id;
  const filter = { op: 'and', predicates: [
    { column: 'id', op: 'gte', value: start },
    { op: 'or', predicates: [
      { column: 'kind', op: 'eq', value: '2' },
      { column: 'kind', op: 'is-null' },
    ] },
  ] };
  const matches = rows.filter(row => row.id >= start &&
    (row.kind === '2' || row.kind === null));
  const options = {
    filter, columns: ['detail'], limit: 31n, rowGroupConcurrency: 3,
    readLimits: { inFlightReadBytes: 65536, readAheadBufferBytes: 65536 },
  };
  const expected = matches.slice(0, 31).map(({ detail }) => ({ detail }));
  assert.deepEqual(await readParquet(bytes, options), expected);
  assert.deepEqual(await Array.fromAsync(streamParquet(ranges(bytes), options)),
    expected);
  assert.deepEqual(await readParquet(bytes, { filter }), matches);
  assert.deepEqual(await readParquet(bytes, {
    filter, columns: [], limit: 2,
  }), [{}, {}]);
});

test('prunes rejected row groups without fetching their payloads', async () => {
  const rows = Array.from({ length: 100 }, (_, id) => ({
    id, payload: new Uint8Array(16384).fill(id),
  }));
  const bytes = writeParquet([
    { name: 'id', type: 'int', required: true },
    { name: 'payload', type: 'binary', required: true },
  ], rows, { compression: 'uncompressed', rowGroupSizeBytes: 131072 });
  const { metadata } = await readParquetLayout(bytes);
  assert.ok(metadata.row_groups.length > 5);
  let fetched = 0;
  const source = ranges(bytes, (_, length) => { fetched += length; });
  const filter = { column: 'id', op: 'eq', value: 76 };
  const matches = await readParquet(source, { filter, limit: 1 });
  assert.equal(matches.length, 1);
  assert.equal(matches[0].id, 76);
  assert.equal(matches[0].payload[0], 76);
  assert.ok(fetched < bytes.length / 4, 'read ' + fetched + ' bytes');

  const footer = bytes.length - metadata.metadata_length - 8;
  const onlyFooter = ranges(bytes, (start, length) => {
    assert.ok(start + length <= 4 || start >= footer);
  });
  assert.deepEqual(await readParquet(onlyFooter, {
    filter: { column: 'id', op: 'gte', value: 100 },
  }), []);
});

test('respects zero limit, cancellation and read budgets on filtered scans', async () => {
  const bytes = writeParquet([{ name: 'id', type: 'int' }],
    [{ id: 1 }, { id: 2 }]);
  const filter = { column: 'id', op: 'not-null' };
  const file = ranges(bytes, () => assert.fail('unexpected read'));
  assert.deepEqual(await readParquet(file, { filter, limit: 0 }), []);
  await assert.rejects(readParquet(file, {
    filter, signal: AbortSignal.abort(),
  }), { name: 'AbortError' });
  await assert.rejects(readParquet(bytes, {
    filter, readLimits: { parquetFooterBytes: 1 },
  }), { icebergCode: 'DATA_SIZE_LIMIT' });
  const controller = new AbortController();
  const stream = streamParquet(ranges(bytes), {
    filter, signal: controller.signal,
  });
  assert.deepEqual((await stream.next()).value, { id: 1 });
  controller.abort();
  await assert.rejects(stream.next(), { name: 'AbortError' });
});

test('filters DuckDB and PyArrow files without field IDs or signed casts', async () => {
  const fixture = name =>
    readFile(new URL('./fixtures/' + name, import.meta.url));
  const duck = await fixture('duckdb-padded-runs.parquet');
  const rows = await readParquet(duck);
  const filter = { op: 'neq', column: 'label', value: 'odd' };
  assert.deepEqual(await readParquet(duck, { filter, columns: ['value'] }),
    rows.filter(row => row.label === 'even').map(({ value }) => ({ value })));
  const arrow = await fixture('pyarrow-unsigned.parquet');
  assert.deepEqual(await readParquet(arrow, {
    filter: { op: 'and', predicates: [
      { column: 'u32', op: 'gt', value: 2147483647 },
      { column: 'u64', op: 'eq', value: 18446744073709551615n },
    ] },
  }), [{ u32: 4294967295, u64: 18446744073709551615n }]);
});

test('cancels the next in-flight group once enough matches arrive', async () => {
  const bytes = writeParquet([
    { name: 'id', type: 'int' }, { name: 'label', type: 'string' },
  ], Array.from({ length: 16 }, (_, id) => ({ id, label: 'row' })), {
    rowGroupSizeBytes: 100, pageSizeBytes: 64, pageRowLimit: 7,
  });
  const { metadata } = await readParquetLayout(bytes);
  const second = metadata.row_groups[1].columns[0].meta_data;
  let cancelled = false;
  const file = {
    size: bytes.length,
    async read(offset, length, signal) {
      if (offset === Number(second.data_page_offset)) {
        await new Promise(resolve => {
          const timeout = setTimeout(resolve, 2000);
          signal.addEventListener('abort', () => {
            cancelled = true;
            clearTimeout(timeout);
            resolve();
          }, { once: true });
        });
      }
      return bytes.subarray(offset, offset + length);
    },
  };
  const rows = await readParquet(file, {
    filter: { column: 'id', op: 'gte', value: 0 },
    limit: 1, rowGroupConcurrency: 2,
  });
  assert.deepEqual(rows, [{ id: 0, label: 'row' }]);
  assert.equal(cancelled, true);
});

test('reads selected pages within one large row group', async () => {
  const rows = Array.from({ length: 2048 }, (_, id) => ({
    id, payload: new Uint8Array(1024).fill(id % 256),
  }));
  const bytes = writeParquet([
    { name: 'id', type: 'int', required: true },
    { name: 'payload', type: 'binary', required: true },
  ], rows, {
    compression: 'uncompressed', pageRowLimit: 128,
    columnEncodings: { payload: 'plain' },
  });
  const { metadata } = await readParquetLayout(bytes);
  assert.equal(metadata.row_groups.length, 1);
  let fetched = 0;
  const file = ranges(bytes, (_, length) => { fetched += length; });
  const result = await Array.fromAsync(streamParquet(file, {
    columns: ['payload'],
    filter: { column: 'id', op: 'eq', value: 1764 },
  }));
  assert.equal(result.length, 1);
  assert.deepEqual(Object.keys(result[0]), ['payload']);
  assert.equal(result[0].payload[0], 1764 % 256);
  assert.ok(fetched < bytes.length / 4, 'read ' + fetched + ' bytes');
});

test('compares decimals, UTF-8, NaN and signed zero consistently', async () => {
  const rows = [
    { price: '10.00', text: '🚀', value: -0 },
    { price: '2.00', text: '\ue000', value: 0 },
    { price: '-0.50', text: 'h', value: NaN },
    { price: null, text: null, value: null },
  ];
  const bytes = writeParquet([
    { name: 'price', type: 'decimal(8,2)' },
    { name: 'text', type: 'string' },
    { name: 'value', type: 'double' },
  ], rows, { pageRowLimit: 1 });
  for (const [column, op, value, expected] of [
    ['price', 'gt', '2.0', ['10.00']],
    ['price', 'lte', '2.0', ['2.00', '-0.50']],
    ['text', 'lt', '🚀', ['2.00', '-0.50']],
    ['value', 'eq', 0, ['10.00', '2.00']],
    ['value', 'neq', 0, []],
  ]) {
    const result = await readParquet(bytes, {
      filter: { column, op, value }, columns: ['price'],
    });
    assert.deepEqual(result.map(row => row.price), expected);
  }
});
