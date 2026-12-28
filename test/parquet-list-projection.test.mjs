import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import {
  readParquet, readParquetLayout, streamParquet, streamParquetBatches,
  writeParquet,
} from 'parquet-typescript';
import { parquetThrift } from 'parquet-typescript/internal';

const fixture = new URL('./fixtures/pyarrow-list-records.parquet',
  import.meta.url);

// A projection must skip unselected chunks even when ranges are adjacent.
async function projectedSource(bytes, allowed) {
  const { metadata } = await readParquetLayout(bytes);
  const skipped = metadata.row_groups.flatMap(group => group.columns)
    .map(chunk => chunk.meta_data)
    .filter(data => !allowed.includes(data.path_in_schema.at(-1)));
  assert.ok(skipped.length);
  return {
    size: bytes.length,
    readRange(offset, length) {
      for (const data of skipped) {
        const start = Number(data.dictionary_page_offset ??
          data.data_page_offset);
        const end = start + Number(data.total_compressed_size);
        assert.ok(offset + length <= start || offset >= end,
          'Unexpected read of ' + data.path_in_schema.join('.'));
      }
      return bytes.subarray(offset, offset + length);
    },
  };
}

async function checkReaders(source, options, expected) {
  const rows = await readParquet(source, options);
  assert.deepEqual(rows, expected);
  assert.deepEqual(await Array.fromAsync(streamParquet(source, options)),
    expected);
  const batches = await Array.fromAsync(streamParquetBatches(source, {
    ...options, batchRows: 2,
  }));
  for (const batch of batches) {
    assert.deepEqual(Object.keys(batch.columns), ['items']);
    assert.ok(batch.rowCount <= 2);
  }
  assert.deepEqual(batches.flatMap(batch => batch.columns.items),
    expected.map(row => row.items));
}

test('PyArrow v2 nested pages preserve list slots and skip sibling chunks', async () => {
  const bytes = await readFile(fixture);
  const source = await projectedSource(bytes, ['count', 'sku']);
  const columns = [['items', 'item.price', 'count'], ['items', 'sku']];
  const results = [
    null, [], [null],
    [{ 'item.price': { count: 1 }, sku: 'A' }, null,
      { 'item.price': null, sku: null }],
    [{ 'item.price': { count: null }, sku: 'D' }],
  ];
  await checkReaders(source, { columns }, results.map(items => ({ items })));
  const full = await readParquet(bytes);
  assert.equal(full[3].items[0]['item.price'].cost, -1.5);
  const [row] = await readParquet(bytes, {
    columns, filter: { column: 'id', op: 'eq', value: 3 }, limit: 1,
  });
  assert.deepEqual(Object.keys(row.items[0]), ['item.price', 'sku']);
  assert.deepEqual(row, { items: results[3] });
});

test('a projected NULL leaf alone carries list and record validity', async () => {
  const source = await projectedSource(await readFile(fixture), ['marker']);
  const marker = { marker: null };
  await checkReaders(source, { columns: [['items', 'marker']] },
    [null, [], [null], [marker, null, marker], [marker]]
      .map(items => ({ items })));
});

const record = { type: 'struct', fields: [
  { name: 'element', type: 'int' },
  { name: 'hidden', type: 'string' },
] };

test('nested lists pass paths through to literal field names across pages', async () => {
  const schema = [{ name: 'items', type: { type: 'list',
    element: { type: 'list', element: record } } }];
  const rows = Array.from({ length: 75 }, (_, i) => ({
    items: i % 5 ? [
      [], null, [null, { element: i, hidden: 'skip' }, { element: null }],
    ] : null,
  }));
  for (const pageVersion of ['v1', 'v2']) {
    const bytes = writeParquet(schema, rows, {
      pageRowLimit: 3, rowGroupSizeBytes: 420, pageVersion,
    });
    const source = await projectedSource(bytes, ['element']);
    await checkReaders(source, { columns: [['items', 'element']], limit: 51 },
      rows.slice(0, 51).map(({ items }) => ({
        items: items?.map(list => list?.map(row =>
          row && { element: row.element }) ?? null) ?? null,
      })));
    for (const path of [['items', 'missing'], ['items', 'element', 'x']]) {
      await assert.rejects(readParquet(bytes, { columns: [path] }),
        { icebergCode: 'INVALID_ARGUMENT' });
    }
  }
});

test('a two-level list of records stays a list of records with just one leaf', async () => {
  // A required element adds no levels. Merge it into the repeated group
  // in the footer to model the legacy two-level physical layout.
  const bytes = Buffer.from(writeParquet([{ name: 'items', type: {
    type: 'list', element: record, elementRequired: true,
  } }], [{ items: [{ element: 7, hidden: 'skip' }, { element: null }] },
    { items: [] }, { items: null }]));
  const offset = bytes.length - 8 - bytes.readUInt32LE(bytes.length - 8);
  const footer = parquetThrift.readCompactStruct({
    view: new DataView(bytes.buffer, bytes.byteOffset, bytes.length), offset,
  });
  const [element] = footer.field_2.splice(3, 1);
  footer.field_2[2].field_5 = element.field_5;
  for (const group of footer.field_4) {
    for (const chunk of group.field_1) {
      chunk.field_3.field_3.splice(2, 1);
    }
  }
  const encoded = parquetThrift.compactStruct(footer);
  const trailer = Buffer.from(bytes.subarray(-8));
  trailer.writeUInt32LE(encoded.length);
  const legacy = Buffer.concat([bytes.subarray(0, offset), encoded, trailer]);
  const source = await projectedSource(legacy, ['element']);
  await checkReaders(source, { columns: [['items', 'element']] }, [
    { items: [{ element: 7 }, { element: null }] },
    { items: [] }, { items: null },
  ]);
});

test('a null count matching neither levels nor element slots still fails', async () => {
  const bytes = await readFile(fixture);
  const { metadata } = await readParquetLayout(bytes);
  const column = metadata.row_groups[0].columns
    .find(chunk => chunk.meta_data.path_in_schema.at(-1) === 'count');
  const offset = Number(column.meta_data.data_page_offset);
  const reader = {
    view: new DataView(bytes.buffer, bytes.byteOffset, bytes.length), offset,
  };
  const header = parquetThrift.readCompactStruct(reader);
  // Three levels, one slot, zero present. Both 3 and 1 are valid counts.
  assert.equal(header.field_8.field_2, 1);
  header.field_8.field_2 = 2;
  const encoded = parquetThrift.compactStruct(header);
  assert.equal(encoded.length, reader.offset - offset);
  bytes.set(encoded, offset);
  await assert.rejects(readParquet(bytes), /Invalid Parquet page null count/);
});
