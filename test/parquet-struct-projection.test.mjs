import assert from 'node:assert/strict';
import test from 'node:test';
import {
  readParquet, readParquetLayout, streamParquet, streamParquetBatches,
  writeParquet,
} from 'parquet-typescript';

const schema = [
  { name: 'event.id', type: 'int' },
  { name: 'event', type: { type: 'struct', fields: [
    { name: 'id', type: 'int' },
    { name: 'attrs', type: { type: 'struct', fields: [
      { name: 'user.name', type: 'string' },
      { name: 'hidden', type: 'long' },
    ] } },
    { name: 'tags', type: { type: 'list', element: 'string' } },
  ] } },
  { name: 'filter', type: 'int' },
];
const data = Array.from({ length: 90 }, (_, i) => ({
  'event.id': 100 + i,
  event: i % 7 === 0 ? null : {
    id: i % 3 ? i : null,
    attrs: i % 5 ? { 'user.name': i % 2 ? 'a' : null, hidden: 4n } : null,
    tags: i % 2 ? ['x', null] : [],
  },
  filter: i,
}));
const bytes = writeParquet(schema, data, {
  rowGroupSizeBytes: 260, pageRowLimit: 4,
});

test('struct paths group fields in order and retain literal dots and null parents', async () => {
  const options = {
    columns: [
      ['event', 'attrs', 'user.name'], 'event.id', ['event', 'id'],
      ['event', 'tags'],
    ],
    filter: { op: 'gte', column: 'filter', value: 9 }, limit: 36,
  };
  const expected = data.slice(9, 45).map(row => ({
    event: row.event && {
      attrs: row.event.attrs && { 'user.name': row.event.attrs['user.name'] },
      id: row.event.id, tags: row.event.tags,
    },
    'event.id': row['event.id'],
  }));
  const actual = await readParquet(bytes, options);
  assert.deepEqual(actual, expected);
  assert.deepEqual(Object.keys(actual[0]), ['event', 'event.id']);
  assert.deepEqual(Object.keys(actual[0].event), ['attrs', 'id', 'tags']);
  assert.deepEqual(await Array.fromAsync(streamParquet(bytes, options)),
    expected);
  const batches = streamParquetBatches(bytes, { ...options, batchRows: 3 });
  const rows = [];
  for await (const { rowCount, columns } of batches) {
    assert.ok(rowCount <= 3);
    assert.deepEqual(Object.keys(columns), ['event', 'event.id']);
    for (let i = 0; i < rowCount; i++) {
      rows.push({
        event: columns.event[i], 'event.id': columns['event.id'][i],
      });
    }
  }
  assert.deepEqual(rows, expected);
});

test('a path is captured when opening a stream', async () => {
  const path = ['event', 'attrs'];
  const stream = streamParquet(bytes, { columns: [path], limit: 2 });
  path[1] = 'id';
  assert.deepEqual(await Array.fromAsync(stream), [
    { event: null }, { event: { attrs: data[1].event.attrs } },
  ]);
});

for (const required of [true, false]) {
  test(`skip small sibling chunks (required=${required})`, async () => {
    const input = writeParquet([{
      name: 'event', required, type: { type: 'struct', fields: [
        { name: 'id', type: 'int', required },
        { name: 'hidden', type: 'string' },
        { name: 'rank', type: 'int' },
      ] },
    }], [{ event: { id: 42, hidden: 'private', rank: 3 } }]);
    const { metadata } = await readParquetLayout(input);
    const hidden = metadata.row_groups[0].columns[1].meta_data;
    const from = Number(hidden.dictionary_page_offset ??
      hidden.data_page_offset);
    const end = from + Number(hidden.total_compressed_size);
    const source = {
      size: input.length,
      readRange(offset, length) {
        assert.ok(offset + length <= from || offset >= end,
          'request overlapped the unselected payload');
        return input.subarray(offset, offset + length);
      },
    };
    const options = { columns: [['event', 'id'], ['event', 'rank']] };
    const expected = { event: { id: 42, rank: 3 } };
    assert.deepEqual(await readParquet(source, options), [expected]);
    const stream = streamParquetBatches(source, options);
    const batches = await Array.fromAsync(stream);
    assert.deepEqual(batches[0].columns.event, [expected.event]);
  });
}

test('invalid paths, ancestors and duplicate fields fail explicitly', async () => {
  const invalid = { icebergCode: 'INVALID_ARGUMENT' };
  for (const columns of [
    [[]], [null], [42], [['event', 1]], [['event', 'id'], ['event', 'id']],
    [['event'], 'event'], ['event', ['event', 'id']],
    [['event', 'attrs', 'hidden'], ['event', 'attrs']],
  ]) {
    assert.throws(() => streamParquet(bytes, { columns }), invalid);
  }
  for (const path of [
    ['event', 'missing'], ['event', 'id', 'a'], ['filter', 'x'],
    ['event', 'tags', 'element'], ['missing', 'field'],
  ]) {
    await assert.rejects(readParquet(bytes, { columns: [path] }), invalid);
  }
});
