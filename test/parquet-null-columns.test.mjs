import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  readParquet, readParquetLayout, streamParquet, streamParquetBatches,
  writeParquet, writeParquetStream,
} from 'parquet-typescript';
import { parseParquetFooter } from 'parquet-typescript/read';
import { encodeParquet, ParquetBatchEncoder } from 'parquet-typescript/write';

const marker = { name: 'marker', type: 'unknown' };
const record = { type: 'struct', fields: [marker] };
const list = { type: 'list', element: 'unknown' };
const map = { type: 'map', key: 'string', value: 'unknown' };

async function* files(schema, rows) {
  for (const pageVersion of ['v1', 'v2']) {
    const options = { pageVersion, pageRowLimit: 1 };
    yield writeParquet(schema, rows, options);
    const chunks = writeParquetStream(schema, rows, {
      ...options, batchRows: 2,
    });
    yield Buffer.concat(await Array.fromAsync(chunks));
  }
}

test('all-null files preserve their schema, including empty files', async () => {
  for (const rows of [[], [{}, { marker: null }, {}]]) {
    const expected = rows.map(() => ({ marker: null }));
    for await (const bytes of files([marker], rows)) {
      const { metadata } = await readParquetLayout(bytes);
      const leaf = metadata.schema[1];
      assert.equal(leaf.name, 'marker');
      assert.equal(leaf.type, 'INT32');
      assert.equal(leaf.repetition_type, 'OPTIONAL');
      assert.deepEqual(leaf.logical_type, { type: 'NULL' });
      assert.equal(metadata.num_rows, BigInt(rows.length));
      const footer = bytes.subarray(-metadata.metadata_length - 8, -8);
      const parsed = parseParquetFooter(footer);
      for (const group of parsed.metadata.row_groups) {
        const column = group.columns[0].meta_data;
        assert.equal(column.statistics.null_count, group.num_rows);
      }
      assert.deepEqual(await readParquet(bytes), expected);
      const batches = await Array.fromAsync(streamParquetBatches(bytes, {
        columns: ['marker'], batchRows: 1,
      }));
      assert.deepEqual(batches.flatMap(batch => batch.columns.marker),
        rows.map(() => null));
    }
  }
});

test('null-only columns support projection and filtering beside real values', async () => {
  const schema = [marker, { name: 'id', type: 'int', required: true }];
  const rows = [1, 2, 3].map(id => ({ marker: null, id }));
  for await (const bytes of files(schema, rows)) {
    assert.deepEqual(await readParquet(bytes), rows);
    const projected = streamParquet(bytes, {
      columns: ['marker'], filter: { column: 'id', op: 'gte', value: 2 },
    });
    assert.deepEqual(await Array.fromAsync(projected),
      [{ marker: null }, { marker: null }]);
    for (const op of ['is-null', 'not-null']) {
      const options = { columns: ['id'], filter: { column: 'marker', op } };
      assert.deepEqual(await readParquet(bytes, options),
        op === 'is-null' ? rows.map(({ id }) => ({ id })) : []);
    }
  }
});

test('unknown leaves preserve null parents, empty collections and element slots', async () => {
  const schema = [
    { name: 'event', type: record },
    { name: 'items', type: list },
    { name: 'attrs', type: map },
    { name: 'events', type: { type: 'list', element: record } },
  ];
  const event = { marker: null };
  const rows = [
    { event: null, items: null, attrs: null, events: null },
    { event, items: [], attrs: new Map(), events: [] },
    { event, items: [null, null], attrs: new Map([['a', null], ['b', null]]),
      events: [null, event, null] },
  ];
  for await (const bytes of files(schema, rows)) {
    assert.deepEqual(await readParquet(bytes), rows);
    const columns = [['event', 'marker'], ['events', 'marker']];
    const projected = streamParquet(bytes, { columns });
    assert.deepEqual(await Array.fromAsync(projected),
      rows.map(({ event, events }) => ({ event, events })));
    const batches = await Array.fromAsync(streamParquetBatches(bytes, {
      batchRows: 2,
    }));
    for (const { name } of schema) {
      assert.deepEqual(batches.flatMap(batch => batch.columns[name]),
        rows.map(row => row[name]));
    }
  }
});

test('unknown fields accept only optional, null values', async () => {
  for (const field of [
    { ...marker, required: true },
    { name: 'x', type: { ...list, elementRequired: true } },
    { name: 'x', type: { ...map, valueRequired: true } },
    { name: 'x', type: { ...map, key: 'unknown' } },
  ]) {
    assert.throws(() => writeParquet([field], []),
      { icebergCode: 'INVALID_METADATA' });
  }
  for (const [type, value] of [
    ['unknown', 0], [record, { marker: 'x' }], [list, [false]],
    [map, new Map([['key', 1]])],
  ]) {
    const schema = [{ name: 'x', type }];
    const rows = [{ x: null }, { x: value }];
    const error = { icebergCode: 'INVALID_ARGUMENT' };
    assert.throws(() => writeParquet(schema, rows), error);
    const stream = writeParquetStream(schema, rows, { batchRows: 1 });
    await assert.rejects(Array.fromAsync(stream), error);
  }
});

test('internal Iceberg writers still omit unknown columns', async () => {
  const schema = {
    type: 'struct', 'schema-id': 0, fields: [
      { id: 1, ...marker, required: false },
      { id: 2, name: 'id', type: 'int', required: true },
    ],
  };
  const rows = [{ marker: null, id: 7 }];
  const encoder = new ParquetBatchEncoder(schema, {});
  for (const bytes of [
    encodeParquet(schema, rows),
    Buffer.concat([encoder.append(rows).bytes, encoder.finish().bytes]),
  ]) {
    const { tree } = await readParquetLayout(bytes);
    assert.deepEqual(tree.children.map(child => child.element.name), ['id']);
    assert.deepEqual(await readParquet(bytes), [{ id: 7 }]);
  }
});
