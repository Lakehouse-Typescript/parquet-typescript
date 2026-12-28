// Run after npm run build. Optionally compare with another built checkout:
// node benchmarks/filtered-read.mjs ../baseline/dist/index.js
import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { readParquet, writeParquet } from 'parquet-typescript';

const readers = [{ name: 'current', read: readParquet }];
if (process.argv[2]) {
  const base = await import(pathToFileURL(resolve(process.argv[2])).href);
  readers.unshift({ name: 'baseline', read: base.readParquet });
}

async function measure(name, bytes, options, expectedCount) {
  const runs = readers.map(reader => ({ ...reader, times: [] }));
  if (runs.length === 2) {
    assert.deepEqual(await runs[1].read(bytes, options),
      await runs[0].read(bytes, options));
  }
  for (let trial = -5; trial < 15; trial++) {
    for (const run of trial % 2 ? runs : runs.toReversed()) {
      let fetched = 0;
      let requests = 0;
      const file = {
        size: bytes.length,
        async read(offset, length) {
          fetched += length;
          requests++;
          return bytes.subarray(offset, offset + length);
        },
      };
      const start = performance.now();
      const rows = await run.read(file, options);
      const elapsed = performance.now() - start;
      assert.equal(rows.length, expectedCount);
      if (trial >= 0) {
        run.times.push(elapsed);
        run.fetched = fetched;
        run.requests = requests;
      }
    }
  }
  console.log(JSON.stringify({
    name, bytes: bytes.length, rows: expectedCount,
    results: runs.map(({ name, times, fetched, requests }) => ({
      name, fetched, requests, medianMs: times.sort((a, b) => a - b)[7],
    })),
  }));
}

function binaryFile() {
  const rows = Array.from({ length: 8192 }, (_, i) => ({
    key: i === 4901 ? 1 : (i % 2) * 4,
    payload: new Uint8Array(1024).fill(i % 251),
  }));
  return writeParquet([
    { name: 'key', type: 'int', required: true },
    { name: 'payload', type: 'binary', required: true },
  ], rows, {
    compression: 'uncompressed', pageRowLimit: 128,
    rowGroupSizeBytes: 32 * 1024 * 1024,
    columnEncodings: { payload: 'plain', key: 'plain' },
  });
}

const payload = binaryFile();
for (const [value, matches] of [[1, 1], [2, 0], [4, 4095]]) {
  await measure('binary key ' + value, payload, {
    columns: ['payload'], filter: { column: 'key', op: 'eq', value },
  }, matches);
}
await measure('binary key disjunction', payload, {
  columns: ['payload'], filter: { op: 'or', predicates: [
    { column: 'key', op: 'eq', value: 1 },
    { column: 'key', op: 'eq', value: 2 },
  ] },
}, 1);
await measure('binary key interval', payload, {
  columns: ['payload'], filter: { op: 'and', predicates: [
    { column: 'key', op: 'gt', value: 0 },
    { column: 'key', op: 'lt', value: 4 },
  ] },
}, 1);

const columns = Array.from({ length: 16 }, (_, i) => 'c' + i);
function wideFile() {
  const schema = ['key', ...columns].map(name => ({
    name, type: 'int', required: true,
  }));
  const rows = Array.from({ length: 200_000 }, (_, i) => {
    const row = { key: i % 1000 };
    for (const [j, name] of columns.entries()) {
      row[name] = (i * 7877 + j * 91939) | 0;
    }
    return row;
  });
  return writeParquet(schema, rows, {
    compression: 'uncompressed', pageRowLimit: 8192,
    rowGroupSizeBytes: 64 * 1024 * 1024,
    columnEncodings: Object.fromEntries(schema.map(({ name }) =>
      [name, 'plain'])),
  });
}

const wide = wideFile();
const filter = { column: 'key', op: 'eq', value: 67 };
await measure('one column', wide, { columns: ['c0'], filter }, 200);
await measure('wide equality', wide, { columns, filter }, 200);
await measure('wide OR', wide, {
  columns, filter: {
    op: 'or',
    predicates: Array.from({ length: 64 }, (_, i) => ({
      column: 'key', op: 'eq', value: i * 2 + 995,
    })),
  },
}, 600);
await measure('wide IN', wide, {
  columns, filter: {
    column: 'key', op: 'in',
    values: Array.from({ length: 512 }, (_, i) => i * 2 + 995),
  },
}, 600);
const dense = { column: 'key', op: 'gte', value: 0 };
await measure('wide dense', wide, { columns, filter: dense }, 200_000);
await measure('all dense', wide, { filter: dense }, 200_000);
