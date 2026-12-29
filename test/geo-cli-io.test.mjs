import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { save, withParquetInput } from '../dist/geo/cli-io.js';

async function workspace(t) {
  const directory = await mkdtemp(join(tmpdir(), 'geoparquet-io-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  return directory;
}

test('local reads support independent byte ranges and cancellation', async (t) => {
  const file = join(await workspace(t), 'local.parquet');
  await writeFile(file, '0123456789');
  await withParquetInput(file, async (source) => {
    assert.equal(source.size, 10);
    const parts = await Promise.all([
      source.readRange(7, 3),
      source.readRange(1, 2),
      source.readRange(5, 0),
    ]);
    assert.deepEqual(
      parts.map((part) => Buffer.from(part).toString()),
      ['789', '12', ''],
    );
    await assert.rejects(source.readRange(9, 2), /byte range/);
    await assert.rejects(source.readRange(-1, 2), /byte range/);
    await assert.rejects(source.readRange(0, 1, AbortSignal.abort()), {
      name: 'AbortError',
    });
  });
});

test('a late stream failure leaves the previous file intact and cleans up staged bytes', async (t) => {
  const directory = await workspace(t);
  const output = join(directory, 'places.geojson');
  await writeFile(output, 'original');
  async function* fail() {
    yield 'partial';
    throw new Error('bad geometry');
  }
  await assert.rejects(save('-', output, true, fail()), /bad geometry/);
  assert.equal(await readFile(output, 'utf8'), 'original');
  assert.deepEqual(await readdir(directory), ['places.geojson']);
});

test('a newly created destination wins the race against an unforced export', async (t) => {
  const directory = await workspace(t);
  const output = join(directory, 'places.geojson');
  async function* chunks() {
    yield 'partial';
    await writeFile(output, 'concurrent');
    yield 'end';
  }
  await assert.rejects(save('-', output, false, chunks()), {
    code: 'EEXIST',
  });
  assert.equal(await readFile(output, 'utf8'), 'concurrent');
  assert.deepEqual(await readdir(directory), ['places.geojson']);
});
