import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

const root = fileURLToPath(new URL('../', import.meta.url));
const npm = process.env.npm_execpath;
assert.ok(npm, 'Run this check with npm run test:package');
const { positionals, values } = parseArgs({
  allowPositionals: true,
  options: { browser: { type: 'boolean' } },
});
assert.ok(positionals.length <= 1, 'Pass at most one release archive');

const exercise = `
import {
  readParquet, writeParquet, writeGeoParquet, readGeoParquet,
  validateGeoParquet,
} from 'parquet-typescript';
const places = writeGeoParquet({
  type: 'FeatureCollection',
  features: [{
    type: 'Feature', properties: { name: 'Berlin' },
    geometry: { type: 'Point', coordinates: [13.4, 52.5] },
  }],
}, { version: '2.0.0', covering: true });
const { features } = await readGeoParquet(places, {
  bbox: [13, 52, 14, 53],
});
if (features[0]?.properties?.name !== 'Berlin' ||
    (await validateGeoParquet(places)).rowCount !== 1n) {
  throw new Error('Unexpected packaged GeoParquet result');
}
const bytes = writeParquet([
  { name: 'id', type: 'long', required: true },
  { name: 'value', type: 'double' },
], [{ id: 9007199254740993n, value: 1.25 }], {
  columnEncodings: { value: 'alp' },
  bloomFilterColumns: ['id'],
});
const rows = await readParquet(bytes);
if (rows.length !== 1 || rows[0].id !== 9007199254740993n ||
    rows[0].value !== 1.25) {
  throw new Error('Unexpected packaged Parquet result');
}
const selected = await readParquet(bytes, {
  columns: ['value'],
  filter: { op: 'and', predicates: [
    { column: 'id', op: 'in', values: [4n, 9007199254740993n] },
    { column: 'value', op: 'not-nan' },
    { column: 'value', op: 'not-null' },
  ] },
});
if (selected.length !== 1 || selected[0].value !== 1.25 ||
    'id' in selected[0]) {
  throw new Error('Unexpected filtered Parquet result');
}
const nested = writeParquet([{
  name: 'event', type: { type: 'struct', fields: [
    { name: 'id', type: 'int' }, { name: 'note', type: 'string' },
  ] },
}], [{ event: { id: 7, note: 'purchase' } }]);
const [row] = await readParquet(nested, { columns: [['event', 'id']] });
if (!row.event || typeof row.event !== 'object' || !('id' in row.event) ||
    row.event.id !== 7 || 'note' in row.event) {
  throw new Error('Unexpected nested Parquet projection');
}
const amount = '-' + '9'.repeat(72) + '.1234';
const payments = writeParquet([{ name: 'amount', type: 'decimal(76,4)' }],
  [{ amount }, { amount: '0' }]);
const matches = await readParquet(payments, {
  filter: { column: 'amount', op: 'eq', value: amount },
});
if (matches.length !== 1 || matches[0].amount !== amount) {
  throw new Error('Unexpected packaged decimal result');
}
`;

const integrations = `
import { parquetSchema, FileMetaDataField } from 'parquet-typescript/format';
import { parseParquetFooter } from 'parquet-typescript/read';
import { encodeParquetColumns } from 'parquet-typescript/write';
import {
  decodeVariant, encodeVariant, isVariantScalar, variantScalar,
} from 'parquet-typescript/variant';
const encoded = encodeParquetColumns({
  schema: [
    { name: 'table', num_children: 1 },
    { name: 'id', type: 'INT32', repetition_type: 'REQUIRED' },
  ],
  columns: [{ name: 'id', data: [17] }],
  properties: { 'write.parquet.compression-codec': 'uncompressed' },
}).bytes;
const view = new DataView(encoded.buffer, encoded.byteOffset, encoded.length);
const length = view.getUint32(encoded.length - 8, true);
const footer = parseParquetFooter(encoded.subarray(-length - 8, -8));
if (FileMetaDataField.schema !== 'field_2' ||
    parquetSchema(footer.metadata).children[0].element.name !== 'id' ||
    (await readParquet(encoded))[0].id !== 17) {
  throw new Error('Unexpected packaged column result');
}
const date = variantScalar({ type: 'date', value: 7 });
const decoded = decodeVariant(encodeVariant(date));
if (!isVariantScalar(decoded) || decoded.type !== 'date' ||
    decoded.value !== 7) {
  throw new Error('Unexpected packaged Variant result');
}
`;

async function checkBrowser(installed) {
  const { chromium } = await import('playwright-core');
  const portableExercise = exercise.replace(
    "'parquet-typescript'",
    "'/parquet.js'",
  );
  const routes = new Map([
    ['/', ['text/html', '<script type="module" src="/page.js"></script>']],
    ['/page.js', ['text/javascript', portableExercise + `
      const worker = new Worker('/worker.js', { type: 'module' });
      worker.onmessage = ({ data }) => {
        globalThis.packageSmokeTest = data;
        worker.terminate();
      };
    `]],
    ['/worker.js', [
      'text/javascript', portableExercise + 'postMessage("ok");',
    ]],
    ['/parquet.js', [
      'text/javascript', await readFile(join(installed, 'dist/browser.js')),
    ]],
  ]);
  const server = createServer(({ url }, response) => {
    const route = routes.get(url);
    if (!route) {
      response.writeHead(404).end();
      return;
    }
    response.writeHead(200, {
      'Content-Type': route[0],
      'Content-Security-Policy': "default-src 'self'",
    }).end(route[1]);
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  try {
    const browser = await chromium.launch();
    try {
      const page = await browser.newPage();
      const failures = [];
      page.on('pageerror', (error) => failures.push(error));
      await page.goto('http://127.0.0.1:' + server.address().port);
      await page.waitForFunction(
        () => globalThis.packageSmokeTest === 'ok',
        undefined,
        { timeout: 10000 },
      ).catch((error) => {
        throw failures.length ? new AggregateError(failures) : error;
      });
      assert.deepEqual(failures, []);
    } finally {
      await browser.close();
    }
  } finally {
    const closed = once(server, 'close');
    server.close();
    server.closeAllConnections();
    await closed;
  }
  console.log('Verified the installed package in Chromium and a Web Worker.');
}

const scratch = await mkdtemp(join(tmpdir(), 'parquet-package-'));
try {
  const archive = positionals[0] ? resolve(positionals[0]) : join(
    scratch,
    JSON.parse(execFileSync(process.execPath, [
      npm, 'pack', '--json', '--pack-destination', scratch,
    ], { cwd: root, encoding: 'utf8' }))[0].filename,
  );
  await writeFile(join(scratch, 'package.json'), '{"private":true}\n');
  const run = (args) => execFileSync(process.execPath, args, {
    cwd: scratch, stdio: 'inherit',
  });
  run([
    npm, 'install', '--ignore-scripts', '--no-audit', '--no-fund',
    '--no-package-lock', archive,
  ]);
  const installed = join(scratch, 'node_modules/parquet-typescript');
  for (const file of [
    'LICENSE', 'README.md', 'THIRD_PARTY_NOTICES', 'dist/index.d.ts',
    'docs/api.md', 'docs/development.md', 'docs/geoparquet.md',
    'dist/browser.js.LICENSE.txt',
  ]) {
    assert.ok((await readFile(join(installed, file))).length, file);
  }
  const cli = join(scratch, 'node_modules/.bin/geoparquet');
  const cities = JSON.stringify({
    type: 'FeatureCollection', features: [{
      type: 'Feature', properties: { id: 2 },
      geometry: { type: 'Point', coordinates: [-1, 1] },
    }],
  });
  const file = execFileSync(cli, ['from-geojson'], { input: cities });
  const back = execFileSync(cli, ['to-geojson'], {
    input: file, encoding: 'utf8',
  });
  assert.deepEqual(JSON.parse(back), JSON.parse(cities));
  await writeFile(join(scratch, 'smoke.mts'), exercise + `
import {
  streamParquet, streamParquetBatches, readParquetLayout,
  validateParquetReadLimits, type ParquetReadLimits,
  type ParquetFileMetadata, type ParquetSchemaTree, type ParquetRow,
  type ParquetBatchReadOptions, type ParquetColumnBatch, type ParquetVector,
} from 'parquet-typescript';
import { isParquetReadLimitError } from 'parquet-typescript/errors';
declare const budget: unknown;
validateParquetReadLimits(budget);
const limits: ParquetReadLimits | undefined = budget;
declare const caught: unknown;
if (isParquetReadLimitError(caught, 'Parquet footer')) {
  const resource: 'Parquet footer' = caught.resource;
  const name: keyof ParquetReadLimits | undefined = caught.limitName;
  const actual: number | bigint = caught.actual;
  const code: 'DATA_SIZE_LIMIT' = caught.icebergCode;
}
const layout = await readParquetLayout(bytes);
const meta: ParquetFileMetadata = layout.metadata;
const tree: ParquetSchemaTree = layout.tree;
const projected: ParquetRow<'value'> = selected[0];
// @ts-expect-error Filter-only fields stay outside the projection.
void selected[0].id;
// @ts-expect-error A nested id belongs to the event field.
void row.id;
for await (const record of streamParquet(bytes, { columns: ['value'] })) {
  const value: unknown = record.value;
  // @ts-expect-error The row stream selects value.
  void record.id;
}
for await (const batch of streamParquetBatches(bytes, { columns: ['id'] })) {
  const size: number = batch.columns.id.length;
  // @ts-expect-error The batch stream selects id.
  void batch.columns.value;
}
declare const name: 'id' | 'value';
const columns = [name, 'label'] as const;
const [single] = await readParquet(bytes, { columns });
// @ts-expect-error The selected name can be value.
const required: ParquetRow<'id'> = single;
const label: ParquetRow<'label'> = single;
for await (const batch of streamParquetBatches(bytes, { columns })) {
  const size: number = batch.columns.label.length;
  const maybeSize: number | undefined = batch.columns.id?.length;
  // @ts-expect-error Only the selected vector is present.
  void batch.columns.id.length;
}
const choice = name === 'id' ? ['id'] as const : ['value'] as const;
for await (const record of streamParquet(bytes, { columns: choice })) {
  // @ts-expect-error The chosen tuple selects just one field.
  const both: ParquetRow<'id' | 'value'> = record;
}
for await (const batch of streamParquetBatches(bytes, { columns: choice })) {
  // @ts-expect-error Only one of the vectors is selected.
  void batch.columns.value.length;
}
const paths = [[name, 'nested']] as const;
for await (const batch of streamParquetBatches(bytes, { columns: paths })) {
  // @ts-expect-error The selected root is determined at runtime.
  void batch.columns.id.length;
}
declare const dynamic: ('id' | 'value')[];
for await (const batch of streamParquetBatches(bytes, { columns: dynamic })) {
  // @ts-expect-error A dynamic array can omit any of its possible names.
  void batch.columns.id.length;
}
declare const widened: ParquetBatchReadOptions;
for await (const batch of streamParquetBatches(bytes, widened)) {
  const values: ParquetVector | undefined = batch.columns.id;
  // @ts-expect-error The options can omit id even under plain strict mode.
  void batch.columns.id.length;
}
for await (const batch of streamParquetBatches(bytes)) {
  // @ts-expect-error The file determines its column names.
  void batch.columns.missing.length;
}
declare const tail: readonly ('label' | 'value')[];
const prefixed = ['id', ...tail] as const;
for await (const batch of streamParquetBatches(bytes, { columns: prefixed })) {
  const known: ParquetColumnBatch<'id'> = batch;
  const size: number = batch.columns.id.length;
  const extra: number | undefined = batch.columns.label?.length;
  // @ts-expect-error A variable tail can be empty.
  void batch.columns.value.length;
  // @ts-expect-error Only the three possible names are visible.
  void batch.columns.other;
}
const [head] = await readParquet(bytes, { columns: prefixed });
const known: ParquetRow<'id'> = head;
// @ts-expect-error The label lives in the optional tail.
const extra: ParquetRow<'label'> = head;
const suffix = ['fixed', ...tail, 'id', ['event', 'name']] as const;
for await (const batch of streamParquetBatches(bytes, { columns: suffix })) {
  const event: number = batch.columns.event.length;
  const id: number = batch.columns.id.length;
  const fixed: number = batch.columns.fixed.length;
  // @ts-expect-error A variable middle can be empty.
  void batch.columns.value.length;
}
// Inline spreads must use the same overload as a stored readonly tuple.
for await (const batch of streamParquetBatches(bytes, {
  columns: [...tail, 'id'], batchRows: 10,
})) {
  const size: number = batch.columns.id.length;
  // @ts-expect-error The list preceding id can be empty.
  void batch.columns.value.length;
  // @ts-expect-error The selected keys are limited to id, label and value.
  void batch.columns.other;
}
const [inline] = await readParquet(bytes, { columns: [...tail, 'id'] });
const inlineKey: ParquetRow<'id'> = inline;
// @ts-expect-error The stored projection excludes this name.
void inline.other;
for await (const row of streamParquet(bytes, { columns: [...tail, 'id'] })) {
  const known: ParquetRow<'id'> = row;
  // @ts-expect-error The row stream also keeps the literal selection.
  void row.other;
}
`);
  run([
    join(root, 'node_modules/typescript/bin/tsc'), '--strict', '--noEmit',
    '--module', 'nodenext', '--target', 'es2024', 'smoke.mts',
  ]);
  await writeFile(join(scratch, 'integrations.mts'),
    "import { readParquet } from 'parquet-typescript';\n" + integrations);
  run([
    join(root, 'node_modules/typescript/bin/tsc'), '--strict', '--noEmit',
    '--module', 'nodenext', '--target', 'es2024', '--isolatedModules',
    '--typeRoots', join(root, 'node_modules/@types'), '--types', 'node',
    'integrations.mts',
  ]);
  await writeFile(join(scratch, 'smoke.mjs'), exercise + integrations);
  run(['smoke.mjs']);
  for (const condition of ['browser', 'worker', 'workerd']) {
    run([`--conditions=${condition}`, 'smoke.mjs']);
  }
  if (values.browser) {
    await checkBrowser(installed);
  }
  console.log('Verified the standalone Parquet package and export conditions.');
} finally {
  await rm(scratch, { force: true, recursive: true });
}
