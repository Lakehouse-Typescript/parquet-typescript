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
  await writeFile(join(scratch, 'smoke.mts'), exercise);
  run([
    join(root, 'node_modules/typescript/bin/tsc'), '--strict', '--noEmit',
    '--module', 'nodenext', '--target', 'es2024', 'smoke.mts',
  ]);
  await writeFile(join(scratch, 'smoke.mjs'), exercise);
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
