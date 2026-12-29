import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { cp, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';
import { build } from 'esbuild';

const root = fileURLToPath(new URL('../', import.meta.url));
const npm = process.env.npm_execpath;
assert.ok(npm, 'Run this check with npm run test:arrow');
const { positionals, values } = parseArgs({
  allowPositionals: true,
  options: { browser: { type: 'boolean' } },
});
assert.ok(
  positionals.length <= 2,
  'Pass Arrow and optional Parquet archives',
);
const scratch = await mkdtemp(join(tmpdir(), 'parquet-arrow-'));
const run = (...args) =>
  execFileSync(process.execPath, args, {
    cwd: scratch,
    stdio: 'inherit',
  });

function pack(directory) {
  const json = execFileSync(
    process.execPath,
    [npm, 'pack', '--json', '--pack-destination', scratch],
    { cwd: directory, encoding: 'utf8' },
  );
  return join(scratch, JSON.parse(json)[0].filename);
}

async function checkBrowser(code) {
  const { chromium } = await import('playwright-core');
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage();
    await page.evaluate(async (source) => {
      const url = URL.createObjectURL(
        new Blob([source], { type: 'text/javascript' }),
      );
      try {
        await import(url);
      } finally {
        URL.revokeObjectURL(url);
      }
    }, code);
  } finally {
    await browser.close();
  }
}

try {
  const arrow = positionals[0]
    ? resolve(positionals[0])
    : pack(join(root, '../arrow-typescript'));
  const parquet = positionals[1] ? resolve(positionals[1]) : pack(root);
  await writeFile(
    join(scratch, 'package.json'),
    '{"private":true,"type":"module"}\n',
  );
  run(
    npm,
    'install',
    '--no-audit',
    '--no-fund',
    '--ignore-scripts',
    '--prefer-offline',
    '--no-package-lock',
    arrow,
    parquet,
  );
  await cp(join(root, 'test/arrow'), scratch, { recursive: true });
  await cp(join(root, 'adapters/arrow'), join(scratch, 'arrow'), {
    recursive: true,
  });
  // Check the adapter implementation against real peer declarations, then
  // exercise the public types and runtime from an isolated installation.
  run(
    join(root, 'node_modules/typescript/bin/tsc'),
    '--strict',
    '--noEmit',
    '--exactOptionalPropertyTypes',
    '--declaration',
    '--isolatedDeclarations',
    '--verbatimModuleSyntax',
    '--noUnusedLocals',
    '--noUncheckedIndexedAccess',
    '--noUnusedParameters',
    '--module',
    'nodenext',
    '--target',
    'es2024',
    'arrow/index.ts',
    'consumer.mts',
  );
  run('--test', 'exact.mjs', 'parquet.mjs');
  const result = await build({
    absWorkingDir: scratch,
    entryPoints: ['consumer.mts'],
    platform: 'browser',
    format: 'esm',
    bundle: true,
    write: false,
  });
  const code = result.outputFiles[0].text;
  if (values.browser) {
    await checkBrowser(code);
  } else {
    await writeFile(join(scratch, 'consumer.mjs'), code);
    run('consumer.mjs');
  }
  console.log('Verified installed Arrow and Parquet packages.');
} finally {
  await rm(scratch, { recursive: true, force: true });
}
