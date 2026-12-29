import { execFileSync } from 'node:child_process'
import { copyFileSync, existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const here = fileURLToPath(new URL('./', import.meta.url))
const root = resolve(here, '../..')
const workspace = resolve(process.env.LAKEHOUSE_ROOT ?? join(root, '..'))
const consumer = mkdtempSync(join(tmpdir(), 'geo-reference-'))
const run = (cmd, args) => execFileSync(cmd, args, { cwd: consumer, stdio: 'inherit' })

function pack(folder) {
  if (!existsSync(join(folder, 'dist/index.js'))) throw new Error('Build ' + folder + ' before packing')
  const output = execFileSync('npm', ['pack', '--json', '--ignore-scripts', '--pack-destination', consumer], {
    cwd: folder,
    encoding: 'utf8',
  })
  return join(consumer, JSON.parse(output)[0].filename)
}

try {
  const packages = [root, join(workspace, 'arrow-typescript'), join(workspace, 'geos-typescript')].map(pack)
  writeFileSync(join(consumer, 'package.json'), JSON.stringify({ private: true, type: 'module' }))
  run('npm', ['install', '--prefer-offline', '--no-fund', '--no-audit', '--ignore-scripts', ...packages])
  for (const file of ['consumer.mts', 'workspace.mts', 'interop.mjs', 'reference.mjs', 'reference.py', 'demo.mjs']) {
    copyFileSync(join(here, file), join(consumer, file))
  }
  run(join(root, 'node_modules/.bin/tsc'), [
    '--target', 'ES2023', '--module', 'NodeNext', '--strict', '--skipLibCheck',
    '--noUncheckedIndexedAccess', '--exactOptionalPropertyTypes', 'consumer.mts', 'workspace.mts',
  ])
  for (const file of ['consumer.mjs', 'workspace.mjs', 'interop.mjs', 'demo.mjs', 'reference.mjs']) {
    run(process.execPath, [file])
  }
} finally {
  rmSync(consumer, { recursive: true, force: true })
}
