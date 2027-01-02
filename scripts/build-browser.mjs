import { fileURLToPath } from 'node:url';
import { join } from 'node:path';
import { buildWeb } from './build-web.mjs';

const root = fileURLToPath(new URL('../', import.meta.url));
await Promise.all([
  buildWeb({
    root,
    entryPoint: 'src/index.ts',
    outfile: join(root, 'dist/browser.js'),
  }),
  buildWeb({
    root,
    entryPoint: 'src/internal.ts',
    outfile: join(root, 'dist/internal.browser.js'),
  }),
  ...['format', 'read', 'write', 'variant'].map(name => buildWeb({
    root,
    entryPoint: 'src/api/' + name + '.ts',
    outfile: join(root, 'dist/' + name + '.browser.js'),
  })),
]);
