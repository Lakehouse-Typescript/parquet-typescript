import { fileURLToPath } from 'node:url';
import { join } from 'node:path';
import { buildWeb } from './build-web.mjs';

const root = fileURLToPath(new URL('../', import.meta.url));
await buildWeb({
  root,
  entryPoint: 'src/index.ts',
  outfile: join(root, 'dist/browser.js'),
});
