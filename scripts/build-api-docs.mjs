import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Minimatch } from 'minimatch';

if (typeof Minimatch.prototype.matchOne !== 'function') {
  Object.defineProperty(Minimatch.prototype, 'matchOne', {
    configurable: true,
    value(file, _pattern, partial) {
      return this.match(file.join('/'), partial);
    },
  });
}

const { Application } = await import('typedoc');

const root = fileURLToPath(new URL('../', import.meta.url));
const { exports } = JSON.parse(await readFile(
  join(root, 'package.json'),
  'utf8',
));
const entryPoints = Object.entries(exports)
  // The optional Arrow entry has a dedicated guide and peer declarations.
  .filter(([name, entry]) =>
    name !== './internal' && name !== './arrow' && typeof entry !== 'string',
  )
  .map(([, { types }]) =>
    join(
      root,
      types.replace(/^\.\/dist\//u, 'src/').replace(/\.d\.ts$/u, '.ts'),
    ),
  );

const app = await Application.bootstrapWithPlugins({
  name: 'parquet-typescript API',
  entryPoints,
  tsconfig: join(root, 'tsconfig.json'),
  readme: 'none',
  excludePrivate: true,
  excludeProtected: true,
  excludeInternal: true,
  disableSources: true,
  validation: { notExported: false },
});
const project = await app.convert();
if (!project || app.logger.hasErrors()) {
  throw new Error('Could not generate the API reference');
}
await app.generateDocs(project, join(root, 'api-docs'));
if (app.logger.hasErrors()) {
  throw new Error('Could not write the API reference');
}
