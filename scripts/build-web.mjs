import { mkdir, readFile, readdir, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { dirname, join, resolve, sep } from 'node:path';
import { build } from 'esbuild';

const unsupportedProcess = '__ICEBERG_WEB_UNSUPPORTED_PROCESS__';

export async function buildWeb({
  root,
  entryPoint,
  outfile,
}) {
  const src = join(root, 'src');
  const web = (name) => join(src, 'web', name + '.ts');
  const require = createRequire(join(root, 'package.json'));
  const platform = new Map([
    ['buffer', require.resolve('buffer/')],
    ['node:buffer', web('node-api')],
    ['node:crypto', web('crypto')],
    ['node:module', web('node-api')],
    ['node:os', web('node-api')],
    ['node:path', web('path')],
    ['node:process', web('process')],
    ['node:timers/promises', web('timers')],
    ['node:url', web('node-api')],
    ['node:util', web('node-api')],
    ['node:worker_threads', web('node-api')],
    ['node:zlib', web('zlib')],
    [
      join(src, 'compression/avro-optional-codecs.js'),
      web('avro-optional-codecs'),
    ],
    [join(src, 'io/http/fetch-redirect.js'), web('fetch-redirect')],
    [join(src, 'io/http/read-request.js'), web('http-read-request')],
    [join(src, 'io/local/file-io.js'), web('local-file-io')],
    [join(src, 'io/local/path.js'), web('local-path')],
    [join(src, 'parquet/read/scan-cache.js'), web('parquet-scan-cache')],
    [
      join(src, 'parquet/read/scan/projection-cache.js'),
      web('parquet-projection-cache'),
    ],
    [join(src, 'parquet/read/worker-pool.js'), web('parquet-workers')],
    [join(src, 'parquet/read/gzip-run.js'), web('parquet-gzip')],
    [join(src, 'parquet/write/column-pool.js'), web('parquet-workers')],
    [join(src, 'parquet/write/long-order.js'), web('parquet-long-order')],
    [join(src, 'rest/table-storage.js'), web('rest-table-storage')],
    [join(src, 'runtime/codegen.js'), web('runtime-codegen')],
    [join(src, 'runtime/random.js'), web('random')],
    [join(src, 'scan/column-partitions.js'), web('column-partitions')],
    [join(src, 'scan/manifest-cache.js'), web('manifest-cache')],
    [join(src, 'values/utf8-length.js'), web('utf8-length')],
  ]);

  const result = await build({
    absWorkingDir: root,
    entryPoints: [entryPoint],
    outfile,
    bundle: true,
    format: 'esm',
    platform: 'browser',
    target: 'es2024',
    minify: true,
    metafile: true,
    write: false,
    inject: [web('globals')],
    define: {
      global: 'globalThis',
      process: unsupportedProcess,
      'global.process': unsupportedProcess,
      'globalThis.process': unsupportedProcess,
    },
    plugins: [
      {
        name: 'web-platform',
        setup(builder) {
          builder.onResolve(
            { filter: /^(?:\.|node:|buffer$)/ },
            (args) => {
              const key = args.path.startsWith('.')
                ? resolve(dirname(args.importer), args.path)
                : args.path;
              if (key === join(src, 'web/aes.js')) {
                return { path: 'aes', namespace: 'web-crypto' };
              }
              const path = platform.get(key);
              if (path) {
                return { path };
              }
            },
          );
          builder.onLoad(
            { filter: /^aes$/, namespace: 'web-crypto' },
            () => ({
              // esbuild bundles this call and defers AES table initialization.
              contents: 'export const loadAes = () => ' +
                'require("@noble/ciphers/aes.js");',
              resolveDir: root,
              loader: 'js',
            }),
          );
        },
      },
    ],
  });

  const [bundle] = result.outputFiles;
  if (bundle.text.includes(unsupportedProcess)) {
    throw new Error('Unsupported Node process API in the web entry point');
  }

  for (const path of Object.keys(result.metafile.inputs)) {
    if (
      /node_modules\/(?:@aws-sdk|@smithy)\//.test(path) ||
      path.endsWith('.node')
    ) {
      throw new Error(`Server-only code in the web entry point: ${path}`);
    }
  }

  for (const output of Object.values(result.metafile.outputs)) {
    if (output.imports.length) {
      throw new Error('The web entry point must be standalone');
    }
  }

  const inputs = Object.values(result.metafile.outputs).flatMap((output) =>
    Object.keys(output.inputs),
  );
  const packages = new Set();
  for (const path of inputs) {
    const parts = path.replaceAll('\\', '/').split('/');
    const modules = parts.lastIndexOf('node_modules');
    if (modules < 0) {
      continue;
    }
    const end = modules + (parts[modules + 1]?.startsWith('@') ? 3 : 2);
    packages.add(resolve(root, parts.slice(0, end).join('/')));
  }
  const notices = await Promise.all(
    [...packages].map(async (directory) => {
      const { name, version } = JSON.parse(
        await readFile(join(directory, 'package.json'), 'utf8'),
      );
      const files = (await readdir(directory))
        .filter((file) => /^(?:license|notice)(?:\..+)?$/i.test(file))
        .sort();
      if (name === 'brotli' && !files.length) {
        const decoder = await readFile(
          join(directory, 'dec', 'decode.js'),
          'utf8',
        );
        return (
          name +
          '@' +
          version +
          '\n' +
          decoder.slice(0, decoder.indexOf('*/') + 2)
        );
      }
      if (!files.length) {
        throw new Error('Missing license for web dependency ' + name);
      }
      const contents = await Promise.all(
        files.map((file) => readFile(join(directory, file), 'utf8')),
      );
      return name + '@' + version + '\n' + contents.join('\n');
    }),
  );
  await mkdir(dirname(bundle.path), { recursive: true });
  await Promise.all([
    writeFile(bundle.path, bundle.contents),
    writeFile(bundle.path + '.LICENSE.txt', notices.sort().join('\n\n') + '\n'),
  ]);
}
