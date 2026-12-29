#!/usr/bin/env node
import { createRequire } from 'node:module';
import type { inspectGeoParquet } from '../index.js';
import { loadCrs, loadGeoJSON, save, withParquetInput } from './cli-io.js';
import {
  help,
  isCommand,
  parseCommand,
  selection,
  isUsageError,
  writing,
  type Flags,
} from './cli-options.js';

function json(value: unknown, pretty = false) {
  return JSON.stringify(
    value,
    (_, item: unknown) => {
      if (typeof item === 'bigint') {
        return item.toString();
      }
      if (item instanceof Map || item instanceof Uint8Array) {
        return [...item];
      }
      return item;
    },
    pretty ? 2 : undefined,
  );
}

type Info = Awaited<ReturnType<typeof inspectGeoParquet>>;

function summary(info: Info, validated: boolean) {
  const { geo, rowCount, rowGroups, columns } = info;
  const format = geo.synthesized
    ? 'Native geospatial Parquet'
    : 'GeoParquet ' + geo.version;
  const lines = [
    (validated ? 'Valid ' : '') + format,
    `Rows: ${rowCount}`,
    `Row groups: ${rowGroups}`,
    `Columns: ${columns.join(', ')}`,
    `Primary geometry: ${geo.primary_column}`,
  ];
  for (const [key, column] of Object.entries(geo.columns)) {
    lines.push('', `${key} (${column.encoding})`);
    if (column.geometry_types?.length) {
      lines.push('  Types: ' + column.geometry_types.join(', '));
    }
    if (column.bbox) {
      lines.push('  Bounds: ' + column.bbox.join(', '));
    }
    const crs = column.crs;
    let label: unknown = column.parquetCrs ?? 'OGC:CRS84 (default)';
    if (crs === null) {
      label = 'Unspecified';
    } else if (crs) {
      label = crs.name ?? json(crs);
    }
    lines.push('  CRS: ' + label);
    if (column.epoch !== undefined) {
      lines.push('  Epoch: ' + column.epoch);
    }
    if (column.edges) {
      lines.push('  Edges: ' + column.edges);
    }
    if (column.orientation) {
      lines.push('  Orientation: ' + column.orientation);
    }
    if (column.covering) {
      lines.push('  Covering: ' + json(column.covering));
    }
  }
  return lines.join('\n');
}

async function* collection(
  features: AsyncIterable<unknown>,
  pretty: boolean,
) {
  const start = pretty
    ? '{\n  "type": "FeatureCollection",\n  "features": ['
    : '{"type":"FeatureCollection","features":[';
  let first = true;
  for await (const feature of features) {
    const row = json(feature, pretty);
    yield (
      (first ? start : ',') +
      (pretty ? '\n    ' + row.replaceAll('\n', '\n    ') : row)
    );
    first = false;
  }
  if (first) {
    yield start;
  } else if (pretty) {
    yield '\n  ';
  }
  yield pretty ? ']\n}\n' : ']}\n';
}

function message(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

async function report(input: string, validate: boolean, values: Flags) {
  const { inspectGeoParquet, validateGeoParquet } =
    await import('../index.js');
  const asJson = values.json || values.pretty;
  let info: Info;
  try {
    info = await withParquetInput(
      input,
      validate ? validateGeoParquet : inspectGeoParquet,
    );
  } catch (error) {
    if (validate && asJson) {
      process.stdout.write(
        json({ valid: false, error: message(error) }, values.pretty) + '\n',
      );
    }
    throw error;
  }
  const output = asJson
    ? json(validate ? { ...info, valid: true } : info, values.pretty)
    : summary(info, validate);
  process.stdout.write(output + '\n');
}

async function main(argv: string[]) {
  const request = parseCommand(argv);
  if (request.action === 'version') {
    const { version } = createRequire(import.meta.url)(
      '#package-metadata',
    ) as {
      version: string;
    };
    process.stdout.write(`geoparquet ${version}\n`);
    return;
  }
  if (request.action === 'help') {
    process.stdout.write(help(request.command));
    return;
  }
  const { command, input, output, values } = request;
  if (command === 'info' || command === 'validate') {
    return report(input, command === 'validate', values);
  }
  if (command === 'from-geojson') {
    const options = writing(values);
    if (values.crs) {
      options.crs = await loadCrs(values.crs);
    }
    const { writeGeoParquet } = await import('../index.js');
    async function* encode() {
      yield writeGeoParquet(await loadGeoJSON(input), options);
    }
    return save(input, output, !!values.force, encode(), values.crs);
  }
  const preview = command === 'preview';
  const options = selection(values, preview);
  const { streamGeoParquet } = await import('../index.js');
  return withParquetInput(input, async (source) => {
    const rows = streamGeoParquet(source, options);
    return save(
      input,
      output,
      !!values.force,
      collection(rows, values.pretty ?? (preview && !values.json)),
    );
  });
}

main(process.argv.slice(2)).catch((error: unknown) => {
  const code = (error as NodeJS.ErrnoException)?.code;
  if (code === 'EPIPE') {
    return;
  }
  const usage = isUsageError(error);
  const detail = message(error).split(
    '. To specify a positional argument',
  )[0];
  const command = process.argv[2];
  const target = isCommand(command) ? 'geoparquet ' + command : 'geoparquet';
  const hint = usage ? `\nRun ${target} --help for usage.` : '';
  process.stderr.write(`geoparquet: ${detail}${hint}\n`);
  process.exitCode = usage ? 2 : 1;
});
