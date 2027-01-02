import { parseArgs } from 'node:util';
import type {
  GeoEdges,
  GeoEncoding,
  GeoParquetReadOptions,
  GeoParquetWriteOptions,
} from './index.js';
import type { ParquetWriteOptions } from '../public-write.js';

const name = 'geoparquet';
const commands = {
  info: 'Read the schema and spatial metadata from the footer',
  validate: 'Check metadata and scan every geometry',
  preview: 'Show the first 10 matching features as GeoJSON',
  'from-geojson': 'Encode a GeoJSON FeatureCollection as GeoParquet',
  'to-geojson': 'Stream matching features as a GeoJSON FeatureCollection',
};
type Command = keyof typeof commands;
export function isCommand(value?: string): value is Command {
  return value !== undefined && Object.hasOwn(commands, value);
}
const examples: Record<Command, string> = {
  info: 'info cities.parquet --json',
  validate: 'validate cities.parquet',
  preview: 'preview cities.parquet --columns name,population --limit 3',
  'from-geojson': 'from-geojson cities.geojson -o cities.parquet --covering',
  'to-geojson': 'to-geojson cities.parquet --bbox -10,35,30,60 -o eu.json',
};

const readFlags = ['bbox', 'columns', 'limit', 'geometry-column'];
const writeFlags = [
  'geo-version',
  'encoding',
  'geometry-column',
  'covering',
  'compression',
  'crs',
  'edges',
  'epoch',
  'orientation',
];
const outputFlags = ['output', 'force'];
const allowed: Record<Command, string[]> = {
  info: ['json', 'pretty'],
  validate: ['json', 'pretty'],
  preview: [...readFlags, ...outputFlags, 'pretty', 'json'],
  'to-geojson': [...readFlags, ...outputFlags, 'pretty', 'json'],
  'from-geojson': [...writeFlags, ...outputFlags],
};

export function help(command?: Command) {
  const show = (option: string) =>
    !command || allowed[command].includes(option);
  const sections = [
    `Usage: ${name} ${command ?? '<command>'} [input] [options]`,
    command
      ? commands[command] + '.'
      : 'Commands:\n' +
        Object.entries(commands)
          .map(([key, text]) => '  ' + key.padEnd(17) + text)
          .join('\n'),
    'Use - or omit the input to read stdin. Output goes to stdout by default.',
  ];
  if (show('bbox')) {
    sections.push(`Selection (preview, to-geojson):
  --bbox W,S,E,N         Match feature bounds in the file CRS, inclusively
  --columns LIST         Project comma-separated property names
  --limit N              Return at most N matching features`);
  }
  if (show('geo-version')) {
    sections.push(`Encoding (from-geojson):
  --geo-version VERSION  Write 1.0, 1.1 (default) or 2.0
  --encoding TYPE        wkb (default) or 1.1 native geometry encodings
                         native (infer), point, linestring,
                         polygon, multipoint, multilinestring or multipolygon
  --covering[=NAME]      Add a bbox column for filtering (1.1 and 2.0)
  --compression CODEC    snappy, gzip, zstd, brotli, lzo, lz4, lz4_raw,
                         uncompressed
  --crs PATH             Tag coordinates with PROJJSON, or null for unknown
                         Coordinates are preserved as supplied
  --edges METHOD         planar (default), spherical, or in 2.0 also
                         vincenty, thomas, andoyer, karney
  --epoch YEAR           Decimal coordinate epoch, e.g. 2024.5
  --orientation ORDER    Verify counterclockwise exterior rings
                         with --orientation counterclockwise`);
  }
  sections.push(
    [
      'Options:',
      show('geometry-column') &&
        '  --geometry-column NAME  Select the geometry column',
      show('output') &&
        '  -o, --output PATH       Write to a file or - for stdout',
      show('force') &&
        '  --force                 Replace the file after success',
      show('json') && '  --json                  Print machine-readable JSON',
      show('pretty') && '  --pretty                Indent JSON output',
      '  -h, --help              Show help for the command',
      '  -V, --version           Print the installed version',
    ]
      .filter(Boolean)
      .join('\n'),
  );
  const samples = command ? [examples[command]] : Object.values(examples);
  sections.push(
    (command ? 'Example:' : 'Examples:') +
      samples.map((line) => `\n  ${name} ${line}`).join(''),
  );
  return sections.join('\n\n') + '\n';
}

class UsageError extends Error {}

export function isUsageError(error: unknown) {
  return (
    error instanceof UsageError ||
    (error instanceof TypeError &&
      'code' in error &&
      typeof error.code === 'string' &&
      error.code.startsWith('ERR_PARSE_ARGS_'))
  );
}

function normalize(argv: string[]) {
  const args: string[] = [];
  let automaticCovering = false;
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]!;
    if (arg === '--') {
      args.push(...argv.slice(i));
      break;
    }
    if (arg === '--covering') {
      automaticCovering = true;
      args.push('--covering=bbox');
    } else if (
      (arg === '--bbox' || arg === '--limit') &&
      /^-(?:\d|\.)/.test(argv[i + 1] ?? '')
    ) {
      args.push(arg + '=' + argv[++i]);
    } else {
      args.push(arg);
    }
  }
  return { args, automaticCovering };
}

function parse(argv: string[]) {
  const { args, automaticCovering } = normalize(argv);
  const text = { type: 'string' } as const;
  const flag = { type: 'boolean' } as const;
  const parsed = parseArgs({
    args,
    allowPositionals: true,
    tokens: true,
    options: {
      help: { ...flag, short: 'h' },
      version: { ...flag, short: 'V' },
      json: flag,
      pretty: flag,
      output: { ...text, short: 'o' },
      force: flag,
      bbox: text,
      columns: text,
      limit: text,
      'geometry-column': text,
      'geo-version': text,
      encoding: text,
      covering: text,
      compression: text,
      crs: text,
      edges: text,
      epoch: text,
      orientation: text,
    },
  });
  const seen = new Set<string>();
  for (const token of parsed.tokens) {
    if (token.kind !== 'option') {
      continue;
    }
    if (seen.has(token.name)) {
      throw new UsageError(`Specify --${token.name} only once`);
    }
    if (token.value !== undefined && !token.value.trim()) {
      throw new UsageError(`Expected a value for --${token.name}`);
    }
    seen.add(token.name);
  }
  return {
    positionals: parsed.positionals,
    values: {
      ...parsed.values,
      ...(automaticCovering && { covering: true }),
    },
  };
}

export type Flags = ReturnType<typeof parse>['values'];

export function selection(
  options: Flags,
  preview: boolean,
): GeoParquetReadOptions {
  const { bbox, columns, limit } = options;
  const result: GeoParquetReadOptions = {};
  if (options['geometry-column']) {
    result.geometryColumn = options['geometry-column'];
  }
  if (bbox !== undefined) {
    const parts = bbox.split(',').map((value) => value.trim());
    if (
      parts.length !== 4 ||
      parts.some((value) => !value || !Number.isFinite(Number(value)))
    ) {
      throw new UsageError('Expected four finite numbers for --bbox W,S,E,N');
    }
    const [west, south, east, north] = parts.map(Number);
    if (south! > north!) {
      throw new UsageError('Expected south <= north for --bbox');
    }
    result.bbox = [west!, south!, east!, north!];
  }
  if (columns !== undefined) {
    const names = columns.split(',').map((value) => value.trim());
    if (names.includes('') || new Set(names).size !== names.length) {
      throw new UsageError('Expected distinct property names for --columns');
    }
    result.columns = names;
  }
  if (limit !== undefined) {
    if (!/^\d+$/.test(limit) || !Number.isSafeInteger(Number(limit))) {
      throw new UsageError(
        'Expected a non-negative safe integer for --limit',
      );
    }
    result.limit = Number(limit);
  } else if (preview) {
    result.limit = 10;
  }
  return result;
}

const compressions = [
  'uncompressed',
  'snappy',
  'gzip',
  'zstd',
  'brotli',
  'lzo',
  'lz4',
  'lz4_raw',
] as const satisfies readonly ParquetWriteOptions['compression'][];
const encodings = [
  'WKB',
  'native',
  'point',
  'linestring',
  'polygon',
  'multipoint',
  'multilinestring',
  'multipolygon',
] as const satisfies readonly (GeoEncoding | 'native')[];
const versions = ['1.0.0', '1.1.0', '2.0.0'] as const;

const edgeMethods = [
  'planar',
  'spherical',
  'vincenty',
  'thomas',
  'andoyer',
  'karney',
] as const satisfies readonly GeoEdges[];

function coordinates(options: Flags, result: GeoParquetWriteOptions) {
  if (options.edges) {
    const edges = edgeMethods.find((method) => method === options.edges);
    if (!edges) {
      throw new UsageError(
        'Expected --edges to be one of ' + edgeMethods.join(', '),
      );
    }
    if (
      result.version !== '2.0.0' &&
      edges !== 'planar' &&
      edges !== 'spherical'
    ) {
      throw new UsageError(`--edges ${edges} requires --geo-version 2.0`);
    }
    result.edges = edges;
  }
  if (options.epoch) {
    const epoch = Number(options.epoch);
    if (
      !/^[+-]?\d+(?:\.\d+)?$/.test(options.epoch) ||
      !Number.isFinite(epoch)
    ) {
      throw new UsageError('Expected a decimal year for --epoch');
    }
    result.epoch = epoch;
  }
  if (options.orientation) {
    if (options.orientation !== 'counterclockwise') {
      throw new UsageError('Expected --orientation counterclockwise');
    }
    result.orientation = options.orientation;
  }
}

export function writing(options: Flags): GeoParquetWriteOptions {
  const result: GeoParquetWriteOptions = {};
  if (options['geometry-column']) {
    result.geometryColumn = options['geometry-column'];
  }
  if (options.covering) {
    result.covering = options.covering;
  }
  if (options['geo-version']) {
    const requested = options['geo-version'];
    const version = versions.find(
      (value) => value === requested || value === requested + '.0',
    );
    if (!version) {
      throw new UsageError('Expected 1.0, 1.1 or 2.0 for --geo-version');
    }
    result.version = version;
  }
  if (options.encoding) {
    const encoding = encodings.find(
      (value) => value.toLowerCase() === options.encoding?.toLowerCase(),
    );
    if (!encoding) {
      throw new UsageError(
        `Expected one of ${encodings.join(', ')} for --encoding`,
      );
    }
    result.encoding = encoding;
  }
  if (options.compression) {
    const codec = compressions.find((value) => value === options.compression);
    if (!codec) {
      throw new UsageError(
        `Expected one of ${compressions.join(', ')} for --compression`,
      );
    }
    result.compression = codec;
  }

  if (
    result.version &&
    result.version !== '1.1.0' &&
    result.encoding &&
    result.encoding !== 'WKB'
  ) {
    throw new UsageError('Native --encoding requires --geo-version 1.1');
  }
  if (result.version === '1.0.0' && result.covering) {
    throw new UsageError('--covering requires --geo-version 1.1 or 2.0');
  }
  coordinates(options, result);
  return result;
}

export function parseCommand(argv: string[]) {
  const { values, positionals } = parse(argv);
  if (values.version) {
    if (argv.length !== 1) {
      throw new UsageError(
        'Use --geo-version to choose a GeoParquet file version',
      );
    }
    return { action: 'version' } as const;
  }
  const helpCommand = positionals[0] === 'help';
  const [command, input = '-', ...extra] = helpCommand
    ? positionals.slice(1)
    : positionals;
  if (command !== undefined && !isCommand(command)) {
    throw new UsageError(`Unknown command ${JSON.stringify(command)}`);
  }
  if (!argv.length || values.help || helpCommand) {
    return { action: 'help', command } as const;
  }
  if (!command) {
    throw new UsageError('Expected a command');
  }
  if (extra.length) {
    throw new UsageError('Expected one input. Use -o PATH for output.');
  }
  for (const key of Object.keys(values)) {
    if (!allowed[command].includes(key)) {
      throw new UsageError(`--${key} does not apply to ${command}`);
    }
  }
  const output = values.output ?? '-';
  if (values.force && output === '-') {
    throw new UsageError('--force requires -o PATH');
  }
  if (input === '-' && process.stdin.isTTY) {
    throw new UsageError('Provide an input file or pipe data to stdin');
  }
  if (command === 'from-geojson' && output === '-' && process.stdout.isTTY) {
    throw new UsageError('Choose -o PATH or pipe binary output to a file');
  }
  return { action: 'run', command, values, input, output } as const;
}
