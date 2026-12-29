import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import {
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const cli = fileURLToPath(new URL('../dist/geo/cli.js', import.meta.url));
const manifest = JSON.parse(
  readFileSync(new URL('../package.json', import.meta.url), 'utf8'),
);
const point = (name, coordinates) => ({
  type: 'Feature',
  geometry: { type: 'Point', coordinates },
  properties: { name, country: 'GB' },
});
const cities = {
  type: 'FeatureCollection',
  features: [
    point('London', [-0.13, 51.51]),
    point('Edinburgh', [-3.19, 55.95]),
  ],
};
const input = JSON.stringify(cities);

function run(args, data = '', status = 0, cwd) {
  const result = spawnSync(process.execPath, [cli, ...args], {
    input: data,
    cwd,
    timeout: 15000,
  });
  assert.ifError(result.error);
  const err = result.stderr.toString();
  assert.equal(result.status, status, `${args.join(' ')}: ${err}`);
  if (status === 0) {
    assert.equal(err, '');
  } else {
    assert.doesNotMatch(err, /\n\s+at |UnhandledPromiseRejection/);
  }
  return { out: result.stdout, err };
}
const json = (args, data) => JSON.parse(run(args, data).out.toString());

test('standalone and command help explain the options that apply', () => {
  assert.equal(manifest.bin.geoparquet, 'dist/geo/cli.js');
  const help = run(['--help']).out.toString();
  assert.match(help, /Usage: geoparquet/);
  assert.match(help, /--version/);
  assert.match(help, /--help/);
  assert.match(help, /Examples:\n  geoparquet info/);
  assert.equal(run(['-h']).out.toString(), help);
  assert.equal(run([]).out.toString(), help);
  assert.equal(
    run(['--version']).out.toString(),
    `geoparquet ${manifest.version}\n`,
  );
  const preview = run(['preview', '--help']).out.toString();
  assert.match(preview, /--bbox/);
  assert.doesNotMatch(preview, /--compression/);
  assert.equal(run(['help', 'preview']).out.toString(), preview);
});

test('binary stdin and stdout remain clean across conversion, inspection and full validation', () => {
  const bytes = run(
    ['from-geojson', '-', '-o', '-', '--compression', 'gzip'],
    input,
  ).out;
  assert.equal(bytes.subarray(0, 4).toString(), 'PAR1');
  assert.equal(bytes.subarray(-4).toString(), 'PAR1');
  const report = json(['info', '--json'], bytes);
  assert.equal(report.rowCount, '2');
  assert.equal(report.geo.version, '1.1.0');
  assert.equal(report.geo.columns[report.geo.primary_column].encoding, 'WKB');
  assert.match(run(['info', '-'], bytes).out.toString(), /Rows: 2/);
  assert.equal(json(['validate', '-', '--json'], bytes).valid, true);
  assert.deepEqual(json(['to-geojson', '-'], bytes), cities);
  const invalid = run(['validate', '--json'], 'bad parquet', 1);
  assert.equal(JSON.parse(invalid.out.toString()).valid, false);
  assert.match(invalid.err, /geoparquet: /);
});

test('file conversions preserve the input and support native geometry, filtering and projection', (t) => {
  const cwd = mkdtempSync(join(tmpdir(), 'geoparquet-cli-'));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  const write = [
    'from-geojson',
    'cities.geojson',
    '-o',
    'cities.parquet',
    '--encoding',
    'native',
    '--covering=extent',
    '--geometry-column',
    'geom',
    '--geo-version',
    '1.1',
  ];
  writeFileSync(join(cwd, 'cities.geojson'), input);
  assert.equal(run(write, '', 0, cwd).out.length, 0);
  const info = JSON.parse(
    run(['info', '--json', 'cities.parquet'], '', 0, cwd).out,
  );
  assert.equal(info.geo.primary_column, 'geom');
  assert.equal(info.geo.columns.geom.encoding, 'point');
  assert.ok(info.columns.includes('extent'));
  const output = run(
    [
      'to-geojson',
      'cities.parquet',
      '--bbox',
      '-4,54,-2,56',
      '--columns',
      'name',
      '--geometry-column',
      'geom',
      '--limit',
      '1',
      '-o',
      'north.geojson',
      '--pretty',
    ],
    '',
    0,
    cwd,
  );
  assert.equal(output.out.length, 0);
  const selected = JSON.parse(readFileSync(join(cwd, 'north.geojson')));
  assert.equal(selected.features.length, 1);
  assert.deepEqual(selected.features[0].properties, { name: 'Edinburgh' });
  assert.deepEqual(
    selected.features[0].geometry,
    cities.features[1].geometry,
  );
  assert.match(run(write, '', 1, cwd).err, /--force/);
  run([...write, '--force'], '', 0, cwd);
  const previous = readFileSync(join(cwd, 'cities.parquet'));
  assert.match(
    run(['from-geojson', '-o', 'cities.parquet', '--force'], '{bad', 1, cwd)
      .err,
    /Invalid GeoJSON/,
  );
  assert.deepEqual(readFileSync(join(cwd, 'cities.parquet')), previous);
  assert.match(
    run(
      ['to-geojson', 'cities.parquet', '--force', '-o', 'cities.parquet'],
      '',
      1,
      cwd,
    ).err,
    /same file/,
  );
  assert.deepEqual(readdirSync(cwd).sort(), [
    'cities.geojson',
    'cities.parquet',
    'north.geojson',
  ]);
});

test('preview limits the filtered features and writes valid JSON for empty selections', () => {
  const features = Array.from({ length: 13 }, (_, i) =>
    point(String(i), [i, 51]),
  );
  const bytes = run(
    ['from-geojson', '--covering'],
    JSON.stringify({ type: 'FeatureCollection', features }),
  ).out;
  assert.equal(json(['preview'], bytes).features.length, 10);
  assert.equal(
    json(['preview', '--json', '--bbox=10,50,14,52', '--limit', '1'], bytes)
      .features[0].properties.name,
    '10',
  );
  assert.deepEqual(
    json(['to-geojson', '--bbox=40,50,45,53', '--pretty'], bytes).features,
    [],
  );
});

test('invalid flags fail before opening inputs and point to the relevant help', () => {
  for (const [args, message] of [
    [['--unknown-cli-option'], /Unknown option/],
    [['unknown'], /Unknown command/],
    [['info', '--columns', 'a'], /--columns/],
    [['validate', '--limit', '0'], /--limit/],
    [['to-geojson', '--bbox', '1,,2,3'], /--bbox/],
    [['to-geojson', '--bbox', '0,1,2,0'], /--bbox/],
    [['from-geojson', '--geo-version', '1.0', '--covering'], /--covering/],
    [
      ['from-geojson', '--geo-version', '2.0', '--encoding', 'native'],
      /--encoding/,
    ],
    [['preview', '--limit', '-1'], /--limit/],
    [['preview', '--columns', 'name,name'], /--columns/],
    [['from-geojson', '--compression', 'zip'], /--compression/],
    [['from-geojson', '--orientation', 'clockwise'], /--orientation/],
    [['from-geojson', '--edges', 'karney'], /--geo-version 2.0/],
    [['from-geojson', '--edges', 'angular'], /--edges/],
    [['from-geojson', '--epoch', 'April'], /--epoch/],
    [['from-geojson', '--geo-version', '3.0'], /--geo-version/],
    [['from-geojson', '--encoding', 'wkt'], /--encoding/],
    [['from-geojson', '--force'], /--force/],
    [['from-geojson', '-o', 'one', '--output', 'two'], /only once/],
  ]) {
    const result = run(args, '', 2);
    assert.equal(result.out.length, 0);
    assert.match(result.err, message);
    assert.match(result.err, /--help for usage/);
  }
});

test('explicit 1.0 and 2.0 versions round trip arbitrary feature ids and null geometries', () => {
  const collection = {
    type: 'FeatureCollection',
    features: [
      { ...cities.features[0], id: 'west' },
      { type: 'Feature', id: 3, properties: null, geometry: null },
    ],
  };
  for (const version of ['1.0.0', '2.0.0']) {
    const bytes = run(
      ['from-geojson', '--geo-version', version, '--encoding', 'wkb'],
      JSON.stringify(collection),
    ).out;
    assert.equal(json(['validate', '--json'], bytes).geo.version, version);
    assert.deepEqual(json(['to-geojson'], bytes), collection);
  }
});

test('a generated covering column preserves a property named bbox', () => {
  const feature = { ...cities.features[0], properties: { bbox: 'London' } };
  const collection = { type: 'FeatureCollection', features: [feature] };
  const data = JSON.stringify(collection);
  const bytes = run(['from-geojson', '--covering'], data).out;
  assert.deepEqual(json(['to-geojson', '--json'], bytes), collection);
  const report = json(['info', '--json'], bytes);
  const column = report.geo.columns[report.geo.primary_column];
  assert.notEqual(column.covering.bbox.xmin[0], 'bbox');
  const conflict = run(['from-geojson', '--covering=bbox'], data, 1);
  assert.match(conflict.err, /covering/i);
  assert.equal(conflict.out.length, 0);
});

test('explicit CRS, epoch, edges and orientation are visible to readers', (t) => {
  const cwd = mkdtempSync(join(tmpdir(), 'geo-crs-'));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  const crs = {
    type: 'GeographicCRS',
    name: 'WGS 84 longitude-latitude',
    datum: {
      type: 'GeodeticReferenceFrame',
      name: 'World Geodetic System 1984',
      ellipsoid: {
        name: 'WGS 84',
        semi_major_axis: 6378137,
        inverse_flattening: 298.257223563,
      },
    },
    coordinate_system: {
      subtype: 'ellipsoidal',
      axis: [
        {
          name: 'Longitude',
          abbreviation: 'Lon',
          direction: 'east',
          unit: 'degree',
        },
        {
          name: 'Latitude',
          abbreviation: 'Lat',
          direction: 'north',
          unit: 'degree',
        },
      ],
    },
    id: { authority: 'OGC', code: 'CRS84' },
  };
  writeFileSync(join(cwd, 'crs.json'), JSON.stringify(crs));
  const bytes = run(
    [
      'from-geojson',
      '--geo-version',
      '2.0',
      '--crs',
      'crs.json',
      '--epoch',
      '2024.5',
      '--edges',
      'karney',
      '--orientation',
      'counterclockwise',
    ],
    input,
    0,
    cwd,
  ).out;
  const info = json(['validate', '--json'], bytes);
  const column = info.geo.columns[info.geo.primary_column];
  assert.deepEqual(column.crs, crs);
  assert.equal(column.epoch, 2024.5);
  assert.equal(column.edges, 'karney');
  assert.equal(column.orientation, 'counterclockwise');
  assert.deepEqual(json(['to-geojson'], bytes), cities);
  assert.match(run(['info'], bytes).out.toString(), /Edges: karney/);
  const unknown = run(['from-geojson', '--crs', 'null'], input).out;
  assert.equal(
    json(['info', '--json'], unknown).geo.columns.geometry.crs,
    null,
  );
  const collision = run(
    ['from-geojson', '--crs', 'crs.json', '--force', '-o', 'crs.json'],
    input,
    1,
    cwd,
  );
  assert.match(collision.err, /same file/);
  assert.deepEqual(JSON.parse(readFileSync(join(cwd, 'crs.json'))), crs);
  writeFileSync(join(cwd, 'bad.json'), '{bad');
  const invalid = run(['from-geojson', '--crs', 'bad.json'], input, 1, cwd);
  assert.match(invalid.err, /Invalid PROJJSON/);
  assert.equal(invalid.out.length, 0);
});
