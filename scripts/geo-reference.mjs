import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  readGeoParquet, validateGeoParquet, writeGeoParquet,
} from 'parquet-typescript';

const directory = mkdtempSync(join(tmpdir(), 'geoparquet-'));
const script = fileURLToPath(new URL('./geo-reference.py', import.meta.url));
function reference(mode) {
  return execFileSync(process.env.PYTHON ?? 'python3', [
    '-B', script, mode, directory,
  ], { encoding: 'utf8' });
}

try {
  const matches = JSON.parse(reference('write'));
  for (const [name, expected] of Object.entries(matches)) {
    const input = readFileSync(join(directory, name + '.parquet'));
    const { geo } = await validateGeoParquet(input);
    const { encoding, crs } = geo.columns.geometry;
    const collection = await readGeoParquet(input);
    const output = writeGeoParquet(collection, {
      version: geo.version, encoding, crs, covering: geo.version !== '1.0.0',
    });
    await validateGeoParquet(output);
    for (const file of [input, output]) {
      const { features } = await readGeoParquet(file, {
        bbox: [-1, -1, 4, 4], columns: ['label'],
      });
      const labels = features.map(feature => feature.properties.label);
      assert.deepEqual(labels, expected, name);
    }
    writeFileSync(join(directory, name + '.out'), output);
  }
  reference('check');
  console.log(`Verified ${Object.keys(matches).length} GeoParquet round trips`);
} finally {
  rmSync(directory, { recursive: true, force: true });
}
