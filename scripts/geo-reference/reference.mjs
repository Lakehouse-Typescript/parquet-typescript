import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { mkdtempSync, writeFileSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { decimal, field, tableToIPC, tableFromIPC, timestamp } from 'arrow-typescript'
import { geometryTable, geometryRows, geometryInfo, encodeWKB } from 'arrow-typescript/geo'
import { toGeoParquet, fromGeoParquet } from 'parquet-typescript/arrow'

const folder = mkdtempSync(join(tmpdir(), 'geoarrow-compare-'))
const entries = []
const max = (1n << 63n) - 1n
try {
  for (const dimensions of ['XY', 'XYZ', 'XYM', 'XYZM']) {
    const point = (x, y) => [
      x,
      y,
      ...(dimensions.includes('Z') ? [8] : []),
      ...(dimensions.includes('M') ? [7] : []),
    ]
    const a = point(3, -2),
      b = point(6, 2),
      c = point(9, 0),
      ring = [a, b, c, a]
    for (const [type, coordinates] of Object.entries({
      Point: a,
      LineString: [a, b, c],
      Polygon: [ring],
      MultiPoint: [a, b],
      MultiLineString: [
        [a, b],
        [b, c],
      ],
      MultiPolygon: [[ring]],
    })) {
      const shape = { type, coordinates, ...(dimensions === 'XYM' ? { dimensions } : {}) }
      for (const layout of ['separated', 'interleaved']) {
        const encoding = type.toLowerCase()
        const data = [
          { id: max, geometry: shape },
          { id: max - 1n, geometry: null },
        ]
        const t = geometryTable(data, {
          dimensions,
          encoding,
          layout,
          metadata: { crs: 'OGC:CRS84', crs_type: 'authority_code' },
        })
        const index = entries.length
        writeFileSync(join(folder, index + '.arrow'), tableToIPC(t, 'file'))
        const wkb = Buffer.from(encodeWKB(shape)).toString('hex')
        entries.push({ shape, encoding, dimensions, layout, wkb })
      }
    }
  }
  const special = [
    { id: max, geometry: { type: 'Point', coordinates: [] } },
    { id: max - 1n, geometry: null },
    {
      id: -max - 1n,
      geometry: {
        type: 'LineString',
        coordinates: [
          [1, 2],
          [3, 4],
        ],
      },
    },
  ]
  const readings = [
    { amount: -(10n ** 26n) + 1n, observed: -1n, geometry: { type: 'Point', coordinates: [7, 53] } },
    { amount: 9007199254740993n, observed: -1000001n, geometry: null },
    { amount: 1n, observed: 1n, geometry: null },
    { amount: null, observed: null, geometry: null },
  ]
  const fields = [field('amount', decimal(26, 4)), field('observed', timestamp('us', 'UTC'))]
  const input = geometryTable(readings, { fields, encoding: 'point' })
  writeFileSync(join(folder, 'readings.parquet'), toGeoParquet(input, { rowGroupSize: 2 }))
  writeFileSync(join(folder, 'entries.json'), JSON.stringify(entries))
  writeFileSync(join(folder, 'input.parquet'), toGeoParquet(geometryTable(special)))
  execFileSync(
    process.env.PYTHON ?? 'python3',
    [fileURLToPath(new URL('./reference.py', import.meta.url)), folder],
    { stdio: 'inherit' },
  )
  for (const [index, entry] of entries.entries()) {
    const t = tableFromIPC(readFileSync(join(folder, index + '.stream')))
    const { encoding, dimensions, layout } = geometryInfo(t)
    assert.deepEqual([encoding, dimensions, layout], [entry.encoding, entry.dimensions, entry.layout])
    assert.deepEqual(geometryRows(t), [
      { id: max, geometry: entry.shape },
      { id: max - 1n, geometry: null },
    ])
  }
  const result = await fromGeoParquet(readFileSync(join(folder, 'output.parquet')))
  assert.deepEqual(geometryRows(result), special)
  const returned = await fromGeoParquet(readFileSync(join(folder, 'readings-return.parquet')))
  assert.deepEqual(returned.schema.fields.slice(0, 2), fields)
  assert.deepEqual(geometryRows(returned), readings)
  console.log('Verified', entries.length, 'native IPC round trips, mixed WKB, DECIMAL and UTC microseconds')
} finally {
  rmSync(folder, { recursive: true, force: true })
}
