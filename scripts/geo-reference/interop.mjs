import assert from 'node:assert/strict'
import { geometryTable, geometryRows, geometryInfo, decodeWKB, encodeWKB } from 'arrow-typescript/geo'
import { toGeoParquet, fromGeoParquet } from 'parquet-typescript/arrow'
import { readGeoParquetRows, writeGeoParquetRows, validateGeoParquet } from 'parquet-typescript'
import { tableFromIPC, tableToIPC } from 'arrow-typescript'
import { fromWKT, toWKB, fromWKB } from 'geos-typescript/io'
import { area, intersection } from 'geos-typescript'

const shapes = [
  'POINT (1 2)',
  'LINESTRING (0 0, 2 1)',
  'POLYGON ((0 0, 3 0, 3 3, 0 3, 0 0))',
  'MULTIPOINT ((1 2),(2 3))',
  'MULTILINESTRING ((1 2, 3 4))',
  'MULTIPOLYGON (((0 0, 3 0, 3 3, 0 0)))',
]
for (const wkt of shapes) {
  const original = fromWKT(wkt)
  const g = decodeWKB(toWKB(original, { flavor: 'iso', byteOrder: 'big' }))
  assert.deepEqual(fromWKB(encodeWKB(g)), original)
  const data = [
    { id: 9007199254740993n, location: g },
    { id: -9223372036854775808n, location: null },
  ]
  for (const encoding of ['WKB', g.type.toLowerCase()]) {
    const source = writeGeoParquetRows(data, { encoding, geometryColumn: 'location', covering: true })
    const table = await fromGeoParquet(source)
    assert.deepEqual(geometryRows(table), data)
    assert.equal(geometryInfo(table).metadata.crs, 'OGC:CRS84')
    const bytes = toGeoParquet(tableFromIPC(tableToIPC(table, 'file', { compression: 'lz4' })))
    const result = await validateGeoParquet(bytes)
    assert.equal(result.rowCount, 2n)
    assert.deepEqual(await readGeoParquetRows(bytes), data)
  }
}
const clip = fromWKT('POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))')
const clipped = await intersection(fromWKT(shapes[2]), clip)
const result = geometryRows(
  await fromGeoParquet(toGeoParquet(geometryTable([{ geometry: clipped }], { encoding: 'polygon' }))),
)
assert.equal(await area(result[0].geometry), 4)
console.log('GEOS, Arrow IPC and GeoParquet agreed on 12 round trips and a clipped area of 4')
