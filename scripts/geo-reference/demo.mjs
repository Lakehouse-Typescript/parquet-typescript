import { tableFromIPC, tableToIPC } from 'arrow-typescript'
import { geometryTable, geometryRows, geometryInfo } from 'arrow-typescript/geo'
import { toGeoParquet, fromGeoParquet } from 'parquet-typescript/arrow'

const rows = [
  { id: 9007199254740993n, geometry: { type: 'Point', coordinates: [13.405, 52.52] } },
  { id: 9007199254740994n, geometry: { type: 'Point', coordinates: [] } },
  { id: 9007199254740995n, geometry: null },
]
const places = geometryTable(rows, {
  encoding: 'point',
  metadata: { crs: 'OGC:CRS84', crs_type: 'authority_code' },
})
const message = tableToIPC(places, 'stream')
const bytes = toGeoParquet(tableFromIPC(message))
const restored = await fromGeoParquet(bytes, { encoding: 'point' })
console.log(geometryInfo(restored).metadata.crs)
for (const row of geometryRows(restored))
  console.log(
    String(row.id),
    row.geometry === null ? 'missing' : row.geometry.coordinates.join(', ') || 'empty',
  )
