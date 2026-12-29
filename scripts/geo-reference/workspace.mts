import { decimal, field, tableToIPC, tableFromIPC, timestamp } from 'arrow-typescript'
import { geometryTable, geometryRows, type Geometry } from 'arrow-typescript/geo'
import { fromGeoParquet, toGeoParquet } from 'parquet-typescript/arrow'
const point: Geometry = { type: 'Point', coordinates: [2, 3] }
const id = 9223372036854775807n
const amount = -(10n ** 26n) + 1n
const t = geometryTable([{ id, amount, observed: -1n, shape: point }], {
  column: 'shape',
  fields: [field('id', 'int64'), field('amount', decimal(26, 4)), field('observed', timestamp('us', 'UTC'))],
  encoding: 'point',
})
const decoded = tableFromIPC(tableToIPC(t))
const again = await fromGeoParquet(toGeoParquet(decoded))
const row = geometryRows(again)[0]
if (row?.id !== id || row.amount !== amount || row.observed !== -1n) {
  throw new Error('Attribute mismatch')
}
import { point as location } from 'geos-typescript/io'
import { readGeoParquetRows } from 'parquet-typescript'
const marker: Geometry = location(1, 2)
if ((await readGeoParquetRows(toGeoParquet(geometryTable([{ geometry: marker }])))).length !== 1) {
  throw new Error('GeoParquet row mismatch')
}
const [record] = await readGeoParquetRows(toGeoParquet(decoded))
if (record?.amount !== '-9999999999999999999999.9999' || record.observed !== -1n) {
  throw new Error('GeoParquet attribute mismatch')
}
