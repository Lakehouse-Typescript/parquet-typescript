import { decimal, field, tableFromIPC, tableToIPC } from 'arrow-typescript';
import { geometryTable, geometryRows } from 'arrow-typescript/geo';
import {
  toGeoParquet,
  fromGeoParquet,
  type GeoParquetOptions,
  type ReadOptions,
} from 'parquet-typescript/arrow';

const amount = -9007199254740993n;
const source = geometryTable(
  [
    {
      amount,
      geometry: { type: 'Point', coordinates: [13.4, 52.5] },
    },
  ],
  { fields: [field('amount', decimal(20, 4))] },
);
const write: GeoParquetOptions = { compression: 'snappy', rowGroupSize: 2 };
const read: ReadOptions = { encoding: 'point', layout: 'interleaved' };
const bytes = toGeoParquet(tableFromIPC(tableToIPC(source)), write);
const table = await fromGeoParquet(bytes, read);
const rows = geometryRows(table);
if (
  rows[0]?.amount !== amount ||
  JSON.stringify(rows[0]?.geometry) !==
    JSON.stringify({ type: 'Point', coordinates: [13.4, 52.5] })
) {
  throw new Error('Arrow IPC and GeoParquet values differ');
}
