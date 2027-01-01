# GeoParquet

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Start with GeoJSON](#start-with-geojson) · [Choose a format](#choose-a-format) · [Work with rows and multiple geometry columns](#work-with-rows-and-multiple-geometry-columns) · [Exchange GeoArrow tables](#exchange-geoarrow-tables) · [Write a stream](#write-a-stream) · [Coordinate systems and filtering](#coordinate-systems-and-filtering) · [Inspect and validate](#inspect-and-validate) · [Command line](#command-line) · [Independent interoperability check](#independent-interoperability-check)

Use the same TypeScript package for Parquet and GeoParquet. The library
works in Node.js, browsers and Workers. The command line runs in Node.js.

## Start with GeoJSON

```ts
import {
  inspectGeoParquet, readGeoParquet, writeGeoParquet,
} from 'parquet-typescript';

const bytes = writeGeoParquet({
  type: 'FeatureCollection',
  features: [{
    type: 'Feature',
    id: 'berlin',
    properties: { name: 'Berlin', country: 'DE' },
    geometry: { type: 'Point', coordinates: [13.405, 52.52] },
  }],
}, { covering: true });

const info = await inspectGeoParquet(bytes);
console.log(info.geo.primary_column, info.rowCount); // geometry 1n

const selected = await readGeoParquet(bytes, {
  bbox: [13, 52, 14, 53],
  filter: { op: 'eq', column: 'country', value: 'DE' },
  columns: ['name'],
  limit: 10,
});
console.log(selected.features[0]?.properties); // { name: 'Berlin' }
```

`streamGeoParquet(input, options)` yields one feature at a time. All readers
accept bytes, an ArrayBuffer or a [range source](range-reads.md). Pass
`signal` for cancellation and `readLimits` for footer, page and I/O budgets.

## Choose a format

| Version | Geometry storage | Use |
| --- | --- | --- |
| [1.0.0][v1] | WKB | Exchange with earlier readers |
| [1.1.0][v11] | WKB or native | Default, optional covering columns |
| [2.0.0][v2] | WKB | Parquet GEOMETRY or GEOGRAPHY with spatial statistics |

[v1]: https://geoparquet.org/releases/v1.0.0/
[v11]: https://geoparquet.org/releases/v1.1.0/
[v2]: https://geoparquet.org/releases/v2.0.0/

The default is 1.1.0 with WKB. WKB supports points, lines, polygons, their
multi forms and geometry collections, including empty geometries. Use
`null` for a missing geometry and an empty coordinates array for an empty
point. `encodeWKB` and `decodeWKB` work directly with ISO WKB bytes. The
encoder accepts `{ littleEndian: false }` for big-endian output.

For a homogeneous 1.1 column, choose `encoding: 'native'` to infer the type
or select `point`, `linestring`, `polygon`, `multipoint`, `multilinestring`
or `multipolygon`. These store coordinates as separate doubles. Use
`dimensions: 'XYZ'` to specify elevation for empty or streamed native data.
Version 2.0 WKB also supports measured coordinates. Add
`dimensions: 'XYM'` to a geometry to treat a third ordinate as a measure.
Four ordinates imply XYZM.

## Work with rows and multiple geometry columns

```ts
import {
  writeGeoParquetRows, readGeoParquetRows,
} from 'parquet-typescript';

const routes = writeGeoParquetRows([{
  trip: 9007199254740993n,
  start: { type: 'Point', coordinates: [13.4, 52.5] },
  end: { type: 'Point', coordinates: [11.6, 48.1] },
}], {
  geometryColumn: 'start',
  geometryColumns: {
    start: { encoding: 'point' },
    end: { encoding: 'WKB', covering: 'end_bounds' },
  },
  metadata: { source: 'timetable' },
});

const trips = await readGeoParquetRows(routes, {
  geometryColumn: 'end',
  bbox: [11, 48, 12, 49],
  columns: ['trip', 'start'],
});
```

The row API returns decoded geometries and Parquet values such as bigint.
It includes all geometry columns by default. Select a covering by name to
read its values. The feature API uses the primary geometry or the chosen
`geometryColumn` and selects ordinary properties with `columns`.

The writer infers scalar fields, lists and structs. Supply `schema` for
explicit Parquet attribute types. GeoJSON IDs, sparse keys, null properties
and heterogeneous JSON values use extra columns and a
`parquet-typescript:geo-attributes` footer entry when needed. The feature
reader reconstructs these values. Other Parquet readers see the underlying
columns, including UTF-8 strings for heterogeneous JSON.

## Exchange GeoArrow tables

Use `parquet-typescript/arrow` with an `arrow-typescript` release that exports
`arrow-typescript/geo`. The core Parquet and GeoParquet APIs work on their own.

```ts
import { field } from 'arrow-typescript';
import { geometryRows, geometryTable } from 'arrow-typescript/geo';
import { fromGeoParquet, toGeoParquet } from 'parquet-typescript/arrow';

const places = geometryTable([{
  id: 9007199254740993n,
  geometry: { type: 'Point', coordinates: [13.4, 52.5] },
}], {
  fields: [field('id', 'int64', false)],
  metadata: { crs: 'OGC:CRS84', crs_type: 'authority_code' },
});

const bytes = toGeoParquet(places, { rowGroupSize: 4096 });
const table = await fromGeoParquet(bytes, {
  columns: ['id'], encoding: 'point', layout: 'interleaved',
});
console.log(geometryRows(table)[0]?.id); // 9007199254740993n
```

`toGeoParquet` writes one geometry column as GeoParquet 1.1 WKB. It accepts
XY and XYZ coordinates, preserves the original byte order of encoded WKB,
and uses Snappy by default. Choose `compression: 'uncompressed'` for plain
pages. The `rowGroupSize` option limits rows per group. Pass `projjson` to
describe a named CRS. Coordinates stay in the source CRS. A missing Arrow CRS
becomes an explicit unknown CRS. OGC:CRS84 uses the GeoParquet default.

`fromGeoParquet` reads GeoParquet 1.0 and 1.1 from bytes or a range source.
Select a geometry with `column`. Set `columns` to project attributes, including
an empty array for geometry alone. The reader keeps the source geometry
encoding by default. Use `encoding`, `layout` and `dimensions` to choose a
different Arrow representation. Standard read options include `filter`,
`limit`, `readLimits` and `signal`.

Both directions preserve booleans, signed 32-bit and 64-bit integers, floats,
UTF-8, binary, decimals up to 76 digits, and local or UTC timestamps with
microsecond or nanosecond precision. The adapter converts Arrow seconds and
milliseconds and Parquet milliseconds to exact microseconds. A named Arrow
timezone becomes UTC, preserving the instant. Local times stay timezone-free.

Arrow uses Decimal128 through 38 digits and Decimal256 for 39 to 76 digits.
Both use unscaled bigint coefficients, so a coefficient of `1234n` at scale 2 means `12.34`.

## Write a stream

Provide the attribute schema up front, plus an explicit encoding for native
geometry. Each yielded chunk contributes to a single Parquet file. Append
the chunks in order and finish consuming the stream to write its footer.

```ts
import { writeGeoParquetStream } from 'parquet-typescript';
import { createWriteStream } from 'node:fs';
import { pipeline } from 'node:stream/promises';

async function* observations() {
  yield { id: 1, geometry: { type: 'Point', coordinates: [2, 3] } };
  yield { id: 2, geometry: null };
}

await pipeline(writeGeoParquetStream(observations(), {
  schema: [{ name: 'id', type: 'int' }],
  version: '2.0.0',
  batchRows: 4096,
}), createWriteStream('observations.parquet'));
```

Use `streamGeoParquetRows` to consume decoded rows incrementally. Both
write APIs accept the [Parquet write options](api.md#write-options).

## Coordinate systems and filtering

Coordinates follow x, y order. An omitted `crs` means OGC:CRS84 longitude
and latitude. Use `crs: null` for an unknown CRS or supply an inline PROJJSON
object. CRS metadata describes the supplied coordinates. Reproject upstream
when changing coordinate systems. A decimal `epoch` can describe a dynamic
CRS. Set `orientation: 'counterclockwise'` to check exterior and interior
ring directions during writes.

Edges default to `planar`. Choose `spherical` for great-circle edges. Version
2.0 also accepts `vincenty`, `thomas`, `andoyer` and `karney`. Ellipsoidal
bounds use WGS84. Version 2.0 uses GEOMETRY for planar data and GEOGRAPHY
for geographic edges.

A `bbox` query tests inclusive **envelope overlap** in the column CRS.
Coordinates are west, south, east, north. A west longitude greater than east
selects across the antimeridian. An envelope match can include, for example,
a polygon with a hole containing the query. Filters run before the limit.
Null and empty geometries fall outside every search box.

For 1.1 and 2.0, `covering: true` adds a per-row bounding box struct using an
available name. Set a string for an explicit name. Use a covering for
non-wrapping envelopes. Sorting nearby features together helps row-group
and page indexes skip remote reads. Native points and 2.0 spatial columns
can also use their own statistics. Files containing only null or empty
geometries omit the finite extent.

The ordinary Parquet APIs also accept a spatial predicate. For example,
`{ op: 'bbox', column: 'geometry', bbox: [13, 52, 14, 53] }` filters WKB.
Add `covering: 'bbox'` for a known covering or `encoding: 'point'` for native
points. The GeoParquet readers derive these settings from the footer.

## Inspect and validate

`inspectGeoParquet` reads the header and footer, checks the schema and
returns the metadata, column names, row count, row groups and footer size.
For native spatial Parquet files with logical types alone, it synthesizes a
description and sets `geo.synthesized`. The first spatial column is primary.

`validateGeoParquet` requires a GeoParquet `geo` entry. It also scans every
geometry to check its encoding, declared types, bounds, orientation and
covering. CRS checks use the supplied definitions and identifiers. Use
`parseGeoMetadata` for a JSON string or object and `metadataFromLayout`
for an existing `readParquetLayout` result.

## Command line

```sh
npx geoparquet from-geojson cities.geojson -o cities.parquet --covering
npx geoparquet info cities.parquet --json
npx geoparquet validate cities.parquet
npx geoparquet preview cities.parquet --columns name --limit 5
npx geoparquet to-geojson cities.parquet --bbox 13,52,14,53 -o berlin.json
```

Use `-` for a pipe. Choose `--geo-version 2.0` for native Parquet spatial
types, or `--encoding native` for a single 1.1 geometry type. Use
`--crs file.json` to supply PROJJSON. Run `geoparquet help from-geojson`
for all options. File exports stage their output until conversion succeeds.
Use `--force` to replace an existing destination.

The CLI emits 64-bit integers as decimal strings, binary values as byte
arrays and maps as entry arrays. Exit codes are 0 for success, 1 for data
or I/O errors and 2 for command usage errors.

## Independent interoperability check

After building, run `node scripts/geo-reference.mjs` from the repository.
Set `PYTHON` to a Python interpreter with GeoPandas, PyArrow and Shapely
that supports GeoParquet 2.0. The check compares geometries, spatial queries
and metadata in both directions.
