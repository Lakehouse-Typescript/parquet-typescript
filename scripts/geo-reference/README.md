# GeoArrow and GeoParquet interoperability

Import geometry builders, WKB codecs, types and table operations from
`arrow-typescript/geo`. Import `fromGeoParquet` and `toGeoParquet` from
`parquet-typescript/arrow`. [demo.mjs](demo.mjs) shows both imports on a table
with an empty point, a missing point and exact 64-bit IDs.

Build the Arrow, Parquet and GEOS TypeScript checkouts as siblings, then run
this opt-in comparison from the Parquet repository. Set `LAKEHOUSE_ROOT` to
the directory containing Arrow and GEOS for a different workspace layout.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install pyarrow geoarrow-pyarrow 'shapely>=2.1'
PYTHON="$PWD/.venv/bin/python" node scripts/geo-reference/check.mjs
```

The script packs all three projects and compiles strict TypeScript consumers
in a fresh directory. It compares native and WKB geometry with GEOS, then
round-trips six shapes, four coordinate dimensions and two layouts through
GeoArrow Python and Shapely. PyArrow also rewrites GeoParquet row groups and
checks an exact decimal sum filtered by UTC microseconds before the epoch.
