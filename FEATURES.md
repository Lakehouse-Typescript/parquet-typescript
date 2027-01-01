# Parquet TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line)

## Inspect a file

- Read the physical schema and row-group metadata before decoding rows.
- Read the file header, trailer and footer within a byte budget.

## Read selected data

- [Filter rows](docs/api.md#filter-rows-before-reading-the-result) with
  comparisons, set membership, null checks and NaN checks.
- Skip irrelevant row groups and pages using statistics. For equality and
  [key lookups](docs/api.md#look-up-several-keys), use Bloom filters and
  complete dictionaries when available.
- [Select nested struct fields](docs/api.md#select-fields-inside-a-struct)
  inside records and lists, and set a row limit.
- [Stream column batches](docs/api.md#read-column-batches) with bounded
  vectors and full nanosecond time-of-day precision.
- Collect the result or iterate rows incrementally with `streamParquet`.

## Use GeoParquet

- Read and write [GeoParquet](docs/geoparquet.md) 1.0, 1.1 and 2.0.
- Convert GeoJSON, WKB and six native GeoArrow geometry layouts.
- Select features by bounding box, property filters and column projection.
- Inspect the footer or validate geometry values with the `geoparquet` CLI.

## Create files

- [Write Bloom filters](docs/api.md#write-bloom-filters-for-key-lookups) for
  selected columns with either writer to speed up equality and IN lookups.
- [Keep decimal values exact](docs/api.md#keep-decimal-values-exact) through
  76 digits of precision when exchanging data with Arrow Decimal256.
- Write Parquet in TypeScript or JavaScript and read local files in Node.js.
- Check the resulting row counts and row-group sizes through the metadata API.

[Quickstart](README.md#quickstart) ·
[Inspect a file](README.md#inspect-a-file-before-reading-rows) ·
[API guide](docs/api.md)
