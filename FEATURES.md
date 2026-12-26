# Parquet features

## Inspect a file

- Read the physical schema and row-group metadata before decoding rows.
- Use a range reader to retrieve the file header, trailer and footer within a byte budget.

## Read selected data

- [Filter rows](docs/api.md#filter-rows-before-reading-the-result) with
  comparisons and null checks. Skip row groups and pages using statistics.
- Project only the columns an application needs and set a row limit.
- Collect the result or iterate rows incrementally with `streamParquet`.

## Create files

- Write Parquet data from TypeScript or JavaScript and read local files in Node.js.
- Check the resulting row counts and row-group sizes through the metadata API.

[Quickstart](README.md#quickstart) · [Inspect a file before reading rows](README.md#inspect-a-file-before-reading-rows) · [API guide](docs/api.md)
