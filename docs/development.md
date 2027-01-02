# Development

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

Use Node.js 22.15 or later. Open a terminal in the repository directory and
run these commands in order.

```sh
npm ci
npm test
npm run test:package
```

- `npm ci` installs the versions in the lockfile.
- `npm test` builds the package and runs tests. These include files made
  by DuckDB and PyArrow, limits for reading, and checks that written rows
  can be read back.
- `npm run test:package` builds an archive and installs it in a clean project.
  It checks the TypeScript types and the Node, browser, Worker, and workerd
  package exports.

For a live, two-way nanosecond time check, install PyArrow in your Python
environment and run `python3 scripts/check-time-nanos.py` after the build.
It compares the exact 64-bit values for both writers.

Run `python3 scripts/check-decimal256.py` in the same environment to exchange
signed decimals at every precision from 39 to 76 with both writers.

## Test in a browser

Install Chromium with Playwright. Then run the package check in Chromium
and a Web Worker. This uses the same browser bundle that goes in the archive.

```sh
npx playwright-core install chromium
npm run test:package -- --browser
```

GitHub Actions tests Node 22.15, 24, and 26. A separate job tests the archive
in Chromium and a Web Worker. That job uses a content security policy that
allows code from the local test server.

## Test the optional Arrow adapter

Run `npm run test:arrow` with an adjacent `arrow-typescript` checkout that
exports `arrow-typescript/geo`. It builds and installs both archives in a
temporary project, checks the adapter and consumer types, runs round trips,
and exercises the browser bundle. To select release archives and run the
bundle in Chromium, use this form.

```sh
npm run test:arrow -- ./arrow.tgz ./parquet.tgz --browser
```

For a two-way check with GeoArrow Python, PyArrow and Shapely, follow the
[geometry reference checks](../scripts/geo-reference/README.md) in the
repository checkout.

## Build and check a release archive

```sh
archive=$(npm pack --silent)
npm run test:package -- "./$archive"
```

Use the version in `package.json` with a `v` prefix for the release tag.
CI saves the checked archive and its
SHA-256 checksum in the `parquet-typescript-candidate` artifact on tag runs.

## Where to find the code

| Path | What it contains |
| --- | --- |
| `src/index.ts` | The public API for Parquet and GeoParquet. |
| `src/public-read.ts`, `src/public-write.ts` | File, stream and batch APIs. |
| `src/api/` | Named exports for format, read, write and variant integrations. |
| `src/parquet/read/` | Code that reads and decodes Parquet files. |
| `src/parquet/write/` | Code that turns rows into Parquet file bytes. |
| `test/` | Tests and sample Parquet files. |

## Bring over changes from iceberg-typescript

The shared reader and writer code comes from `src/parquet` in
iceberg-typescript [source]. Find the commit that made the change and record
its ID.
Adjust its imports for this package, bring over the relevant tests, then
run the unit and package checks above.

The footer limits, footer buffer fix, LZO reads, and ALP writes came from
commits `f591d86`, `3094caa`, `5a37abe`, and `1acc2b4`.

[source]: https://github.com/Lakehouse-Typescript/iceberg-typescript
