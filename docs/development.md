# Development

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

## Build and check a release archive

```sh
npm pack
npm run test:package -- ./parquet-typescript-0.1.0-rc.1.tgz
```

Use the file name printed by `npm pack` if it differs from the example. A
release tag must match the version in `package.json`. For example, version
`0.1.0-rc.1` uses tag `v0.1.0-rc.1`. CI saves the checked archive and its
SHA-256 checksum in the `parquet-typescript-candidate` artifact on tag runs.

## Where to find the code

| Path | What it contains |
| --- | --- |
| `src/index.ts` | The public reader and writer functions. |
| `src/parquet/read/` | Code that reads and decodes Parquet files. |
| `src/parquet/write/` | Code that turns rows into Parquet file bytes. |
| `test/` | Tests and sample Parquet files. |

## Bring over changes from iceberg-typescript

The [Parquet code in iceberg-typescript] is the source for shared reader and
writer changes. Find the commit that made the change and record its ID.
Adjust its imports for this package, bring over the relevant tests, then
run the unit and package checks above.

The footer limits, footer buffer fix, LZO reads, and ALP writes came from
commits `f591d86`, `3094caa`, `5a37abe`, and `1acc2b4`.

[Parquet code in iceberg-typescript]: https://github.com/Lakehouse-Typescript/iceberg-typescript/tree/main/src/parquet
