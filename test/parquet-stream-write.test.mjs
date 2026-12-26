import assert from "node:assert/strict";
import { test } from "node:test";
import {
  IcebergError, ParquetError, readParquet, writeParquet, writeParquetStream,
} from "../dist/index.js";
import { parquetFooter } from "../dist/internal.js";

const schema = [
  { name: "id", type: "long", required: true },
  { name: "label", type: "string" },
];
const rows = Array.from({ length: 23 }, (_, i) => ({
  id: BigInt(i), label: "row-" + i,
}));
const collect = async (stream) => {
  const chunks = [];
  for await (const chunk of stream) {
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
};
function footer(bytes) {
  const buffer = Buffer.from(bytes);
  const size = buffer.readUInt32LE(buffer.length - 8);
  const metadataBytes = buffer.subarray(
    buffer.length - 8 - size, buffer.length - 8,
  );
  return parquetFooter.parseParquetFooter(metadataBytes).metadata;
}

test("streams multiple batches into one readable file with accurate offsets", async () => {
  let read = 0;
  async function* source() {
    for (const row of rows) { read++; yield row; }
  }
  const stream = writeParquetStream(schema, source(), {
    batchRows: 4, compression: "gzip",
  });
  const first = await stream.next();
  assert.equal(read, 4);
  const chunks = [first.value];
  for await (const chunk of stream) {
    chunks.push(chunk);
  }
  const bytes = Buffer.concat(chunks);
  assert.deepEqual(await readParquet(bytes), rows);
  assert.equal(footer(bytes).created_by, "parquet-typescript");
  assert.equal(footer(bytes).num_rows, 23n);
  const single = writeParquet(schema, rows);
  assert.equal(footer(single).created_by, "parquet-typescript");
});

test("captures reused rows across full and partial batches", async () => {
  function* source() {
    const row = {};
    for (const value of rows) {
      Object.assign(row, value);
      yield row;
    }
    row.id = -1n;
    row.label = "done";
  }
  const bytes = await collect(writeParquetStream(schema, source(), {
    batchRows: 4,
  }));
  assert.deepEqual(await readParquet(bytes), rows);
});

test("captures shared nested values before advancing an async source", async () => {
  const fields = [
    { name: "payload", type: "binary" },
    { name: "attrs", type: { type: "map", key: "string", value: "int" } },
  ];
  async function* source() {
    const payload = new Uint8Array(1);
    const attrs = new Map();
    for (const value of [1, 2, 3]) {
      payload[0] = value;
      attrs.set("id", value);
      yield { payload, attrs };
    }
    payload.fill(0);
    attrs.clear();
  }
  const expected = [1, 2, 3].map((value) => ({
    payload: Uint8Array.of(value),
    attrs: new Map([["id", value]]),
  }));
  const bytes = await collect(writeParquetStream(fields, source()));
  assert.deepEqual(await readParquet(bytes), expected);
});

test("handles empty input, cancellation and invalid batch sizes", async () => {
  const empty = await collect(writeParquetStream(schema, []));
  assert.deepEqual(await readParquet(empty), []);
  await assert.rejects(
    collect(writeParquetStream(schema, rows, { batchRows: 0 })),
    (error) => error instanceof ParquetError && error instanceof IcebergError);
  const signal = AbortSignal.abort(new Error("stopped"));
  await assert.rejects(
    collect(writeParquetStream(schema, rows, { signal })), /stopped/,
  );
  let closed = false;
  async function* source() {
    try { yield* rows; } finally { closed = true; }
  }
  const stream = writeParquetStream(schema, source(), { batchRows: 2 });
  await stream.next();
  await stream.return();
  assert.equal(closed, true);
});
