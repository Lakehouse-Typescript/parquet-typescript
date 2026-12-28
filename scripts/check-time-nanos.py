"""Compare the exact nanosecond time values of both writers with PyArrow."""

import subprocess
from io import BytesIO
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

root = Path(__file__).resolve().parents[1]
values = [0, 1, 123456789, None, 86399999999999]
data = pa.table({"clock": pa.array(values, type=pa.time64("ns"))})
raw = BytesIO()
pq.write_table(data, raw, row_group_size=2, data_page_version="2.0")
script = """
import { readParquet, streamParquetBatches, writeParquet, writeParquetStream }
  from 'parquet-typescript';
import assert from 'node:assert/strict';
const chunks = [];
for await (const part of process.stdin) chunks.push(part);
const source = Buffer.concat(chunks);
const rows = await readParquet(source);
const batches = await Array.fromAsync(streamParquetBatches(source));
assert.deepEqual(batches.flatMap(b => b.columns.clock), rows.map(r => r.clock));
const schema = [{ name: 'clock', type: 'time_ns' }];
const out = process.argv[1] === 'stream'
  ? Buffer.concat(await Array.fromAsync(writeParquetStream(schema, rows, {
      batchRows: 2,
    })))
  : writeParquet(schema, rows);
process.stdout.write(out);
"""
for mode in ("direct", "stream"):
    result = subprocess.run(
        ["node", "--input-type=module", "-e", script, mode],
        input=raw.getvalue(),
        cwd=root,
        stdout=subprocess.PIPE,
        check=True,
    )
    back = pq.ParquetFile(BytesIO(result.stdout)).read().column("clock")
    assert back.type == pa.time64("ns")
    assert back.cast(pa.int64()).to_pylist() == values
    print(f"{mode} writer preserved time64[ns] with PyArrow {pa.__version__}")
