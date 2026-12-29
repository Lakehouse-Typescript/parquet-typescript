"""Exchange every precision above Decimal128 with both Parquet writers."""

import json
import subprocess
from decimal import Decimal
from io import BytesIO
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

root = Path(__file__).resolve().parents[1]
columns = {}
schema = []
for precision in range(39, 77):
    scale = precision if precision == 76 else precision % 13
    name = f"p{precision}"
    maximum = 10**precision - 1
    integers = [-maximum, -maximum + 1, -1, 0, 1, maximum - 1, maximum]
    values = [Decimal(f"{value}e-{scale}") for value in integers]
    columns[name] = pa.array(values + [None], pa.decimal256(precision, scale))
    schema.append({"name": name, "type": f"decimal({precision},{scale})"})

data = pa.table(columns)
script = """
import { readParquet, writeParquet, writeParquetStream }
  from 'parquet-typescript';
const chunks = [];
for await (const part of process.stdin) {chunks.push(part);}
const rows = await readParquet(Buffer.concat(chunks));
const schema = JSON.parse(process.argv[2]);
const out = process.argv[1] === 'stream'
  ? Buffer.concat(await Array.fromAsync(writeParquetStream(schema, rows, {
      batchRows: 3,
    })))
  : writeParquet(schema, rows);
process.stdout.write(out);
"""
for mode in ("direct", "stream"):
    raw = BytesIO()
    pq.write_table(
        data, raw, row_group_size=4, use_dictionary=mode == "stream",
        data_page_version="2.0" if mode == "stream" else "1.0",
    )
    result = subprocess.run(
        ["node", "--input-type=module", "-e", script, mode, json.dumps(schema)],
        input=raw.getvalue(),
        cwd=root,
        stdout=subprocess.PIPE,
        check=True,
    )
    back = pq.ParquetFile(BytesIO(result.stdout)).read()
    assert back.equals(data), f"{mode} changed decimal types or values"
    print(f"{mode} preserved precisions 39 to 76 with PyArrow {pa.__version__}")
