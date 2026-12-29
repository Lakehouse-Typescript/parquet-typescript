"""Cross-read standard IPC files with Python extension types and return fresh arrays."""
from decimal import Decimal
import json
import sys
from pathlib import Path

import geoarrow.pyarrow as ga
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import shapely

folder = Path(sys.argv[1])
print(f"PyArrow {pa.__version__}, GeoArrow {ga.__version__}, Shapely {shapely.__version__}")
for i, entry in enumerate(json.loads((folder / "entries.json").read_text())):
    table = pa.ipc.open_file(str(folder / f"{i}.arrow")).read_all()
    geom = table.column("geometry").combine_chunks()
    assert geom.type.extension_name == "geoarrow." + entry["encoding"]
    assert "OGC:CRS84" in str(geom.type.crs)
    assert table["id"].to_pylist() == [2**63 - 1, 2**63 - 2]
    wkb = bytes.fromhex(entry["wkb"])
    assert ga.as_wkb(geom, strict_iso_wkb=True).storage.to_pylist() == [wkb, None]
    # Generate the return arrays using an independent WKB parser and WKT writer.
    shape = shapely.from_wkb(wkb)
    assert shapely.to_wkb(shape, flavor="iso", byte_order=1) == wkb
    wkt = shapely.to_wkt(shape, rounding_precision=-1)
    coord = getattr(ga.CoordType, entry["layout"].upper())
    geoms = ga.as_geoarrow([wkt, None], coord_type=coord)
    back = pa.table({"id": [2**63 - 1, 2**63 - 2], "geometry": geoms})
    with pa.ipc.new_stream(str(folder / f"{i}.stream"), back.schema) as stream:
        stream.write_table(back, max_chunksize=1)

table = pq.read_table(folder / "input.parquet")
geo = json.loads(table.schema.metadata[b"geo"])
assert geo["version"] == "1.1.0" and geo["primary_column"] == "geometry"
assert geo["columns"]["geometry"]["crs"] is None
assert table["id"].to_pylist() == [2**63 - 1, 2**63 - 2, -(2**63)]
geom = shapely.from_wkb(table["geometry"].to_pylist())
assert geom[0].is_empty and geom[1] is None
assert geom[2].wkt == "LINESTRING (1 2, 3 4)"
values = shapely.to_wkb(geom, flavor="iso", byte_order=0)
column = pa.array(values, type=pa.binary())
table = table.set_column(1, "geometry", column)
pq.write_table(table, folder / "output.parquet", row_group_size=1, compression="snappy")

readings = pq.read_table(folder / "readings.parquet")
assert readings["amount"].type == pa.decimal128(26, 4)
assert readings["observed"].type == pa.timestamp("us", tz="UTC")
assert readings["amount"].to_pylist() == [
    Decimal("-9999999999999999999999.9999"),
    Decimal("900719925474.0993"),
    Decimal("0.0001"),
    None,
]
assert readings["observed"].cast(pa.int64()).to_pylist() == [-1, -1000001, 1, None]
epoch = pa.scalar(0, type=readings["observed"].type)
early = readings.filter(pc.less(readings["observed"], epoch))
assert pc.sum(early["amount"]).as_py() == Decimal("-9999999999099280074525.9006")
pq.write_table(readings, folder / "readings-return.parquet", row_group_size=1)
