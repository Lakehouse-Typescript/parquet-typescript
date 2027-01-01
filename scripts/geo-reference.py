"""Independent GeoPandas, PyArrow and Shapely side of geo-reference.mjs."""

import json
from pathlib import Path
from random import Random
import sys

import geopandas as gpd
import pyarrow.parquet as pq
import shapely as sh
from shapely.affinity import translate


def samples():
    line = sh.LineString([(-2, 1), (0, 3), (7, -1)])
    polygon = sh.Polygon(
        sh.box(0, 0, 6, 6).exterior, [sh.box(2, 2, 3, 3).exterior]
    )
    shapes = [
        sh.Point(1, 2), line, polygon, sh.MultiPoint([(1, 2), (5, 6)]),
        sh.MultiLineString([line]), sh.MultiPolygon([polygon]),
    ]
    mixed = [None, sh.GeometryCollection(shapes), sh.GeometryCollection()]
    for axes in ("XY", "XYZ"):
        for shape in shapes:
            name = shape.geom_type.lower()
            empty = sh.from_wkt(shape.geom_type + " EMPTY")
            if axes == "XYZ":
                shape = sh.force_3d(shape, z=7.25)
                empty = sh.from_wkt(shape.geom_type + " Z EMPTY")
            mixed.extend([shape, empty])
            values = [empty, None, shape, translate(shape, 20)]
            yield f"{name}-{axes}", "1.1.0", name, values
    rng = Random(5317)
    mixed.extend(sh.Point(rng.uniform(-8, 8), rng.uniform(-8, 8))
                 for _ in range(16))
    for version in ("1.0.0", "1.1.0", "2.0.0"):
        yield f"wkb-{version}", version, "WKB", mixed


def check_file(path, frame, version, encoding):
    file = pq.ParquetFile(path)
    geo = json.loads(file.metadata.metadata[b"geo"])
    assert geo["version"] == version, path
    assert geo["columns"]["geometry"]["encoding"] == encoding, path
    if version == "2.0.0":
        # PyArrow 25 reports UNKNOWN via .type but exposes Geometry in the annotation.
        logical = file.schema.column(1).logical_type
        assert json.loads(logical.to_json())["Type"] == "Geometry", path
    actual = gpd.read_parquet(path)
    assert actual.crs == frame.crs, path
    assert list(actual.label) == list(frame.label), path
    for expected, got in zip(frame.geometry, actual.geometry, strict=True):
        if expected is None:
            assert got is None, path
        elif expected.is_empty:
            assert got.is_empty and got.geom_type == expected.geom_type, path
        else:
            assert sh.equals_identical(expected, got), (path, expected, got)


if not __debug__:
    raise RuntimeError("Enable Python assertions for the reference check")
mode, directory = sys.argv[1:]
matches = {}
for name, version, encoding, values in samples():
    labels = [f"站-{i}" for i in range(len(values))]
    frame = gpd.GeoDataFrame({"label": labels}, geometry=values, crs=4326)
    if mode == "write":
        frame.to_parquet(
            Path(directory, name + ".parquet"), index=False,
            row_group_size=2, schema_version=version,
            geometry_encoding="WKB" if encoding == "WKB" else "geoarrow",
            write_covering_bbox=version != "1.0.0",
        )
        hits = frame.geometry.envelope.intersects(sh.box(-1, -1, 4, 4))
        matches[name] = list(frame.label[hits])
    else:
        check_file(Path(directory, name + ".out"), frame, version, encoding)
if mode == "write":
    print(json.dumps(matches))
