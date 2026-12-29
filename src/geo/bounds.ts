import { ParquetError } from '../errors.js';
import {
  boxesIntersect,
  geographyAlgorithms,
  validBox,
} from '../geospatial/index.js';
import { GeospatialMetrics } from '../geospatial/metrics.js';
import type { BoundingBox } from '../parquet/types.js';
import { encodeWKB, geometryBounds } from './geometry.js';
import type { Geometry } from './geometry.js';
import type { Edges } from './metadata.js';

export function boxArray(box: BoundingBox): number[] {
  const { xmin, ymin, xmax, ymax, zmin, zmax, mmin, mmax } = box;
  if (zmin === undefined || zmax === undefined) {
    return [xmin, ymin, xmax, ymax];
  }
  if (mmin === undefined || mmax === undefined) {
    return [xmin, ymin, zmin, xmax, ymax, zmax];
  }
  return [xmin, ymin, zmin, mmin, xmax, ymax, zmax, mmax];
}

export function xy(bounds: readonly number[]): BoundingBox {
  const n = bounds.length / 2;
  return {
    xmin: bounds[0]!,
    ymin: bounds[1]!,
    xmax: bounds[n]!,
    ymax: bounds[n + 1]!,
  };
}

export function queryBox(bbox: readonly number[]): BoundingBox {
  if (
    !Array.isArray(bbox) ||
    bbox.length !== 4 ||
    !bbox.every(Number.isFinite)
  ) {
    throw new ParquetError('INVALID_ARGUMENT', 'Expected a four-number bbox');
  }
  const box = xy(bbox);
  if (!validBox(box, box.xmin > box.xmax)) {
    throw new ParquetError('INVALID_ARGUMENT', 'Invalid bbox coordinates');
  }
  return box;
}

export function overlaps(a: BoundingBox, b: BoundingBox, geography = false) {
  return boxesIntersect(
    a,
    b,
    geography || a.xmin > a.xmax || b.xmin > b.xmax,
  );
}

export function metrics(edges: Edges = 'planar') {
  if (edges === 'planar') {
    return new GeospatialMetrics(false);
  }
  const algorithm = geographyAlgorithms.find(
    (value) => value === edges.toUpperCase(),
  );
  if (!algorithm) {
    throw new ParquetError('INVALID_ARGUMENT', 'Invalid geography edges');
  }
  return new GeospatialMetrics(true, algorithm, true);
}

export function wkbBounds(bytes: Uint8Array, edges?: Edges) {
  const stats = metrics(edges);
  stats.add(bytes);
  if (!stats.valid) {
    throw new ParquetError(
      'CORRUPT_DATA',
      'Invalid WKB or geography coordinates',
    );
  }
  return stats.box('row');
}

export function rowBounds(
  g: Geometry,
  edges?: Edges,
): BoundingBox | undefined {
  if (edges && edges !== 'planar') {
    return wkbBounds(encodeWKB(g), edges);
  }
  const bounds = geometryBounds(g, true);
  return bounds && xy(bounds);
}
