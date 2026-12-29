import { ParquetError } from '../errors.js';

export const dimensions = ['XY', 'XYZ', 'XYM', 'XYZM'] as const;
export type Dimensions = (typeof dimensions)[number];
export const maxDepth = 64;

/**
 * Coordinates follow GeoJSON order. Empty points use an empty array.
 * Use dimensions: 'XYM' for measured triples, or specify the dimensions of
 * an empty geometry. Other positions imply XY, XYZ, or XYZM by length.
 */
export type Geometry = { dimensions?: Dimensions } & (
  | { type: 'Point'; coordinates: number[] }
  | { type: 'LineString'; coordinates: number[][] }
  | { type: 'Polygon'; coordinates: number[][][] }
  | { type: 'MultiPoint'; coordinates: number[][] }
  | { type: 'MultiLineString'; coordinates: number[][][] }
  | { type: 'MultiPolygon'; coordinates: number[][][][] }
  | { type: 'GeometryCollection'; geometries: Geometry[] }
);

interface Visitor {
  position?(position: number[]): void;
  ring?(positions: number[][], exterior: boolean): void;
}

export function invalidGeometry(message: string): never {
  throw new ParquetError('INVALID_ARGUMENT', message);
}

function array(value: unknown, path: string) {
  if (!Array.isArray(value)) {
    invalidGeometry(`Expected an array at ${path}`);
  }
}

export function lineProblem(points: number[][], ring: boolean) {
  if (ring) {
    const first = points[0];
    const last = points.at(-1);
    if (points.length < 4 || !first || !last) {
      return 'A polygon ring needs at least four positions';
    }
    if (first[0] !== last[0] || first[1] !== last[1]) {
      return 'Unclosed polygon ring';
    }
  } else if (points.length === 1) {
    return 'A LineString needs at least two positions';
  }
}

/** Verify shape and uniform dimensions, including empty members. */
export function inspectGeometry(
  g: Geometry,
  expected?: Dimensions,
  visitor?: Visitor,
): Dimensions {
  let axes = expected;

  function position(p: number[], path: string, allowEmpty = false) {
    array(p, path);
    if (allowEmpty && p.length === 0) {
      return;
    }
    if (p.length < 2 || p.length > 4) {
      invalidGeometry(`Expected 2 to 4 ordinates at ${path}`);
    }
    if (!axes) {
      axes = p.length === 2 ? 'XY' : 'XYZ';
      if (p.length === 4) {
        axes = 'XYZM';
      }
    }
    if (p.length !== axes.length) {
      invalidGeometry(`Expected ${axes} coordinates at ${path}`);
    }
    for (let i = 0; i < p.length; i++) {
      if (!Number.isFinite(p[i])) {
        invalidGeometry(`Expected a finite number at ${path}[${i}]`);
      }
    }
    visitor?.position?.(p);
  }

  function line(points: number[][], path: string, ring = false) {
    array(points, path);
    for (const [i, p] of points.entries()) {
      position(p, `${path}[${i}]`);
    }
    const problem = lineProblem(points, ring);
    if (problem) {
      invalidGeometry(`${problem} at ${path}`);
    }
  }

  function polygon(rings: number[][][], path: string) {
    array(rings, path);
    for (const [i, ring] of rings.entries()) {
      line(ring, `${path}[${i}]`, true);
      visitor?.ring?.(ring, i === 0);
    }
  }

  function visit(geometry: Geometry, path: string, depth: number) {
    if (depth >= maxDepth) {
      invalidGeometry(`Geometry nesting exceeds ${maxDepth} levels`);
    }
    if (geometry === null || typeof geometry !== 'object') {
      invalidGeometry(`Expected a geometry at ${path}`);
    }
    const declared = geometry.dimensions;
    if (declared !== undefined) {
      if (!dimensions.includes(declared)) {
        invalidGeometry(`Invalid geometry dimensions at ${path}`);
      }
      if (axes && declared !== axes) {
        invalidGeometry(`Expected ${axes} dimensions at ${path}`);
      }
      axes = declared;
    }
    const at = path + '.coordinates';
    switch (geometry.type) {
      case 'Point':
        return position(geometry.coordinates, at, true);
      case 'LineString':
        return line(geometry.coordinates, at);
      case 'Polygon':
        return polygon(geometry.coordinates, at);
      case 'GeometryCollection':
        array(geometry.geometries, path + '.geometries');
        for (const [i, child] of geometry.geometries.entries()) {
          visit(child, `${path}.geometries[${i}]`, depth + 1);
        }
        return;
      case 'MultiPoint':
      case 'MultiLineString':
      case 'MultiPolygon':
        array(geometry.coordinates, at);
        if (depth + 1 >= maxDepth && geometry.coordinates.length) {
          invalidGeometry(`Geometry nesting exceeds ${maxDepth} levels`);
        }
        if (geometry.type === 'MultiPoint') {
          for (const [i, p] of geometry.coordinates.entries()) {
            position(p, `${at}[${i}]`, true);
          }
        } else if (geometry.type === 'MultiLineString') {
          for (const [i, points] of geometry.coordinates.entries()) {
            line(points, `${at}[${i}]`);
          }
        } else {
          for (const [i, rings] of geometry.coordinates.entries()) {
            polygon(rings, `${at}[${i}]`);
          }
        }
        return;
      default:
        invalidGeometry(`Unknown geometry type at ${path}`);
    }
  }

  visit(g, 'geometry', 0);
  return axes ?? 'XY';
}

/** Keep the dimension tag only when coordinates alone would be ambiguous. */
export function tagDimensions(
  geometry: Geometry,
  axes: Dimensions,
  empty: boolean,
): Geometry {
  if (axes === 'XYM' || (empty && axes !== 'XY')) {
    geometry.dimensions = axes;
  }
  return geometry;
}

export function geometryType(geometry: Geometry): string {
  const axes = inspectGeometry(geometry);
  return geometry.type + (axes === 'XY' ? '' : ' ' + axes.slice(2));
}

/** Spatial bounds in axis order. GeoParquet 2 can also carry M with Z. */
export function geometryBounds(
  geometry: Geometry,
  includeMeasure = false,
): number[] | undefined {
  const lo: number[] = [];
  const hi: number[] = [];
  const axes = inspectGeometry(geometry, undefined, {
    position(point) {
      for (const [i, value] of point.entries()) {
        lo[i] = Math.min(lo[i] ?? Infinity, value);
        hi[i] = Math.max(hi[i] ?? -Infinity, value);
      }
    },
  });
  if (!lo.length) {
    return;
  }
  if (axes === 'XYM' || (axes === 'XYZM' && !includeMeasure)) {
    lo.pop();
    hi.pop();
  }
  return [...lo, ...hi];
}

/** Check counterclockwise exteriors and clockwise holes in the XY plane. */
export function checkOrientation(geometry: Geometry): boolean {
  let valid = true;
  inspectGeometry(geometry, undefined, {
    ring(points, exterior) {
      // Translate to the first vertex to reduce cancellation at large offsets.
      const [x, y] = points[0] as [number, number];
      let area = 0;
      let dx = 0;
      let dy = 0;
      for (const point of points) {
        const [px, py] = point as [number, number];
        area += dx * (py - y) - dy * (px - x);
        dx = px - x;
        dy = py - y;
      }
      valid &&= exterior ? area > 0 : area < 0;
    },
  });
  return valid;
}
