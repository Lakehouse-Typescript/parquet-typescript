import type { ParquetType } from '../schema-types.js';
import { ParquetError } from '../errors.js';
import {
  inspectGeometry,
  invalidGeometry,
  lineProblem,
  tagDimensions,
  type Geometry,
} from './geometry-model.js';

type NativeDimensions = 'XY' | 'XYZ';

export const layouts = {
  point: ['Point', 0],
  linestring: ['LineString', 1],
  polygon: ['Polygon', 2],
  multipoint: ['MultiPoint', 1],
  multilinestring: ['MultiLineString', 2],
  multipolygon: ['MultiPolygon', 3],
} as const;

function layout(encoding: string, axes: NativeDimensions) {
  if (typeof encoding !== 'string' || !Object.hasOwn(layouts, encoding)) {
    invalidGeometry(`Unknown native geometry encoding "${encoding}"`);
  }
  if (axes !== 'XY' && axes !== 'XYZ') {
    invalidGeometry(`Native ${encoding} requires XY or XYZ coordinates`);
  }
  return layouts[encoding as keyof typeof layouts];
}

/** Separated doubles in a struct inside zero to three Parquet LISTs. */
export function nativeType(
  encoding: string,
  dimensions: NativeDimensions,
): ParquetType {
  const [, depth] = layout(encoding, dimensions);
  let type: ParquetType = {
    type: 'struct',
    fields: [...dimensions.toLowerCase()].map((name) => ({
      name,
      type: 'double',
      required: true,
    })),
  };
  for (let i = 0; i < depth; i++) {
    type = { type: 'list', element: type, elementRequired: true };
  }
  return type;
}

export function encodeNative(
  geometry: Geometry,
  encoding: string,
  dimensions: NativeDimensions,
): unknown {
  const [type] = layout(encoding, dimensions);
  if (geometry?.type !== type) {
    invalidGeometry(`Native ${encoding} requires a ${type} geometry`);
  }
  inspectGeometry(geometry, dimensions);
  function point([x = NaN, y = NaN, z = NaN]: number[]) {
    return dimensions === 'XYZ' ? { x, y, z } : { x, y };
  }
  const line = (points: number[][]) => points.map(point);
  const polygon = (rings: number[][][]) => rings.map(line);
  switch (geometry.type) {
    case 'Point':
      return point(geometry.coordinates);
    case 'LineString':
    case 'MultiPoint':
      return line(geometry.coordinates);
    case 'Polygon':
    case 'MultiLineString':
      return polygon(geometry.coordinates);
    case 'MultiPolygon':
      return geometry.coordinates.map(polygon);
  }
}

function invalidValue(message: string): never {
  throw new ParquetError('CORRUPT_DATA', message);
}

function list<T>(
  value: unknown,
  path: string,
  item: (value: unknown, path: string) => T,
): T[] {
  if (!Array.isArray(value)) {
    invalidValue(`Expected a native coordinate list at ${path}`);
  }
  const result: T[] = [];
  for (let i = 0; i < value.length; i++) {
    result.push(item(value[i], `${path}[${i}]`));
  }
  return result;
}

/** Pass the schema dimensions to preserve XYZ on empty lists. */
export function decodeNative(
  value: unknown,
  encoding: string,
  dimensions?: NativeDimensions,
): Geometry {
  const [type] = layout(
    encoding,
    dimensions === undefined ? 'XY' : dimensions,
  );
  let axes = dimensions,
    empty = true;

  function point(value: unknown, path: string): number[] {
    if (!value || typeof value !== 'object' || Array.isArray(value)) {
      invalidValue(`Expected a native coordinate struct at ${path}`);
    }
    const position = value as Record<string, unknown>;
    const xyz = Object.hasOwn(position, 'z');
    const fields = xyz ? ['x', 'y', 'z'] : ['x', 'y'];
    if (
      Object.keys(position).length !== fields.length ||
      !Object.hasOwn(position, 'x') ||
      !Object.hasOwn(position, 'y')
    ) {
      invalidValue(`Expected x, y and optional z fields at ${path}`);
    }
    axes ??= xyz ? 'XYZ' : 'XY';
    if (fields.length !== axes.length) {
      invalidValue(`Expected ${axes} coordinates at ${path}`);
    }
    const p = fields.map((name) => {
      const coord = position[name];
      if (typeof coord !== 'number') {
        invalidValue(`Expected a double at ${path}.${name}`);
      }
      return coord;
    });
    if (
      (type === 'Point' || type === 'MultiPoint') &&
      p.every(Number.isNaN)
    ) {
      return [];
    }
    if (!p.every(Number.isFinite)) {
      invalidValue(`Expected finite coordinates at ${path}`);
    }
    empty = false;
    return p;
  }

  function line(value: unknown, path: string, ring = false) {
    const points = list(value, path, point);
    const problem = lineProblem(points, ring);
    if (problem) {
      invalidValue(`${problem} at ${path}`);
    }
    return points;
  }
  function polygon(value: unknown, path: string) {
    return list(value, path, (ring, at) => line(ring, at, true));
  }
  let result: Geometry;
  switch (type) {
    case 'Point':
      result = { type, coordinates: point(value, encoding) };
      break;
    case 'LineString':
      result = { type, coordinates: line(value, encoding) };
      break;
    case 'MultiPoint':
      result = { type, coordinates: list(value, encoding, point) };
      break;
    case 'Polygon':
      result = { type, coordinates: polygon(value, encoding) };
      break;
    case 'MultiLineString':
      result = { type, coordinates: list(value, encoding, line) };
      break;
    case 'MultiPolygon':
      result = { type, coordinates: list(value, encoding, polygon) };
      break;
  }
  return tagDimensions(result, axes ?? 'XY', empty);
}
