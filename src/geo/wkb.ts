import { ParquetError } from '../errors.js';
import {
  dimensions,
  inspectGeometry,
  invalidGeometry,
  lineProblem,
  maxDepth,
  tagDimensions,
  type Dimensions,
  type Geometry,
} from './geometry-model.js';

export const kinds = [
  'Point',
  'LineString',
  'Polygon',
  'MultiPoint',
  'MultiLineString',
  'MultiPolygon',
  'GeometryCollection',
] as const;

/** ISO WKB uses offsets of 1000, 2000 and 3000 for Z, M and ZM. */
export function encodeWKB(
  geometry: Geometry,
  options: { littleEndian?: boolean } = {},
): Uint8Array {
  const axes = inspectGeometry(geometry);
  const little = options.littleEndian ?? true;
  if (typeof little !== 'boolean') {
    invalidGeometry('Expected a boolean littleEndian option');
  }
  const typeOffset = dimensions.indexOf(axes) * 1000;
  const stride = axes.length * 8;

  function polygonSize(rings: number[][][]) {
    let size = 4;
    for (const ring of rings) {
      size += 4 + ring.length * stride;
    }
    return size;
  }

  function size(g: Geometry): number {
    switch (g.type) {
      case 'Point':
        return 5 + stride;
      case 'LineString':
        return 9 + stride * g.coordinates.length;
      case 'Polygon':
        return 5 + polygonSize(g.coordinates);
      case 'MultiPoint':
        return 9 + (5 + stride) * g.coordinates.length;
      case 'MultiLineString':
        return g.coordinates.reduce(
          (n, line) => n + 9 + line.length * stride,
          9,
        );
      case 'MultiPolygon':
        return g.coordinates.reduce(
          (n, polygon) => n + 5 + polygonSize(polygon),
          9,
        );
      case 'GeometryCollection':
        return g.geometries.reduce((n, child) => n + size(child), 9);
    }
  }

  const bytes = new Uint8Array(size(geometry));
  const view = new DataView(bytes.buffer);
  let offset = 0;
  function uint(value: number) {
    view.setUint32(offset, value, little);
    offset += 4;
  }
  function header(type: Geometry['type']) {
    bytes[offset++] = little ? 1 : 0;
    uint(typeOffset + kinds.indexOf(type) + 1);
  }
  function point(p: number[]) {
    for (let i = 0; i < axes.length; i++) {
      view.setFloat64(offset, p[i] ?? NaN, little);
      offset += 8;
    }
  }
  function line(points: number[][]) {
    uint(points.length);
    for (const p of points) {
      point(p);
    }
  }
  function polygon(rings: number[][][]) {
    uint(rings.length);
    for (const ring of rings) {
      line(ring);
    }
  }
  function write(g: Geometry) {
    header(g.type);
    switch (g.type) {
      case 'Point':
        return point(g.coordinates);
      case 'LineString':
        return line(g.coordinates);
      case 'Polygon':
        return polygon(g.coordinates);
      case 'GeometryCollection':
        uint(g.geometries.length);
        for (const child of g.geometries) {
          write(child);
        }
        return;
      case 'MultiPoint':
        uint(g.coordinates.length);
        for (const p of g.coordinates) {
          header('Point');
          point(p);
        }
        return;
      case 'MultiLineString':
        uint(g.coordinates.length);
        for (const points of g.coordinates) {
          header('LineString');
          line(points);
        }
        return;
      case 'MultiPolygon':
        uint(g.coordinates.length);
        for (const rings of g.coordinates) {
          header('Polygon');
          polygon(rings);
        }
    }
  }
  write(geometry);
  return bytes;
}

class WkbReader {
  private readonly view: DataView;
  private offset = 0;
  private positions = 0;

  constructor(bytes: Uint8Array) {
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }

  decode() {
    const geometry = this.read(0);
    if (this.offset !== this.view.byteLength) {
      this.fail('unexpected trailing bytes');
    }
    return geometry;
  }

  private fail(reason: string): never {
    throw new ParquetError(
      'CORRUPT_DATA',
      `Invalid WKB at byte ${this.offset}: ${reason}`,
    );
  }

  private need(length: number) {
    if (length > this.view.byteLength - this.offset) {
      this.fail('truncated geometry');
    }
  }

  private uint(little: boolean): number {
    this.need(4);
    const value = this.view.getUint32(this.offset, little);
    this.offset += 4;
    return value;
  }

  private point(axes: Dimensions, little: boolean, allowEmpty = false) {
    this.need(axes.length * 8);
    const p: number[] = [];
    for (let i = 0; i < axes.length; i++) {
      p.push(this.view.getFloat64(this.offset, little));
      this.offset += 8;
    }
    if (allowEmpty && p.every(Number.isNaN)) {
      return [];
    }
    if (!p.every(Number.isFinite)) {
      this.fail('non-finite coordinate');
    }
    this.positions++;
    return p;
  }

  private read<T extends 'Point' | 'LineString' | 'Polygon'>(
    depth: number,
    expectedAxes: Dimensions,
    expectedKind: T,
  ): Extract<Geometry, { type: T }>;
  private read(depth: number, expectedAxes?: Dimensions): Geometry;
  private read(
    depth: number,
    expectedAxes?: Dimensions,
    expectedKind?: Geometry['type'],
  ): Geometry {
    if (depth >= maxDepth) {
      this.fail(`nesting exceeds ${maxDepth} levels`);
    }
    this.need(5);
    const order = this.view.getUint8(this.offset++);
    if (order > 1) {
      this.fail('invalid byte order');
    }
    const little = order === 1;
    const code = this.uint(little);
    const axes = dimensions[Math.floor(code / 1000)];
    const type = kinds[(code % 1000) - 1];
    if (!type || !axes) {
      this.fail(`unsupported ISO geometry type ${code}`);
    }
    if (expectedKind && expectedKind !== type) {
      this.fail(`expected ${expectedKind} member, got ${type}`);
    }
    if (expectedAxes && expectedAxes !== axes) {
      this.fail(`expected ${expectedAxes} member, got ${axes}`);
    }
    const stride = axes.length * 8;
    const start = this.positions;
    const list = <T>(minimumBytes: number, next: () => T): T[] => {
      const count = this.uint(little);
      // Bound the count before allocating, including nested empty lists.
      this.need(count * minimumBytes);
      const entries: T[] = [];
      for (let i = 0; i < count; i++) {
        entries.push(next());
      }
      return entries;
    };
    const line = (ring = false) => {
      const points = list(stride, () => this.point(axes, little));
      const problem = lineProblem(points, ring);
      if (problem) {
        this.fail(problem);
      }
      return points;
    };
    let result: Geometry;
    switch (type) {
      case 'Point':
        result = { type, coordinates: this.point(axes, little, true) };
        break;
      case 'LineString':
        result = { type, coordinates: line() };
        break;
      case 'Polygon':
        result = { type, coordinates: list(4, () => line(true)) };
        break;
      case 'MultiPoint':
        result = {
          type,
          coordinates: list(
            5 + stride,
            () => this.read(depth + 1, axes, 'Point').coordinates,
          ),
        };
        break;
      case 'MultiLineString':
        result = {
          type,
          coordinates: list(
            9,
            () => this.read(depth + 1, axes, 'LineString').coordinates,
          ),
        };
        break;
      case 'MultiPolygon':
        result = {
          type,
          coordinates: list(
            9,
            () => this.read(depth + 1, axes, 'Polygon').coordinates,
          ),
        };
        break;
      case 'GeometryCollection':
        result = {
          type,
          geometries: list(9, () => this.read(depth + 1, axes)),
        };
        break;
    }
    return tagDimensions(result, axes, this.positions === start);
  }
}

/** Decode one complete ISO WKB value. Each member has its own byte order. */
export function decodeWKB(bytes: Uint8Array): Geometry {
  if (!(bytes instanceof Uint8Array)) {
    invalidGeometry('Expected WKB bytes as a Uint8Array');
  }
  return new WkbReader(bytes).decode();
}
