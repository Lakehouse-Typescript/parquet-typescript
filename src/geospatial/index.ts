import type { BoundingBox } from '../parquet/types.js';
import { IcebergError } from '../errors.js';
import { stringValues } from '../metadata/values.js';

export const geographyAlgorithms = stringValues(
  'SPHERICAL', 'VINCENTY', 'THOMAS', 'ANDOYER', 'KARNEY',
);
export type GeographyAlgorithm = (typeof geographyAlgorithms)[number];

type GeospatialType =
  | { type: 'GEOMETRY'; crs: string }
  | { type: 'GEOGRAPHY'; crs: string; algorithm: GeographyAlgorithm };

export function projJsonProperty(crs: string | undefined): string | undefined {
  const prefix = 'projjson:';
  return crs?.toLowerCase().startsWith(prefix)
    ? crs.slice(prefix.length)
    : undefined;
}

// A column can repeat a long inline CRS for millions of values. Keep just
// the last parsed definition so validation stays independent of row count.
let lastInline: { type: string; logical: GeospatialType } | undefined;

export function geospatialType(type: string): GeospatialType | undefined {
  if (!type.startsWith('geo')) {return;}
  if (lastInline?.type === type) {return { ...lastInline.logical };}
  // Inline PROJJSON may contain commas, nested objects and parentheses.
  // A geography algorithm, when present, follows the outermost object.
  const inline = /^(geometry|geography)\((\{[\s\S]*\})(?:,([A-Za-z]+))?\)$/
    .exec(type);
  if (inline) {
    const [, kind, crs, edge] = inline;
    const algorithm = geographyAlgorithms.find(
      item => item === (edge ?? 'SPHERICAL').toUpperCase(),
    );
    if (!crs || !algorithm || (kind === 'geometry' && edge)) {
      throw new IcebergError('INVALID_ARGUMENT', 'Invalid spatial type');
    }
    try {
      JSON.parse(crs);
    } catch (cause) {
      throw new IcebergError('INVALID_ARGUMENT', 'Invalid PROJJSON', { cause });
    }
    const logical: GeospatialType = kind === 'geometry'
      ? { type: 'GEOMETRY', crs }
      : { type: 'GEOGRAPHY', crs, algorithm };
    lastInline = { type, logical };
    return { ...logical };
  }
  const match = /^(geometry|geography)(?:\s*\(([^()]*)\))?$/.exec(type);
  if (!match) {
    return undefined;
  }
  const geography = match[1] === 'geography';
  const [reference, interpolation, ...extra] = geography
    ? (match[2]?.split(',') ?? [])
    : [match[2]];
  const crs = reference === undefined ? 'OGC:CRS84' : reference.trim();
  if (!crs || crs.startsWith('{') || extra.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid geospatial type ${type}`,
    );
  }
  if (!geography) {
    return { type: 'GEOMETRY', crs };
  }
  const edge = interpolation?.trim().toUpperCase() ?? 'SPHERICAL';
  const algorithm = geographyAlgorithms.find((name) => name === edge);
  if (algorithm === undefined) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid geography edge interpolation in ${type}`,
    );
  }
  return { type: 'GEOGRAPHY', crs, algorithm };
}

export function validBox(box: BoundingBox, geography: boolean): boolean {
  const { xmin, xmax, ymin, ymax, zmin, zmax, mmin, mmax } = box;
  const optional = (min?: number, max?: number) =>
    (min === undefined && max === undefined) ||
    (min !== undefined && max !== undefined &&
      Number.isFinite(min) && Number.isFinite(max) && min <= max);
  return [xmin, xmax, ymin, ymax].every(Number.isFinite) &&
    ymin <= ymax &&
    optional(zmin, zmax) &&
    optional(mmin, mmax) &&
    (geography
      ? Math.abs(xmin) <= 180 && Math.abs(xmax) <= 180 &&
        ymin >= -90 && ymax <= 90
      : xmin <= xmax);
}

function longitudeRanges(
  west: number,
  east: number,
): readonly [number, number][] {
  if (west > east) {
    return [[west, 180], [-180, east]];
  }
  if (west === -180) {
    return [[west, east], [180, 180]];
  }
  if (east === 180) {
    return [[west, east], [-180, -180]];
  }
  return [[west, east]];
}

export function boxesIntersect(
  a: BoundingBox,
  b: BoundingBox,
  geography: boolean,
): boolean {
  const overlaps = (
    lowA = -Infinity, highA = Infinity, lowB = -Infinity, highB = Infinity,
  ) => lowA <= highB && lowB <= highA;
  if (
    !overlaps(a.ymin, a.ymax, b.ymin, b.ymax) ||
    !overlaps(a.zmin, a.zmax, b.zmin, b.zmax) ||
    !overlaps(a.mmin, a.mmax, b.mmin, b.mmax)
  ) {
    return false;
  }
  if (geography && (
    (a.ymax === 90 && b.ymax === 90) ||
    (a.ymin === -90 && b.ymin === -90)
  )) {
    return true;
  }
  return geography
    ? longitudeRanges(a.xmin, a.xmax).some(([low, high]) =>
        longitudeRanges(b.xmin, b.xmax).some(([west, east]) =>
          overlaps(low, high, west, east),
        ),
      )
    : overlaps(a.xmin, a.xmax, b.xmin, b.xmax);
}

export function decodeGeospatialBox(
  lower: Uint8Array | undefined,
  upper: Uint8Array | undefined,
  geography: boolean,
): BoundingBox | undefined {
  if (!lower || !upper || lower.length !== upper.length ||
    ![16, 24, 32].includes(lower.length)) {
    return;
  }
  const low = new DataView(lower.buffer, lower.byteOffset, lower.length);
  const high = new DataView(upper.buffer, upper.byteOffset, upper.length);
  const box: BoundingBox = {
    xmin: low.getFloat64(0, true), xmax: high.getFloat64(0, true),
    ymin: low.getFloat64(8, true), ymax: high.getFloat64(8, true),
  };
  if (lower.length >= 24) {
    const zmin = low.getFloat64(16, true);
    const zmax = high.getFloat64(16, true);
    if (!Number.isNaN(zmin) || !Number.isNaN(zmax)) {
      Object.assign(box, { zmin, zmax });
    }
  }
  if (lower.length === 32) {
    const mmin = low.getFloat64(24, true);
    const mmax = high.getFloat64(24, true);
    if (!Number.isNaN(mmin) || !Number.isNaN(mmax)) {
      Object.assign(box, { mmin, mmax });
    }
  }
  return validBox(box, geography) ? box : undefined;
}
