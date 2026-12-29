import { ParquetError } from '../errors.js';
import type { ParquetFilter } from '../filter-types.js';
import type { Field } from '../metadata/types.js';
import type { PredicateMetrics } from '../predicate/types.js';
import { decodeMetricBounds } from '../metrics/bounds-values.js';
import {
  decodeGeospatialBox,
  geospatialType,
  validBox,
} from '../geospatial/index.js';
import { layouts } from './native.js';
import type { Edges } from './metadata.js';
import { decodeNative } from './geometry.js';
import { overlaps, queryBox, rowBounds, wkbBounds } from './bounds.js';

type Lookup = (name: string, child?: string) => Field;
type Spatial = Extract<ParquetFilter, { op: 'bbox' }>;

function coordinate(field: Field) {
  const { id, type } = field;
  if (type !== 'float' && type !== 'double') {
    throw new ParquetError(
      'INVALID_ARGUMENT',
      'Expected a floating-point bbox field',
    );
  }
  return (values: PredicateMetrics, upper: boolean) => {
    const bounds = decodeMetricBounds(
      type,
      values.lowerBounds?.get(id),
      values.upperBounds?.get(id),
    );
    const value = bounds[upper ? 1 : 0];
    return typeof value === 'number' ? value : NaN;
  };
}

// The covering can eliminate whole pages. Check each candidate against the
// actual geometry, including when a covering column or page index is absent.
function coveringBounds(lookup: Lookup, name: string, point: boolean) {
  const xmin = coordinate(lookup(name, point ? 'x' : 'xmin'));
  const ymin = coordinate(lookup(name, point ? 'y' : 'ymin'));
  const xmax = point ? xmin : coordinate(lookup(name, 'xmax'));
  const ymax = point ? ymin : coordinate(lookup(name, 'ymax'));
  return (values: PredicateMetrics) => {
    const box = {
      xmin: xmin(values, false),
      ymin: ymin(values, false),
      xmax: xmax(values, true),
      ymax: ymax(values, true),
    };
    return validBox(box, false) ? box : undefined;
  };
}

export function spatialFilter(filter: Spatial) {
  const { column, encoding = 'WKB', covering } = filter;
  const query = queryBox(filter.bbox);
  if (
    (encoding !== 'WKB' && !Object.hasOwn(layouts, encoding)) ||
    (covering !== undefined && typeof covering !== 'string')
  ) {
    throw new ParquetError(
      'INVALID_ARGUMENT',
      'Invalid bbox encoding or covering',
    );
  }
  return (lookup: Lookup) => {
    const { id, type } = lookup(column);
    const logical = typeof type === 'string' && geospatialType(type);
    const isGeography = !!logical && logical.type === 'GEOGRAPHY';
    const defaults = isGeography
      ? (logical.algorithm.toLowerCase() as Edges)
      : 'planar';
    const edges = filter.edges ?? defaults;
    const geographic = edges !== 'planar';
    if (encoding === 'WKB' && !logical && type !== 'binary') {
      throw new ParquetError(
        'INVALID_ARGUMENT',
        'Expected a WKB column: ' + column,
      );
    }
    let cover;
    if (covering !== undefined && !geographic) {
      cover = coveringBounds(lookup, covering, false);
    } else if (encoding === 'point') {
      cover = coveringBounds(lookup, column, true);
    }
    const bounds = cover;
    return {
      matches(row: Record<string, unknown>) {
        const value = row[column];
        if (value == null) {
          return false;
        }
        const box =
          encoding === 'WKB'
            ? wkbBounds(value as Uint8Array, edges)
            : rowBounds(decodeNative(value, encoding), edges);
        return !!box && overlaps(query, box, geographic);
      },
      mightMatch(values: PredicateMetrics) {
        const physical =
          logical &&
          edges === defaults &&
          decodeGeospatialBox(
            values.lowerBounds?.get(id),
            values.upperBounds?.get(id),
            isGeography,
          );
        if (physical && !overlaps(query, physical, geographic)) {
          return false;
        }
        const box = bounds?.(values);
        return !box || overlaps(query, box, geographic);
      },
    };
  };
}
