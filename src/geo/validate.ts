import { captureReadLimits } from '../io/read-limits.js';
import { ParquetError, invalidMetadata } from '../errors.js';
import type { ParquetInput, ParquetReadOptions } from '../public-read.js';
import { streamParquet } from '../public-read.js';
import type { GeoColumn, GeoVersion } from './metadata.js';
import { openGeo } from './read.js';
import type { GeoParquetInfo } from './read.js';
import type { Geometry } from './geometry.js';
import {
  geometryType,
  checkOrientation,
  geometryBounds,
} from './geometry.js';
import { inspectGeometry } from './geometry-model.js';
import type { Row } from './properties.js';
import { isRecord } from './properties.js';

function checkEnvelope(
  g: Geometry,
  bbox: readonly number[],
  label: string,
) {
  const width = bbox.length / 2;
  const west = bbox[0]!,
    east = bbox[width]!;
  inspectGeometry(g, undefined, {
    position(point) {
      const x = point[0]!;
      const outside =
        west > east ? x < west && x > east : x < west || x > east;
      if (outside) {
        invalidMetadata(`Geometry outside ${label} on x axis`);
      }
      const axes =
        g.dimensions === 'XYM' ? 2 : Math.min(width, point.length);
      for (let i = 1; i < axes; i++) {
        if (point[i]! < bbox[i]! || point[i]! > bbox[i + width]!) {
          invalidMetadata(`Geometry outside ${label} on axis ${i}`);
        }
      }
    },
  });
}

function checkCover(g: Geometry | null, value: unknown) {
  if (g === null) {
    // GeoPandas may materialize an empty struct with null coordinate fields.
    const empty =
      isRecord(value) && Object.values(value).every((v) => v === null);
    if (value !== null && !empty) {
      invalidMetadata('Expected a null covering for a null geometry');
    }
    return;
  }
  if (!isRecord(value)) {
    invalidMetadata('Expected a bounding box covering');
  }
  const list = [value.xmin, value.ymin, value.xmax, value.ymax];
  if ('zmin' in value || 'zmax' in value) {
    list.splice(2, 0, value.zmin);
    list.push(value.zmax);
  }
  if (
    !geometryBounds(g) &&
    list.every((item) => item == null || Number.isNaN(item))
  ) {
    return;
  }
  if (!list.every(Number.isFinite)) {
    invalidMetadata('Invalid covering bounds');
  }
  const b = list as number[];
  for (let i = 0; i < b.length / 2; i++) {
    if (b[i]! > b[i + b.length / 2]!) {
      invalidMetadata('Reversed covering bounds');
    }
  }
  checkEnvelope(g, b, 'covering');
}

function columnValidator(
  column: GeoColumn,
  version: GeoVersion,
  name: string,
) {
  const actual = new Set<string>();
  let emptyLists = 0;
  const declared = column.geometry_types;
  const covering = column.covering?.bbox.xmin[0];
  return {
    check(g: Geometry | null, row: Row) {
      if (covering) {
        checkCover(g, row[covering]);
      }
      if (!g) {
        return;
      }
      const kind = geometryType(g);
      if (
        (version !== '2.0.0' && kind.endsWith('M')) ||
        (declared.length && !declared.includes(kind))
      ) {
        invalidMetadata(`Unexpected geometry type ${kind}`);
      }
      // An empty native LIST carries no coordinates. A mixed XY/XYZ
      // declaration can describe such a list beside populated XYZ values.
      if (
        column.encoding !== 'WKB' &&
        column.encoding !== 'point' &&
        kind.endsWith(' Z') &&
        !geometryBounds(g)
      ) {
        emptyLists++;
      } else {
        actual.add(kind);
      }
      if (column.orientation && !checkOrientation(g)) {
        invalidMetadata('Invalid polygon orientation');
      }
      if (column.bbox) {
        checkEnvelope(g, column.bbox, 'file bbox');
      }
      if (column.edges && column.edges !== 'planar') {
        checkEnvelope(g, [-180, -90, 180, 90], 'geographic domain');
      }
    },
    finish() {
      for (const kind of declared) {
        if (!actual.has(kind) && emptyLists > 0) {
          emptyLists--;
          continue;
        }
        if (!actual.has(kind)) {
          invalidMetadata(
            `Missing declared geometry type ${kind} in ${name}`,
          );
        }
      }
    },
  };
}

/** Verify the schema, geometry values, coverings and declared types. */
export async function validateGeoParquet(
  input: ParquetInput,
  options: Pick<ParquetReadOptions, 'signal' | 'readLimits'> = {},
): Promise<GeoParquetInfo> {
  options = captureReadLimits(options);
  const { source, info, decode, layout, cover } = await openGeo(
    input,
    options,
  );
  if (
    !layout.metadata.key_value_metadata?.some((item) => item.key === 'geo')
  ) {
    invalidMetadata('GeoParquet requires geo metadata');
  }
  const { geo } = info;
  const validators = Object.entries(geo.columns).map(([name, column]) => ({
    name,
    ...columnValidator(column, geo.version, name),
  }));
  let index = 0n;
  const columns = [...Object.keys(geo.columns), ...cover];
  for await (const row of streamParquet(source, { ...options, columns })) {
    for (const { name, check } of validators) {
      try {
        check(decode(name, row[name]), row);
      } catch (cause) {
        const detail =
          cause instanceof Error ? cause.message : String(cause);
        throw new ParquetError(
          'CORRUPT_DATA',
          `Row ${index}, ${name}: ${detail}`,
          { cause },
        );
      }
    }
    index++;
  }
  if (index !== info.rowCount) {
    invalidMetadata('Inconsistent GeoParquet row count');
  }
  for (const validator of validators) {
    validator.finish();
  }
  return info;
}
