import { invalidMetadata, ParquetError } from '../errors.js';

type ProjJson = Record<string, unknown>;
type Crs = ProjJson | null | undefined;
const defaultCrs = 'OGC:CRS84';

export function isObject(value: unknown): value is ProjJson {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    return false;
  }
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function identifier(id: unknown): string {
  if (
    !isObject(id) ||
    typeof id.authority !== 'string' ||
    !id.authority.trim() ||
    !(
      (typeof id.code === 'string' && id.code.trim()) ||
      Number.isSafeInteger(id.code)
    )
  ) {
    invalidMetadata('Expected PROJJSON id with authority and code');
  }
  return `${id.authority}:${id.code}`.toUpperCase();
}

function field(object: ProjJson, key: string, path: string): ProjJson {
  const value = object[key];
  if (!isObject(value)) {
    invalidMetadata(`${path} requires a PROJJSON ${key} object`);
  }
  return value;
}

function name(value: ProjJson, path: string) {
  if (typeof value.name !== 'string' || !value.name) {
    invalidMetadata(`${path} requires a PROJJSON name`);
  }
}

function datum(crs: ProjJson, path: string) {
  if ((crs.datum === undefined) === (crs.datum_ensemble === undefined)) {
    invalidMetadata(
      `${path} requires exactly one of datum and datum_ensemble`,
    );
  }
  if (crs.datum_ensemble !== undefined) {
    const ensemble = field(crs, 'datum_ensemble', path);
    name(ensemble, path + '.datum_ensemble');
    if (
      typeof ensemble.accuracy !== 'string' ||
      !Array.isArray(ensemble.members) ||
      !ensemble.members.every(isObject)
    ) {
      invalidMetadata(`${path} requires datum_ensemble accuracy and members`);
    }
    return;
  }
  const frame = field(crs, 'datum', path);
  name(frame, path + '.datum');
  if (crs.type !== 'VerticalCRS') {
    const ellipsoid = field(frame, 'ellipsoid', path + '.datum');
    name(ellipsoid, path + '.datum.ellipsoid');
    if (
      ellipsoid.radius === undefined &&
      (ellipsoid.semi_major_axis === undefined ||
        (ellipsoid.semi_minor_axis === undefined &&
          !Number.isFinite(ellipsoid.inverse_flattening)))
    ) {
      invalidMetadata(`${path} requires a PROJJSON ellipsoid size`);
    }
  }
}

function coordinateSystem(crs: ProjJson, path: string) {
  const system = field(crs, 'coordinate_system', path);
  if (
    typeof system.subtype !== 'string' ||
    !Array.isArray(system.axis) ||
    !system.axis.every(
      (axis) =>
        isObject(axis) &&
        typeof axis.name === 'string' &&
        typeof axis.direction === 'string' &&
        typeof axis.abbreviation === 'string',
    )
  ) {
    invalidMetadata(`${path} requires a coordinate system subtype and axes`);
  }
}

// Check the CRS structure and identifiers locally. No registry lookups are
// needed for files that carry an inline definition.
export function checkCrs(
  value: unknown,
  path: string,
): asserts value is ProjJson {
  if (!isObject(value) || typeof value.type !== 'string') {
    invalidMetadata(`${path} must be a PROJJSON CRS object`);
  }
  if (value.type !== 'BoundCRS') {
    name(value, path);
  }
  switch (value.type) {
    case 'BoundCRS':
      field(value, 'source_crs', path);
      field(value, 'target_crs', path);
      field(value, 'transformation', path);
      break;
    case 'CompoundCRS':
      if (
        !Array.isArray(value.components) ||
        !value.components.length ||
        !value.components.every(isObject)
      ) {
        invalidMetadata(`${path} requires PROJJSON components`);
      }
      break;
    case 'GeographicCRS':
    case 'GeodeticCRS':
    case 'VerticalCRS':
      datum(value, path);
      break;
    case 'TemporalCRS':
    case 'EngineeringCRS':
    case 'ParametricCRS':
      name(field(value, 'datum', path), path + '.datum');
      break;
    case 'ProjectedCRS':
    case 'DerivedProjectedCRS':
    case 'DerivedEngineeringCRS':
    case 'DerivedGeodeticCRS':
    case 'DerivedGeographicCRS':
    case 'DerivedVerticalCRS':
    case 'DerivedTemporalCRS':
    case 'DerivedParametricCRS': {
      name(field(value, 'base_crs', path), path + '.base_crs');
      const conversion = field(value, 'conversion', path);
      name(conversion, path + '.conversion');
      field(conversion, 'method', path + '.conversion');
      field(value, 'coordinate_system', path);
      break;
    }
    default:
      invalidMetadata(`${path} has unknown PROJJSON type "${value.type}"`);
  }
  if (value.coordinate_system !== undefined) {
    coordinateSystem(value, path);
  }
  checkIdentifiers(value, path);
}

function checkIdentifiers(value: ProjJson, path: string) {
  if (value.id !== undefined) {
    identifier(value.id);
  }
  if (value.ids !== undefined) {
    if (
      !Array.isArray(value.ids) ||
      !value.ids.length ||
      value.id !== undefined
    ) {
      invalidMetadata(`${path} requires a PROJJSON id or an array of ids`);
    }
    value.ids.forEach(identifier);
  }
}

/** Retain authority codes when the file carries no inline PROJJSON. */
export function logicalCrs(
  reference: string | undefined,
  lookup: (key: string) => string,
): Crs | string {
  if (reference === undefined) {
    return undefined;
  }
  let text = reference.trim();
  if (/^srid:0$/i.test(text)) {
    return null;
  }
  if (/^projjson:/i.test(text)) {
    text = lookup(text.slice('projjson:'.length));
  } else if (!text.startsWith('{')) {
    if (
      !/^[^\s:]+:[^\s:]+$/.test(text) ||
      (/^srid:/i.test(text) && !/^srid:-?\d+$/i.test(text))
    ) {
      invalidMetadata(`Invalid Parquet CRS reference "${text}"`);
    }
    return text;
  }
  let crs: unknown;
  try {
    crs = JSON.parse(text);
  } catch (cause) {
    throw new ParquetError(
      'INVALID_METADATA',
      'Invalid PROJJSON in Parquet CRS',
      { cause },
    );
  }
  checkCrs(crs, 'Parquet CRS');
  return crs;
}

function identifiers(crs: Crs | string): string[] {
  if (crs === undefined) {
    return [defaultCrs];
  }
  if (typeof crs === 'string') {
    return [crs.toUpperCase()];
  }
  if (crs?.id) {
    return [identifier(crs.id)];
  }
  return Array.isArray(crs?.ids) ? crs.ids.map(identifier) : [];
}

function equivalentCode(code: string) {
  // GeoParquet fixes axis order to x,y, even for latitude-first EPSG:4326.
  return code === 'EPSG:4326' ? defaultCrs : code;
}

function sameDefinition(a: unknown, b: unknown, depth = 0): boolean {
  if (a === b) {
    return true;
  }
  if (depth >= 64) {
    return false;
  }
  if (Array.isArray(a) && Array.isArray(b)) {
    return (
      a.length === b.length &&
      a.every((v, i) => sameDefinition(v, b[i], depth + 1))
    );
  }
  if (!isObject(a) || !isObject(b)) {
    return false;
  }
  const keys = new Set([...Object.keys(a), ...Object.keys(b)]);
  keys.delete('$schema');
  for (const key of keys) {
    if (
      !Object.hasOwn(a, key) ||
      !Object.hasOwn(b, key) ||
      !sameDefinition(a[key], b[key], depth + 1)
    ) {
      return false;
    }
  }
  return true;
}

export function sameCrs(declared: Crs, physical: Crs | string) {
  if (physical === null || declared === null) {
    return physical === declared;
  }
  const codes = identifiers(declared);
  const ids = new Set(codes.map(equivalentCode));
  for (const key of identifiers(physical)) {
    if (ids.has(equivalentCode(key))) {
      return true;
    }
    if (
      key.startsWith('SRID:') &&
      codes.some((id) => id.split(':')[1] === key.slice(5))
    ) {
      return true;
    }
  }
  return sameDefinition(declared, physical);
}
