import { invalidMetadata } from '../errors.js';
import type { RowGroup, SchemaTree } from '../parquet/types.js';
import { kinds } from './wkb.js';
import { dimensions } from './geometry-model.js';
import { parquetListElement } from '../parquet/schema.js';
import { layouts } from './native.js';
import type {
  CoveringBox,
  Encoding,
  GeoColumn,
  GeoMetadata,
} from './metadata.js';

export function spatialType(node: SchemaTree) {
  const logical = node.element.logical_type;
  if (logical?.type === 'GEOMETRY' || logical?.type === 'GEOGRAPHY') {
    return logical;
  }
}

function annotation(node: SchemaTree) {
  return node.element.logical_type?.type ?? node.element.converted_type;
}

function checkFields(
  node: SchemaTree,
  names: string[],
  type: 'FLOAT' | 'DOUBLE',
) {
  if (
    node.element.type ||
    annotation(node) ||
    node.element.unsupportedLogicalType ||
    node.children.length !== names.length ||
    node.children.some(
      (child, i) =>
        child.element.name !== names[i] ||
        child.element.type !== type ||
        child.children.length ||
        annotation(child) ||
        child.element.unsupportedLogicalType ||
        child.element.repetition_type === 'REPEATED',
    )
  ) {
    invalidMetadata(
      `Expected ${type} fields ${names.join(', ')} in ${node.path.join('.')}`,
    );
  }
}

/** Check GeoArrow list depth and separated coordinates. */
export function nativeDimensions(
  root: SchemaTree,
  encoding: Exclude<Encoding, 'WKB'>,
): 'XY' | 'XYZ' {
  const [, depth] = layouts[encoding];
  let node = root;
  for (let i = 0; i < depth; i++) {
    const child = parquetListElement(node);
    if (
      node.element.type ||
      annotation(node) !== 'LIST' ||
      node.element.unsupportedLogicalType ||
      !child
    ) {
      invalidMetadata(
        `Expected ${depth} LIST levels in ${root.element.name}`,
      );
    }
    node = child;
  }
  const xyz = node.children.length === 3;
  checkFields(node, xyz ? ['x', 'y', 'z'] : ['x', 'y'], 'DOUBLE');
  return xyz ? 'XYZ' : 'XY';
}

function checkBox(
  field: SchemaTree,
  roots: ReadonlyMap<string, SchemaTree>,
  box: CoveringBox,
) {
  const name = box.xmin[0];
  const bounds = roots.get(name);
  if (
    !bounds ||
    bounds.element.repetition_type !== field.element.repetition_type
  ) {
    invalidMetadata(
      `Expected covering column ${name} with matching repetition`,
    );
  }
  const type = bounds.children[0]?.element.type;
  if (type !== 'FLOAT' && type !== 'DOUBLE') {
    invalidMetadata(
      `Expected FLOAT or DOUBLE covering coordinates in ${name}`,
    );
  }
  const xyz = bounds.children.length === 6;
  if (!xyz && box.zmin) {
    invalidMetadata(`Missing zmin and zmax covering fields in ${name}`);
  }
  checkFields(
    bounds,
    xyz
      ? ['xmin', 'ymin', 'zmin', 'xmax', 'ymax', 'zmax']
      : ['xmin', 'ymin', 'xmax', 'ymax'],
    type,
  );
}

function checkGeometry(node: SchemaTree, column: GeoColumn, version: string) {
  const { name, repetition_type: repetition } = node.element;
  if (repetition !== 'REQUIRED' && repetition !== 'OPTIONAL') {
    invalidMetadata(`Expected REQUIRED or OPTIONAL geometry column ${name}`);
  }
  if (column.encoding === 'WKB') {
    if (
      node.element.type !== 'BYTE_ARRAY' ||
      node.children.length ||
      node.element.unsupportedLogicalType ||
      (!spatialType(node) && annotation(node))
    ) {
      invalidMetadata(`Expected a WKB BYTE_ARRAY in ${name}`);
    }
    if (version === '2.0.0' && !spatialType(node)) {
      invalidMetadata(
        `Expected GEOMETRY or GEOGRAPHY annotation for ${name}`,
      );
    }
    return;
  }
  const axes = nativeDimensions(node, column.encoding);
  const [type, depth] = layouts[column.encoding];
  const expected = type + (axes === 'XYZ' ? ' Z' : '');
  // GeoPandas can report dimensionless empty lists as XY in an XYZ
  // column. Full validation checks the actual values against these names.
  const { geometry_types: types } = column;
  const emptyLists = depth && axes === 'XYZ' && types.includes(expected);
  if (types.some((t) => t !== expected && !(emptyLists && t === type))) {
    invalidMetadata(`Expected ${expected} in ${name}.geometry_types`);
  }
}

export function checkPhysical(
  tree: SchemaTree,
  roots: ReadonlyMap<string, SchemaTree>,
  geo: GeoMetadata,
) {
  function visit(node: SchemaTree) {
    if (
      spatialType(node) &&
      (node.path.length !== 1 ||
        !Object.hasOwn(geo.columns, node.element.name))
    ) {
      invalidMetadata(
        `Expected a root geometry in geo.columns: ${node.path.join('.')}`,
      );
    }
    node.children.forEach(visit);
  }
  visit(tree);
  for (const [name, column] of Object.entries(geo.columns)) {
    const node = roots.get(name);
    if (!node) {
      invalidMetadata(`Missing root geometry column ${name}`);
    }
    checkGeometry(node, column, geo.version);
    if (column.covering) {
      checkBox(node, roots, column.covering.bbox);
    }
  }
}

// With partial statistics each chunk can attest only to the types it saw.
// The row validator checks completeness across the file.
export function checkStatistics(
  groups: readonly RowGroup[],
  geo: GeoMetadata,
) {
  for (const [index, group] of groups.entries()) {
    for (const { meta_data: meta } of group.columns) {
      const codes = meta?.geospatial_statistics?.geospatial_types;
      const name = meta?.path_in_schema[0];
      if (!codes?.length || !name || !Object.hasOwn(geo.columns, name)) {
        continue;
      }
      const types = geo.columns[name]!.geometry_types;
      if (
        new Set(codes).size !== codes.length ||
        codes.some((code) => {
          const kind = kinds[(code % 1000) - 1];
          const axes = dimensions[Math.floor(code / 1000)];
          if (!kind || !axes) {
            return true;
          }
          const type = kind + (axes === 'XY' ? '' : ' ' + axes.slice(2));
          return types.length > 0 && !types.includes(type);
        })
      ) {
        invalidMetadata(
          `Invalid geospatial_types in row group ${index}, ${name}`,
        );
      }
    }
  }
}
