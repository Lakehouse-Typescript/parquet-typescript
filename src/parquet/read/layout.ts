import { IcebergError } from '../../errors.js';
import {
  decimalParts, fixedSize, maxDecimalPrecision,
} from '../../metadata/schema.js';
import type { Field, Primitive } from '../../metadata/types.js';
import type { ParquetReadProjection } from '../../io/read-projection.js';
import { parquetDecoderElement } from './values.js';
import {
  parquetChildById,
  parquetListElement,
  parquetPhysicalName,
  parquetSchema,
} from '../schema.js';
import {
  flattenedParquetColumns,
  planParquetStructColumns,
} from './struct-columns.js';
import type { ParquetStructColumns } from './struct-columns.js';
import type {
  FileMetaData,
  RowGroup,
  SchemaElement,
  SchemaTree,
} from '../types.js';
import { projectedVariantLeaves } from './variant-path.js';

export interface ParquetReadLayout {
  physical: FileMetaData;
  projectGroup(group: RowGroup): RowGroup;
  paths: ReadonlyMap<string, string[]>;
  selected: ReadonlySet<string>;
  names: string[];
  flatNames: string[];
  columns: string[] | undefined;
  structs: ParquetStructColumns | undefined;
}

export interface ParquetRowGroup {
  group: RowGroup;
  index: number;
  length: number;
  start: number;
}

export interface ParquetFooterLayout {
  tree: SchemaTree;
  aliases: ReadonlyMap<SchemaTree, string>;
  groups: ParquetRowGroup[];
  count: number;
  leafOrdinals: ReadonlyMap<SchemaTree, number>;
  layouts: Map<string, { layout: ParquetReadLayout; pathsKey: string }>;
}

export function parquetAliases(tree: SchemaTree): Map<SchemaTree, string> {
  const aliases = new Map<SchemaTree, string>();
  const visit = (node: SchemaTree): void => {
    const names = new Set(node.children.map((child) => child.element.name));
    const parentAlias = aliases.get(node);
    const list =
      node.element.logical_type?.type === 'LIST' ||
      node.element.converted_type === 'LIST';
    for (const [index, child] of node.children.entries()) {
      const { name } = child.element;
      // The decoder joins physical paths with dots and assembles groups as
      // plain objects.
      // A legacy two-level LIST can encode the record in the repeated
      // group itself. Keep that interpretation after pruning to one child
      // by using Parquet's reserved group name in the decoder schema.
      if (list && child.children.length > 1) {
        aliases.set(child, 'array');
      } else if (
        parentAlias &&
        list &&
        node.children.length === 1 &&
        name === node.element.name + '_tuple'
      ) {
        aliases.set(child, parentAlias + '_tuple');
      } else if (!name || name.includes('.') || name === '__proto__') {
        let alias = `field_${index}`;
        while (names.has(alias)) {
          alias += '_';
        }
        names.add(alias);
        aliases.set(child, alias);
      }
      visit(child);
    }
  };
  visit(tree);
  return aliases;
}

export function projectedParquetLeaves(
  tree: SchemaTree,
  fields: readonly Field[],
  options: ParquetReadProjection,
): Set<SchemaTree> {
  const leaves = new Set<SchemaTree>();
  const include = (
    node: SchemaTree,
    selected?: ReadonlySet<SchemaTree>,
  ): void => {
    if (node.children.length) {
      for (const child of node.children) {
        include(child, selected);
      }
    } else if (!selected || selected.has(node)) {
      leaves.add(node);
    }
  };
  const visit = (
    node: SchemaTree, targets: readonly Field[],
  ): SchemaTree | undefined => {
    let nullLeaf: SchemaTree | undefined;
    for (const target of targets) {
      const { id } = target;
      let { type } = target;
      const source = parquetChildById(node, id);
      if (!source) {
        continue;
      }
      let child: SchemaTree = source;
      if (type === 'unknown') {
        nullLeaf ??= child;
        continue;
      }
      // Follow the original LIST layout before pruning any struct siblings.
      while (typeof type !== 'string' && type.type === 'list') {
        const element = parquetListElement(child);
        if (!element || element.element.field_id !== type['element-id']) {
          break;
        }
        child = element;
        type = type.element;
      }
      const [first] = child.children;
      if (typeof type !== 'string' && type.type === 'struct' && first) {
        const before = leaves.size;
        const projectedNull = visit(child, type.fields);
        // A NULL leaf still carries its parent's definition levels. Prefer
        // it over an unselected sibling when the struct needs an anchor.
        if (leaves.size === before) {
          include(projectedNull ?? first);
        }
      } else {
        const fields =
          type === 'variant' && child === source
            ? options.parquetVariantProjection?.get(id)
            : undefined;
        include(child, fields && projectedVariantLeaves(child, fields));
      }
    }
    return nullLeaf;
  };
  visit(tree, fields);
  return leaves;
}

function parquetPhysicalProjection(
  tree: SchemaTree,
  leaves: ReadonlySet<SchemaTree>,
  aliases: ReadonlyMap<SchemaTree, string>,
  encrypted: boolean,
) {
  const paths = new Map<string, string[]>();
  const visit = (node: SchemaTree, parent: string[]): SchemaElement[] => {
    const element = parquetDecoderElement(node.element);
    const name = parquetPhysicalName(node, aliases);
    const path = node === tree ? parent : [...parent, name];
    if (node.children.length === 0) {
      if (!leaves.has(node)) {
        return [];
      }
      paths.set(JSON.stringify(node.path), path);
      return [{ ...element, name }];
    }
    const children = node.children
      .map((child) => visit(child, path))
      .filter((child) => child.length);
    return children.length
      ? [
          { ...element, name, num_children: children.length },
          ...children.flat(),
        ]
      : [];
  };
  const schema = visit(tree, []);
  const projectGroup = (group: RowGroup): RowGroup => ({
    ...group,
    columns: group.columns.flatMap((column) => {
      const data = column.meta_data;
      const path = data && paths.get(JSON.stringify(data.path_in_schema));
      if (data && path) {
        return [{ ...column, meta_data: { ...data, path_in_schema: path } }];
      }
      // Encrypted chunks keep their original column ordinals for
      // authentication.
      return encrypted ? [column] : [];
    }),
  });
  return {
    schema,
    projectGroup,
    paths,
    selected: new Set([...paths.values()].map((path) => JSON.stringify(path))),
  };
}

export function parquetReadLayout(
  metadata: FileMetaData,
  tree: SchemaTree,
  leaves: ReadonlySet<SchemaTree>,
  aliases: ReadonlyMap<SchemaTree, string>,
  modular: boolean,
): ParquetReadLayout {
  const { schema, ...projection } = parquetPhysicalProjection(
    tree,
    leaves,
    aliases,
    modular,
  );
  const physical = { ...metadata, schema };
  const shape = parquetSchema(physical);
  const names = shape.children.map((child) => child.element.name);
  const plainStructs =
    !modular &&
    tree.children.filter(
      (child) =>
        child.children.length &&
        !child.element.logical_type &&
        !child.element.converted_type,
    );
  const structs =
    plainStructs && plainStructs.length
      ? planParquetStructColumns(
          shape,
          new Set(
            plainStructs.map((child) => parquetPhysicalName(child, aliases)),
          ),
          tree.children.map((child) => parquetPhysicalName(child, aliases)),
        )
      : undefined;
  // Listing columns keeps the decoder from reading across large gaps left by
  // projection.
  const columns =
    schema.length < metadata.schema.length && !modular ? names : undefined;
  return {
    ...projection,
    physical,
    names,
    columns,
    structs,
    flatNames: structs ? flattenedParquetColumns(structs, names) : names,
  };
}

export function storedParquetField(
  root: SchemaTree,
  path: readonly number[],
): SchemaTree | undefined {
  let node = root;
  for (const id of path) {
    const match = parquetChildById(node, id, parquetPathChildren(node));
    if (!match) {
      return;
    }
    node = match;
  }
  return node;
}

function parquetPathChildren(node: SchemaTree): SchemaTree[] {
  const annotation = node.element.logical_type?.type ??
    node.element.converted_type;
  if (annotation === 'LIST') {
    const element = parquetListElement(node);
    return element ? [element] : [];
  }
  return annotation === 'MAP'
    ? node.children[0]?.children ?? []
    : node.children;
}

export function storedParquetType(
  root: SchemaTree,
  path: readonly number[],
): Primitive | undefined {
  const node = storedParquetField(root, path);
  return node && storedParquetPrimitive(node);
}

export function storedParquetFieldPath(
  root: SchemaTree,
  id: number,
): Field[] | undefined {
  let found: Field[] | undefined;
  for (const child of root.children) {
    const {
      field_id: fieldId,
      name,
      repetition_type: repetition,
      type,
      logical_type: logical,
      converted_type: converted,
    } = child.element;
    if (fieldId === undefined || repetition === 'REPEATED') {
      continue;
    }
    const path =
      type === undefined && !logical && !converted
        ? storedParquetFieldPath(child, id)
        : undefined;
    if (
      !path &&
      (fieldId !== id || type === undefined || child.children.length)
    ) {
      continue;
    }
    if (found) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Duplicate stored Parquet field ID ${id}`,
      );
    }
    const nested = path?.[0];
    const field: Field = {
      id: fieldId,
      name,
      required: repetition === 'REQUIRED',
      type: nested
        ? { type: 'struct', fields: [nested] }
        : storedParquetPrimitive(child),
    };
    found = path ? [field, ...path] : [field];
  }
  return found;
}

function unannotatedParquetPrimitive(
  type: SchemaElement['type'],
  width: number | undefined,
): Primitive | undefined {
  switch (type) {
    case 'BOOLEAN':
      return 'boolean';
    case 'INT32':
      return 'int';
    case 'INT64':
      return 'long';
    case 'FLOAT':
      return 'float';
    case 'DOUBLE':
      return 'double';
    case 'BYTE_ARRAY':
      return 'binary';
    case 'FIXED_LEN_BYTE_ARRAY': {
      const fixed: Primitive = `fixed[${width ?? 0}]`;
      if (fixedSize(fixed)) {
        return fixed;
      }
      break;
    }
  }
}

function temporalParquetPrimitive(
  logical: SchemaElement['logical_type'],
  converted: SchemaElement['converted_type'],
): Primitive | undefined {
  switch (logical?.type ?? converted) {
    case 'TIME':
      if (logical?.type === 'TIME' && logical.unit === 'NANOS') {
        return 'time_ns';
      }
      if (
        logical?.type === 'TIME' &&
        (logical.unit === 'MICROS' || logical.unit === 'MILLIS')
      ) {
        return 'time';
      }
      break;
    case 'TIME_MICROS':
    case 'TIME_MILLIS':
      return 'time';
    case 'TIMESTAMP':
      if (logical?.type === 'TIMESTAMP') {
        if (logical.unit === 'NANOS') {
          return logical.isAdjustedToUTC ? 'timestamptz_ns' : 'timestamp_ns';
        }
        return logical.isAdjustedToUTC ? 'timestamptz' : 'timestamp';
      }
      break;
    case 'TIMESTAMP_MICROS':
    case 'TIMESTAMP_MILLIS':
      return 'timestamptz';
  }
}

function decimalParquetPrimitive(
  logical: SchemaElement['logical_type'],
  precision: number | undefined,
  scale: number | undefined,
): Primitive | undefined {
  const p = logical?.type === 'DECIMAL' ? logical.precision : precision;
  const s = logical?.type === 'DECIMAL' ? logical.scale : scale;
  if (p === undefined || s === undefined || s < 0) {
    return;
  }
  if (p > maxDecimalPrecision) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE', `Unsupported Parquet decimal precision ${p}`,
    );
  }
  const decimal: Primitive = `decimal(${p},${s})`;
  if (decimalParts(decimal)) {
    return decimal;
  }
}

function integerParquetPrimitive(
  logical: SchemaElement['logical_type'],
  type: SchemaElement['type'],
): Primitive | undefined {
  if (logical?.type !== 'INTEGER') {return;}
  if (logical.isSigned) {
    return unannotatedParquetPrimitive(
      type === 'INT32' || type === 'INT64' ? type : undefined, undefined,
    );
  }
  if (type === 'INT64' && logical.bitWidth === 64) {return 'uint64';}
  if (type === 'INT32') {
    if (logical.bitWidth === 32) {return 'uint32';}
    if (logical.bitWidth === 8 || logical.bitWidth === 16) {return 'int';}
  }
}

function annotatedParquetPrimitive(
  element: SchemaElement,
): Primitive | undefined {
  const {
    logical_type: logical,
    converted_type: converted,
    type,
    type_length: width,
  } = element;
  switch (logical?.type ?? converted) {
    case undefined:
      return unannotatedParquetPrimitive(type, width);
    case 'STRING':
    case 'UTF8':
      return 'string';
    case 'DATE':
      return 'date';
    case 'UUID':
      return 'uuid';
    case 'FLOAT16':
      if (type === 'FIXED_LEN_BYTE_ARRAY' && width === 2) {
        return 'float';
      }
      break;
    case 'FILE':
      if (type === undefined) {
        return 'file';
      }
      break;
    case 'NULL':
      return 'unknown';
    case 'INTEGER':
      return integerParquetPrimitive(logical, type);
    case 'INT_8':
    case 'INT_16':
    case 'INT_32':
      return 'int';
    case 'INT_64':
      return 'long';
    case 'UINT_8':
    case 'UINT_16':
      return 'int';
    case 'UINT_32':
      return 'uint32';
    case 'UINT_64':
      return 'uint64';
  }
}

function inferredParquetPrimitive(
  element: SchemaElement,
): Primitive | undefined {
  const {
    logical_type: logical,
    converted_type: converted,
    precision,
    scale,
  } = element;
  const temporal = temporalParquetPrimitive(logical, converted);
  if (temporal) {
    return temporal;
  }
  if ((logical?.type ?? converted) === 'DECIMAL') {
    return decimalParquetPrimitive(logical, precision, scale);
  }
  return annotatedParquetPrimitive(element);
}

export function storedParquetPrimitive(node: SchemaTree): Primitive {
  const primitive = inferredParquetPrimitive(node.element);
  if (primitive) {
    return primitive;
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Unsupported stored Parquet type for field ${node.element.field_id}`,
  );
}
