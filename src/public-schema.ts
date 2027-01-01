import { IcebergError } from './errors.js';
import { validateSchema } from './metadata/schema.js';
import type {
  Field,
  IcebergType,
  Primitive,
  Schema,
} from './metadata/types.js';
import { storedParquetPrimitive } from './parquet/read/layout.js';
import { parquetListElement } from './parquet/schema.js';
import type { SchemaTree } from './parquet/types.js';
import { writeNullColumns } from './parquet/write/types.js';
import { fileChildCount } from './values/file.js';

import type {
  ParquetColumn,
  ParquetField,
  ParquetSchema,
  ParquetType,
} from './schema-types.js';

export const emptySchema: Schema = {
  type: 'struct', 'schema-id': 0, fields: [],
};

export function writeSchema(fields: ParquetSchema): Schema {
  // Reserve IDs throughout the tree before assigning any implicit ones.
  const reserved = new Set<number>();
  function reserve(type: ParquetType, id?: number) {
    if (id !== undefined) {
      if (!Number.isSafeInteger(id)) {
        throw new IcebergError('INVALID_ARGUMENT', 'Expected integer field ID');
      }
      reserved.add(id);
      if (type === 'file') {
        for (let n = 1; n <= fileChildCount; n++) {reserved.add(id + n);}
      }
    }
    if (typeof type === 'string') {return;}
    switch (type.type) {
      case 'struct':
        for (const field of type.fields) {reserve(field.type, field.id);}
        break;
      case 'list':
        reserve(type.element, type.elementId);
        break;
      case 'map':
        reserve(type.key, type.keyId);
        reserve(type.value, type.valueId);
        break;
    }
  }
  for (const field of fields) {reserve(field.type, field.id);}
  let nextId = 1;
  function assign(type: ParquetType, id?: number) {
    if (id !== undefined) {return id;}
    // A file value stores its six children immediately after the parent.
    const children = type === 'file' ? fileChildCount : 0;
    let start = nextId;
    while (nextId <= start + children) {
      if (reserved.has(nextId++)) {start = nextId;}
    }
    return start;
  }
  const convertType = (type: ParquetType): IcebergType => {
    if (typeof type === 'string') {return type;}
    switch (type.type) {
      case 'struct':
        return { type: 'struct', fields: type.fields.map(convertField) };
      case 'list':
        return {
          type: 'list',
          'element-id': assign(type.element, type.elementId),
          element: convertType(type.element),
          'element-required': type.elementRequired ?? false,
        };
      case 'map':
        return {
          type: 'map',
          'key-id': assign(type.key, type.keyId), key: convertType(type.key),
          'value-id': assign(type.value, type.valueId),
          value: convertType(type.value),
          'value-required': type.valueRequired ?? false,
        };
    }
  };
  const convertField = ({ id, name, type, required }: ParquetField): Field => ({
    id: assign(type, id), name, required: required ?? false,
    type: convertType(type),
  });
  const schema = {
    ...emptySchema, fields: fields.map(convertField), [writeNullColumns]: true,
  };
  validateSchema(schema);
  return schema;
}

function inferPrimitive(node: SchemaTree, int96Unit: 'us' | 'ns'): Primitive {
  const {
    type,
    logical_type: logicalType,
    converted_type: convertedType,
  } = node.element;
  switch (logicalType?.type ?? convertedType) {
    case 'ENUM':
    case 'JSON': return 'string';
    case 'BSON': return 'binary';
    case 'GEOMETRY': return 'geometry';
    case 'GEOGRAPHY': {
      const algorithm = logicalType?.type === 'GEOGRAPHY' &&
        logicalType.algorithm;
      return algorithm ? `geography(OGC:CRS84,${algorithm})` : 'geography';
    }
    case 'VARIANT': return 'variant';
  }
  if (type === 'INT96') {return int96Unit === 'ns' ? 'timestamp_ns' : 'timestamp';}
  return storedParquetPrimitive(node);
}

// A null entry requests the whole subtree. Maps preserve caller order.
type Selection = Map<string, Selection | null>;

export function prepareProjection(
  columns: readonly ParquetColumn[] | undefined,
) {
  if (columns === undefined) {return;}
  if (!Array.isArray(columns)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected Parquet columns');
  }
  const roots: Selection = new Map();
  let nested = false;
  for (const column of columns) {
    const path = typeof column === 'string' ? [column] : column;
    if (!Array.isArray(path) || !path.length) {
      throw new IcebergError('INVALID_ARGUMENT', 'Expected a column path');
    }
    let level = roots;
    for (const [index, name] of path.entries()) {
      if (typeof name !== 'string') {
        throw new IcebergError('INVALID_ARGUMENT', 'Expected a field name');
      }
      const last = index === path.length - 1;
      const prior = level.get(name);
      if (prior === null || (last && prior !== undefined)) {
        throw new IcebergError(
          'INVALID_ARGUMENT', 'Repeated column in projection',
        );
      }
      if (last) {
        level.set(name, null);
      } else {
        nested = true;
        const children: Selection = prior ?? new Map();
        level.set(name, children);
        level = children;
      }
    }
  }
  return { names: [...roots.keys()], nested: nested ? roots : undefined };
}

export function readSchema(
  tree: SchemaTree, columns: readonly string[] | undefined,
  nested?: Selection, int96Unit: 'us' | 'ns' = 'us',
): Schema {
  const ids = new Set<number>();
  function collectIds(node: SchemaTree) {
    const id = node.element.field_id;
    if (id !== undefined) {ids.add(id);}
    node.children.forEach(collectIds);
  }
  collectIds(tree);
  let nextId = 1;
  function freshId(): number {
    while (ids.has(nextId)) {nextId++;}
    return nextId++;
  }
  function fieldId(node: SchemaTree): number {
    const id = node.element.field_id;
    if (id !== undefined) {return id;}
    const assigned = freshId();
    node.element = { ...node.element, field_id: assigned };
    return assigned;
  }
  function fieldType(node: SchemaTree, selection?: Selection): IcebergType {
    const annotation =
      node.element.logical_type?.type ?? node.element.converted_type;
    if (node.element.type === undefined && annotation === undefined) {
      return {
        type: 'struct',
        fields: select(node, selection && [...selection.keys()], selection),
      };
    }
    if (annotation === 'LIST') {
      const element = parquetListElement(node);
      if (!element) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet list');
      }
      return {
        type: 'list',
        'element-id': fieldId(element),
        element: fieldType(element, selection),
        'element-required': element.element.repetition_type !== 'OPTIONAL',
      };
    }
    if (selection) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Expected a struct at ' + JSON.stringify(node.path),
      );
    }
    if (annotation === 'MAP') {
      const [entry] = node.children;
      const [key, value] = entry?.children ?? [];
      if (node.children.length !== 1 ||
          entry?.element.repetition_type !== 'REPEATED' ||
          entry.children.length > 2 ||
          key?.element.repetition_type !== 'REQUIRED' ||
          value?.element.repetition_type === 'REPEATED') {
        throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet map');
      }
      // A key-only MAP represents null values. Reserve a distinct ID for
      // the logical value without adding a physical column to the read plan.
      return {
        type: 'map', 'key-id': fieldId(key), key: fieldType(key),
        'value-id': value ? fieldId(value) : freshId(),
        value: value ? fieldType(value) : 'unknown',
        'value-required': value?.element.repetition_type === 'REQUIRED',
      };
    }
    return inferPrimitive(node, int96Unit);
  }
  function field(node: SchemaTree, selection?: Selection): Field {
    if (node.element.repetition_type === 'REPEATED') {
      // A bare repeated field represents a required list of required items.
      // Add the implicit list to the read plan, keeping the original leaf
      // paths so the projected columns still resolve to the stored chunks.
      const id = fieldId(node);
      const { field_id: _id, ...item } = node.element;
      const element = { ...item, name: 'array' };
      node.children = [{ ...node, element }];
      node.element = {
        name: item.name, repetition_type: 'REQUIRED', field_id: id,
        converted_type: 'LIST', num_children: 1,
      };
      node.count++;
    }
    return {
      id: fieldId(node), name: node.element.name,
      required: node.element.repetition_type === 'REQUIRED',
      type: fieldType(node, selection),
    };
  }
  function select(
    parent: SchemaTree, names: readonly string[] | undefined,
    selection?: Selection,
  ): Field[] {
    if (!names) {return parent.children.map(node => field(node));}
    const byName = new Map(
      parent.children.map((node) => [node.element.name, node]),
    );
    return names.map((name) => {
      const node = byName.get(name);
      if (!node) {
        throw new IcebergError(
          'INVALID_ARGUMENT', `Unknown Parquet column: ${name}`,
        );
      }
      return field(node, selection?.get(name) ?? undefined);
    });
  }
  return { ...emptySchema, fields: select(tree, columns, nested) };
}
