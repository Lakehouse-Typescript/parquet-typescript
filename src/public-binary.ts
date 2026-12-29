import type { Field, IcebergType } from './metadata/types.js';
import type { ParquetColumnBatch } from './schema-types.js';

type Row = Record<string, unknown>;

function hasBytes(type: IcebergType): boolean {
  if (typeof type === 'string') {
    return type === 'binary' || type.startsWith('fixed[') ||
      type === 'variant' || type === 'file' || type.startsWith('geo');
  }
  switch (type.type) {
    case 'list': return hasBytes(type.element);
    case 'map': return hasBytes(type.key) || hasBytes(type.value);
    case 'struct': return type.fields.some(field => hasBytes(field.type));
  }
}

// A page can share both the backing store and the same dictionary entry.
// Copy each occurrence, even identical bytes in two slots of one list.
function ownValue(value: unknown): unknown {
  if (value instanceof Uint8Array) {return new Uint8Array(value);}
  if (Array.isArray(value)) {return value.map(ownValue);}
  if (value instanceof Map) {
    return new Map(Array.from(value, ([key, item]) =>
      [ownValue(key), ownValue(item)]));
  }
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([key, item]) =>
      [key, ownValue(item)]));
  }
  return value;
}

/** Bind once at the footer. Only detach values visible to the caller. */
export class BinaryOutput {
  #names: string[] = [];
  row?: (row: Row) => Row;

  bind(fields: readonly Field[], count = fields.length): void {
    const names = fields.slice(0, count).filter(field => hasBytes(field.type))
      .map(field => field.name);
    this.#names = names;
    if (names.length) {
      this.row = row => {
        for (const name of names) {row[name] = ownValue(row[name]);}
        return row;
      };
    }
  }

  batch({ columns }: ParquetColumnBatch): void {
    for (const name of this.#names) {
      const values = columns[name];
      if (Array.isArray(values)) {
        for (let i = 0; i < values.length; i++) {
          values[i] = ownValue(values[i]);
        }
      }
    }
  }
}
