import type { Primitive } from './metadata/primitive-types.js';

/** A literal name or a path through struct fields, including list elements. */
export type ParquetColumn = string | readonly string[];

export type ParquetRow<Name extends string = string> = Record<Name, unknown>;

export type ParquetVector = readonly unknown[] | Int32Array;

export interface ParquetColumnBatch<Name extends string = string> {
  readonly rowCount: number;
  /** A lookup by an arbitrary name can miss the file's actual columns. */
  readonly columns: {
    readonly [Key in Name]: Record<never, never> extends Record<Key, unknown>
      ? ParquetVector | undefined : ParquetVector;
  };
}

export type ParquetType = Exclude<Primitive, 'uint32' | 'uint64'>
  | { type: 'struct'; fields: readonly ParquetField[] }
  | {
      type: 'list';
      element: ParquetType;
      elementId?: number;
      elementRequired?: boolean;
    }
  | {
      type: 'map';
      key: ParquetType;
      keyId?: number;
      value: ParquetType;
      valueId?: number;
      valueRequired?: boolean;
    };

export interface ParquetField {
  /** Stable Parquet field ID. Omit to allocate an unused positive ID. */
  id?: number;
  name: string;
  type: ParquetType;
  required?: boolean;
}

export type ParquetSchema = readonly ParquetField[];
