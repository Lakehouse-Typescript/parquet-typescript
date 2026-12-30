import type { Primitive } from './metadata/primitive-types.js';

/** A literal name or a path through struct fields, including list elements. */
export type ParquetColumn = string | readonly string[];

export interface ParquetColumnBatch {
  readonly rowCount: number;
  readonly columns: Readonly<Record<string, readonly unknown[] | Int32Array>>;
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
