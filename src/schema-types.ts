import type { Primitive } from './metadata/primitive-types.js';

export type ParquetType = Exclude<Primitive, 'uint32' | 'uint64'>
  | { type: 'struct'; fields: readonly ParquetField[] }
  | { type: 'list'; element: ParquetType; elementRequired?: boolean }
  | {
      type: 'map';
      key: ParquetType;
      value: ParquetType;
      valueRequired?: boolean;
    };

export interface ParquetField {
  name: string;
  type: ParquetType;
  required?: boolean;
}

export type ParquetSchema = readonly ParquetField[];
