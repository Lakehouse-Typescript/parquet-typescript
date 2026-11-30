import type { Primitive } from '../metadata/types.js';

export type FunctionDataType =
  | Primitive
  | { type: 'list'; element: FunctionDataType }
  | { type: 'map'; key: FunctionDataType; value: FunctionDataType }
  | {
      type: 'struct';
      fields: readonly { name: string; type: FunctionDataType }[];
    };
