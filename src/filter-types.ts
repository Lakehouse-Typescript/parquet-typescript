/** A predicate on top-level Parquet columns. Comparisons exclude nulls. */
export type ParquetFilter =
  | {
      readonly op: 'and' | 'or';
      readonly predicates: readonly ParquetFilter[];
    }
  | {
      readonly column: string;
      readonly op: 'is-null' | 'not-null';
    }
  | {
      readonly column: string;
      readonly op: 'eq' | 'neq' | 'lt' | 'lte' | 'gt' | 'gte';
      readonly value: boolean | number | bigint | string | Uint8Array;
    };
