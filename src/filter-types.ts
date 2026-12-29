type Literal = boolean | number | bigint | string | Uint8Array;

/** A predicate on top-level Parquet columns. Comparisons exclude nulls. */
export type ParquetFilter =
  | {
      /** Inclusive XY envelope overlap, in the column's coordinate system. */
      readonly op: 'bbox';
      readonly column: string;
      readonly bbox: readonly number[];
      /** Optional GeoParquet covering struct for index pruning. */
      readonly covering?: string;
      readonly encoding?: import('./geo/metadata.js').Encoding;
      readonly edges?: import('./geo/metadata.js').Edges;
    }
  | {
      readonly op: 'and' | 'or';
      readonly predicates: readonly ParquetFilter[];
    }
  | {
      readonly column: string;
      readonly op: 'is-null' | 'not-null' | 'is-nan' | 'not-nan';
    }
  | {
      readonly column: string;
      readonly op: 'in';
      readonly values: readonly Literal[];
    }
  | {
      readonly column: string;
      readonly op: 'eq' | 'neq' | 'lt' | 'lte' | 'gt' | 'gte';
      readonly value: Literal;
    };
