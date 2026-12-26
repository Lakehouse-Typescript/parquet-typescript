import { IcebergError } from './errors.js';
import type { ParquetFilter } from './filter-types.js';
import type { Field, Primitive, Schema } from './metadata/types.js';
import {
  compareValues, decodeMetricBounds, hasBounds,
} from './metrics/bounds-values.js';
import type { PredicateMetrics } from './predicate/types.js';
import type { Row } from './rows/index.js';
import { rowTemplate } from './rows/wide-row-factory.js';
import { primitiveValue } from './values/primitive.js';

type Comparison = Extract<ParquetFilter, { value: unknown }>;
type Literal = Comparison['value'];

interface BoundFilter {
  matches(row: Row): boolean;
  mightMatch(metrics: PredicateMetrics): boolean;
}

type Lookup = (name: string) => Field;
type BindFilter = (lookup: Lookup) => BoundFilter;

function invalid(message: string): never {
  throw new IcebergError(
    'INVALID_ARGUMENT', 'Invalid Parquet filter: ' + message,
  );
}

function literal(type: Primitive, value: Literal): Literal {
  if (type === 'uint32' || type === 'uint64') {
    const unsigned = typeof value === 'number' && Number.isSafeInteger(value)
      ? BigInt(value) : value;
    const bits = type === 'uint32' ? 32 : 64;
    if (typeof unsigned !== 'bigint' ||
        BigInt.asUintN(bits, unsigned) !== unsigned) {
      invalid('expected an unsigned integer for ' + type);
    }
    return bits === 32 ? Number(unsigned) : unsigned;
  }
  if (!hasBounds(type)) {
    invalid('cannot compare values of type ' + type);
  }
  return primitiveValue(type, value);
}

function compare(type: Primitive, value: unknown, target: Literal): number {
  // Treat both signs of zero as equal, including in min/max statistics.
  if (value === target) {
    return 0;
  }
  if (type === 'uint32' || type === 'uint64') {
    return compareValues('long', value, target);
  }
  return compareValues(type, value, target);
}

function matchesOrder(op: Comparison['op'], order: number): boolean {
  switch (op) {
    case 'eq': return order === 0;
    case 'neq': return order !== 0;
    case 'gt': return order > 0;
    case 'gte': return order >= 0;
    case 'lt': return order < 0;
    case 'lte': return order <= 0;
  }
}

function comparison(
  { id, name }: Field, type: Primitive, op: Comparison['op'], value: Literal,
): BoundFilter {
  const target = literal(type, value);
  const order = (input: unknown) => compare(type, input, target);
  return {
    matches(row) {
      const input = row[name];
      return input != null && !Number.isNaN(input) &&
        matchesOrder(op, order(input));
    },
    mightMatch(metrics) {
      if (metrics.nullCounts?.get(id) === metrics.recordCount) {
        return false;
      }
      const [lower, upper] = decodeMetricBounds(
        type, metrics.lowerBounds?.get(id), metrics.upperBounds?.get(id),
      );
      // Bounds can be absent or conservative. Only rule out impossible rows.
      switch (op) {
        case 'eq':
          return (lower === undefined || order(lower) <= 0) &&
            (upper === undefined || order(upper) >= 0);
        case 'neq':
          return lower === undefined || upper === undefined ||
            order(lower) !== 0 || order(upper) !== 0;
        case 'lt':
        case 'lte':
          return lower === undefined || matchesOrder(op, order(lower));
        case 'gt':
        case 'gte':
          return upper === undefined || matchesOrder(op, order(upper));
      }
    },
  };
}

function checkKeys(filter: ParquetFilter, keys: string[]): void {
  for (const key of Object.keys(filter)) {
    if (!keys.includes(key)) {
      invalid('unexpected property ' + key);
    }
  }
}

function prepare(
  filter: ParquetFilter, names: Set<string>, depth: number,
): BindFilter {
  if (!filter || typeof filter !== 'object' || depth > 64) {
    invalid('expected a predicate with at most 64 levels');
  }
  const { op } = filter;
  if (op === 'and' || op === 'or') {
    checkKeys(filter, ['op', 'predicates']);
    const { predicates } = filter;
    if (!Array.isArray(predicates) || !predicates.length) {
      invalid(op + ' requires a nonempty predicates array');
    }
    const children = Array.from(predicates, child =>
      prepare(child, names, depth + 1));
    return lookup => {
      const tests = children.map(bind => bind(lookup));
      const combine = op === 'and' ? 'every' : 'some';
      return {
        matches: row => tests[combine](test => test.matches(row)),
        mightMatch: metrics => tests[combine](test => test.mightMatch(metrics)),
      };
    };
  }
  if (!('column' in filter) || typeof filter.column !== 'string') {
    invalid('expected a column name');
  }
  const { column } = filter;
  names.add(column);
  if (op === 'is-null' || op === 'not-null') {
    checkKeys(filter, ['op', 'column']);
    return lookup => {
      const { id } = lookup(column);
      return {
        matches: row => (row[column] == null) === (op === 'is-null'),
        mightMatch({ nullCounts, recordCount }) {
          const nulls = nullCounts?.get(id);
          return op === 'is-null' ? nulls !== 0n : nulls !== recordCount;
        },
      };
    };
  }
  checkKeys(filter, ['op', 'column', 'value']);
  if (!['eq', 'neq', 'gt', 'gte', 'lt', 'lte'].includes(op) ||
      !('value' in filter)) {
    invalid('expected a comparison operator and a value');
  }
  const { value } = filter;
  if (value instanceof Uint8Array) {
    return bindComparison(column, op, new Uint8Array(value));
  }
  if (Number.isNaN(value) ||
      !['boolean', 'string', 'number', 'bigint'].includes(typeof value)) {
    invalid('expected a scalar value other than null or NaN');
  }
  return bindComparison(column, op, value);
}

function bindComparison(
  column: string, op: Comparison['op'], value: Literal,
): BindFilter {
  return lookup => {
    const field = lookup(column);
    if (typeof field.type !== 'string') {
      invalid('expected a scalar column: ' + column);
    }
    return comparison(field, field.type, op, value);
  };
}

/** Bind names to physical field IDs once, when the footer has been read. */
export function prepareFilter(
  filter: ParquetFilter, columns: readonly string[] | undefined,
) {
  const names = new Set<string>();
  const bind = prepare(filter, names, 1);
  const output = columns && [...columns];
  const selected = output && [...new Set([...output, ...names])];
  const template = output && selected?.length !== output.length
    ? rowTemplate(output) : undefined;
  const fieldIds = new Set<number>();
  let bound: BoundFilter;
  return {
    columns: selected,
    bind(schema: Schema) {
      const fields = new Map(schema.fields.map(field => [field.name, field]));
      bound = bind(name => {
        const field = fields.get(name);
        if (!field) {
          invalid('unknown column: ' + name);
        }
        fieldIds.add(field.id);
        return field;
      });
    },
    pruning: {
      fieldIds,
      mightMatch: (metrics: PredicateMetrics) => bound.mightMatch(metrics),
      onSkip() {},
    },
    selectRow(row: Row) {
      if (!bound.matches(row)) {
        return;
      }
      if (!template || !output) {
        return row;
      }
      const result: Row = { ...template };
      for (const name of output) {
        result[name] = row[name];
      }
      return result;
    },
  };
}
