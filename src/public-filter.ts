import { IcebergError } from './errors.js';
import { spatialFilter } from './geo/spatial-filter.js';
import type {
  ParquetReadProjection, ParquetValueFilter,
} from './io/read-projection.js';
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
  scalar?: ParquetValueFilter;
  pageFilter?: ParquetValueFilter;
  matches(row: Row): boolean;
  mightMatch(metrics: PredicateMetrics): boolean;
}

type Lookup = (name: string, child?: string) => Field;
type BindFilter = (lookup: Lookup) => BoundFilter;
type Choices = { column: string; values: Literal | Literal[] };
type Prepared = BindFilter | Choices;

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

// Public reads and validated literals both format decimals at the column's
// scale and UUIDs in lowercase. Compare those canonical strings directly.
function canonicalText(type: Primitive): boolean {
  return type === 'uuid' || type.startsWith('decimal(');
}

function directEquality(type: Primitive): boolean {
  return type === 'int' || type === 'long' || type === 'string' ||
    type === 'float' || type === 'double' || type === 'boolean' ||
    canonicalText(type);
}

function comparison(
  field: Field, type: Primitive, op: Comparison['op'], value: Literal,
): BoundFilter {
  const { id, name } = field;
  const target = literal(type, value);
  const order = (input: unknown) => compare(type, input, target);
  const matchesValue = op === 'eq' && directEquality(type)
    ? (input: unknown) => input === target
    : (input: unknown) => input != null && !Number.isNaN(input) &&
      matchesOrder(op, order(input));
  const scalar = { field, matchesValue };
  return {
    scalar,
    ...(op === 'eq' && { pageFilter: scalar }),
    matches: row => matchesValue(row[name]),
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
            (upper === undefined || order(upper) >= 0) &&
            metrics.mightContain?.(id, type, target) !== false;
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

const hashThreshold = 8;

// Keep sorted targets for pruning. Hash larger lists when JS equality
// agrees with eq, including both signs of zero. NaN literals are rejected.
function membership(
  field: Field, type: Primitive, values: readonly Literal[],
): BoundFilter {
  const { id, name } = field;
  const sorted = values.map(value => literal(type, value))
    .sort((a, b) => compare(type, a, b));
  const targets = sorted.filter((value, index) => {
    const previous = sorted[index - 1];
    return previous === undefined || compare(type, previous, value) !== 0;
  });
  function lowerBound(input: unknown) {
    let start = 0;
    let end = targets.length;
    while (start < end) {
      const mid = Math.floor((start + end) / 2);
      const target = targets[mid];
      if (target !== undefined && compare(type, input, target) > 0) {
        start = mid + 1;
      } else {
        end = mid;
      }
    }
    return start;
  }
  // Even a short binary search would parse decimal or UUID text at every step.
  const members = canonicalText(type) ||
    (targets.length >= hashThreshold && directEquality(type))
    ? new Set<unknown>(targets) : undefined;
  function matchesValue(input: unknown) {
    if (members) {
      return members.has(input);
    }
    if (input == null || Number.isNaN(input)) {
      return false;
    }
    const target = targets[lowerBound(input)];
    return target !== undefined && compare(type, input, target) === 0;
  }
  const scalar = { field, matchesValue };
  return {
    scalar,
    pageFilter: scalar,
    matches: row => matchesValue(row[name]),
    mightMatch(metrics) {
      if (!targets.length ||
          metrics.nullCounts?.get(id) === metrics.recordCount) {
        return false;
      }
      const [lo, hi] = decodeMetricBounds(
        type, metrics.lowerBounds?.get(id), metrics.upperBounds?.get(id),
      );
      const start = lo === undefined ? 0 : lowerBound(lo);
      for (let i = start; i < targets.length; i++) {
        const value = targets[i];
        if (value === undefined || (hi !== undefined &&
            compare(type, hi, value) < 0)) {
          break;
        }
        if (metrics.mightContain?.(id, type, value) !== false) {
          return true;
        }
      }
      return false;
    },
  };
}

function scalar(value: Literal): Literal {
  if (value instanceof Uint8Array) {
    return new Uint8Array(value);
  }
  if (Number.isNaN(value) ||
      !['boolean', 'string', 'number', 'bigint'].includes(typeof value)) {
    invalid('expected a scalar value other than null or NaN');
  }
  return value;
}

function checkKeys(filter: ParquetFilter, keys: string[]): void {
  for (const key of Object.keys(filter)) {
    if (!keys.includes(key)) {
      invalid('unexpected property ' + key);
    }
  }
}

function combineValues(
  op: 'and' | 'or', filters: (ParquetValueFilter | undefined)[],
): ParquetValueFilter | undefined {
  const field = filters[0]?.field;
  if (!field) {
    return;
  }
  const matchers: ParquetValueFilter['matchesValue'][] = [];
  for (const filter of filters) {
    if (filter?.field !== field) {
      return;
    }
    matchers.push(filter.matchesValue);
  }
  const all = op === 'and';
  const matchesValue = (value: unknown) => {
    for (const matches of matchers) {
      if (matches(value) !== all) {
        return !all;
      }
    }
    return all;
  };
  return { field, matchesValue };
}

function combineFilters(op: 'and' | 'or', tests: BoundFilter[]): BoundFilter {
  const combine = op === 'and' ? 'every' : 'some';
  const mightMatch = (metrics: PredicateMetrics) =>
    tests[combine](test => test.mightMatch(metrics));
  const scalar = combineValues(op, tests.map(test => test.scalar));
  if (scalar) {
    return {
      scalar, pageFilter: scalar, mightMatch,
      matches: row => scalar.matchesValue(row[scalar.field.name]),
    };
  }
  // One necessary condition can narrow an AND. For OR, every branch
  // must supply a condition on the same column. In both cases a key hit
  // is only a candidate, so keep checking the whole predicate on rows.
  const pageFilter = op === 'and'
    ? tests.find(test => test.pageFilter)?.pageFilter
    : combineValues(op, tests.map(test => test.pageFilter));
  return {
    ...(pageFilter && { pageFilter }),
    mightMatch,
    matches: row => tests[combine](test => test.matches(row)),
  };
}

function binder(prepared: Prepared): BindFilter {
  if (typeof prepared === 'function') {
    return prepared;
  }
  const { column, values } = prepared;
  return bindScalar(column, (field, type) => Array.isArray(values)
    ? membership(field, type, values)
    : comparison(field, type, 'eq', values));
}

function prepareGroup(op: 'and' | 'or', children: Prepared[]): Prepared {
  // A disjunction of equalities on the same column is a single IN. Keep
  // the validated literals so nested alternatives share one lookup.
  const first = children[0];
  // Short ORs can test a few direct comparisons faster than a binary search.
  if (op === 'or' && children.length >= hashThreshold &&
      first && typeof first !== 'function' &&
      children.every((child): child is Choices =>
        typeof child !== 'function' && child.column === first.column)) {
    return {
      column: first.column, values: children.flatMap(child => child.values),
    };
  }
  const bindings = children.map(binder);
  return lookup => combineFilters(op, bindings.map(bind => bind(lookup)));
}

function prepare(
  filter: ParquetFilter, names: Set<string>, equality: Set<string>,
  depth: number,
): Prepared {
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
      prepare(child, names, equality, depth + 1));
    return prepareGroup(op, children);
  }
  if (!('column' in filter) || typeof filter.column !== 'string') {
    invalid('expected a column name');
  }
  const { column } = filter;
  names.add(column);
  if (op === 'bbox') {
    checkKeys(filter, [
      'op', 'column', 'bbox', 'covering', 'encoding', 'edges',
    ]);
    if (filter.covering !== undefined) {names.add(filter.covering);}
    return spatialFilter(filter);
  }
  if (op === 'is-null' || op === 'not-null' ||
      op === 'is-nan' || op === 'not-nan') {
    checkKeys(filter, ['op', 'column']);
    return lookup => {
      const field = lookup(column);
      const { id, type } = field;
      const nan = op === 'is-nan' || op === 'not-nan';
      const positive = op === 'is-null' || op === 'is-nan';
      if (nan && type !== 'float' && type !== 'double') {
        invalid('expected a floating-point column: ' + column);
      }
      const matchesValue = (input: unknown) =>
        (nan ? Number.isNaN(input) : input == null) === positive;
      return {
        scalar: { field, matchesValue },
        matches: row => matchesValue(row[column]),
        mightMatch(metrics) {
          const counts = nan ? metrics.nanCounts : metrics.nullCounts;
          return counts?.get(id) !== (positive ? 0n : metrics.recordCount);
        },
      };
    };
  }
  if (op === 'in') {
    checkKeys(filter, ['op', 'column', 'values']);
    if (!Array.isArray(filter.values)) {
      invalid('in requires a values array');
    }
    const values = Array.from(filter.values, scalar);
    if (values.length) {
      equality.add(column);
    }
    return { column, values };
  }
  checkKeys(filter, ['op', 'column', 'value']);
  if (!['eq', 'neq', 'gt', 'gte', 'lt', 'lte'].includes(op) ||
      !('value' in filter)) {
    invalid('expected a comparison operator and a value');
  }
  if (op === 'eq') {
    equality.add(column);
    return { column, values: scalar(filter.value) };
  }
  const value = scalar(filter.value);
  return bindScalar(column, (field, type) =>
    comparison(field, type, op, value));
}

function bindScalar(
  column: string, bind: (field: Field, type: Primitive) => BoundFilter,
): BindFilter {
  return lookup => {
    const field = lookup(column);
    if (typeof field.type !== 'string') {
      invalid('expected a scalar column: ' + column);
    }
    return bind(field, field.type);
  };
}

/** Bind names to physical field IDs once, when the footer has been read. */
export function prepareFilter(
  filter: ParquetFilter, columns: readonly string[] | undefined,
  columnar = false,
) {
  const names = new Set<string>();
  const equality = new Set<string>();
  const bind = binder(prepare(filter, names, equality, 1));
  const output = columns && [...columns];
  const selected = output && [...new Set([...output, ...names])];
  const template = output && selected?.length !== output.length
    ? rowTemplate(output) : undefined;
  const fieldIds = new Set<number>();
  const bloomFieldIds = new Set<number>();
  let bound: BoundFilter;
  const pruning: NonNullable<ParquetReadProjection['parquetPruning']> = {
    fieldIds,
    ...(equality.size && { bloomFieldIds }),
    mightMatch: metrics => bound.mightMatch(metrics),
    onSkip() {},
  };
  return {
    columns: selected,
    bind(schema: Schema) {
      const fields = new Map(schema.fields.map(field => [field.name, field]));
      bound = bind((name, child) => {
        const root = fields.get(name);
        const field = child === undefined ? root :
          (typeof root?.type === 'object' && root.type.type === 'struct' &&
            root.type.fields.find(value => value.name === child));
        if (!field) {
          invalid('unknown column: ' + name);
        }
        fieldIds.add(field.id);
        if (equality.has(name)) {
          bloomFieldIds.add(field.id);
        }
        return field;
      });
      if (bound.pageFilter) {
        pruning.pageFilter = bound.pageFilter;
      }
      if (bound.scalar && (columnar || bound.pageFilter || template)) {
        pruning.columnFilter = {
          ...bound.scalar,
          outputCount: output?.length ?? schema.fields.length,
        };
      }
    },
    pruning,
    selectRow(row: Row) {
      if (!bound.matches(row)) {
        return;
      }
      if (columnar || !template || !output) {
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
