// Browser equivalent for the records and values used by Iceberg.
export function isDeepStrictEqual(left: unknown, right: unknown): boolean {
  const active = new Map<object, object>();

  function equal(a: unknown, b: unknown): boolean {
    if (Object.is(a, b)) {
      return true;
    }
    if (a === null || b === null ||
      typeof a !== 'object' || typeof b !== 'object' ||
      Object.getPrototypeOf(a) !== Object.getPrototypeOf(b)) {
      return false;
    }
    const previous = active.get(a);
    if (previous) {
      return previous === b;
    }
    active.set(a, b);
    try {
      return contentsEqual(a, b);
    } finally {
      active.delete(a);
    }
  }

  function contentsEqual(a: object, b: object): boolean {
    if (Array.isArray(a) && Array.isArray(b) && a.length !== b.length) {
      return false;
    }
    if (a instanceof Date && b instanceof Date) {
      return Object.is(a.getTime(), b.getTime());
    }
    if (a instanceof Map && b instanceof Map) {
      return sameMembers(a, b, ([key, value], [otherKey, otherValue]) =>
        equal(key, otherKey) && equal(value, otherValue));
    }
    if (a instanceof Set && b instanceof Set) {
      return sameMembers(a, b, equal);
    }
    if (a instanceof Uint8Array && b instanceof Uint8Array) {
      return a.length === b.length && a.every((byte, i) => byte === b[i]);
    }
    if (a instanceof ArrayBuffer && b instanceof ArrayBuffer) {
      return equal(new Uint8Array(a), new Uint8Array(b));
    }
    if (a instanceof DataView && b instanceof DataView) {
      return equal(
        new Uint8Array(a.buffer, a.byteOffset, a.byteLength),
        new Uint8Array(b.buffer, b.byteOffset, b.byteLength),
      );
    }
    const keys = enumerableKeys(a);
    if (keys.length !== enumerableKeys(b).length) {
      return false;
    }
    const left = a as Record<PropertyKey, unknown>;
    const right = b as Record<PropertyKey, unknown>;
    return keys.every((key) =>
      Object.prototype.propertyIsEnumerable.call(b, key) &&
      equal(left[key], right[key]));
  }

  return equal(left, right);
}

function enumerableKeys(value: object): PropertyKey[] {
  return Reflect.ownKeys(value).filter((key) =>
    Object.prototype.propertyIsEnumerable.call(value, key));
}

function sameMembers<T>(
  left: Iterable<T> & { size: number },
  right: Iterable<T> & { size: number },
  equal: (left: T, right: T) => boolean,
): boolean {
  if (left.size !== right.size) {
    return false;
  }
  const remaining = new Set(right);
  for (const value of left) {
    let found = false;
    for (const candidate of remaining) {
      if (equal(value, candidate)) {
        remaining.delete(candidate);
        found = true;
        break;
      }
    }
    if (!found) {
      return false;
    }
  }
  return true;
}
