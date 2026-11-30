import { IcebergError } from '../../errors.js';
import { binary, formatDecimal, signedValue } from '../../values/conversion.js';

function coefficient(value: unknown): bigint {
  if (typeof value === 'bigint') {
    return value;
  }
  return typeof value === 'number' ? BigInt(value) : signedValue(binary(value));
}

export function parquetDecimalReader(
  type: string,
  precision: number,
  scale: number,
  unscaled = false,
): (value: unknown) => string | bigint {
  const limit = 10n ** BigInt(precision);
  const minimum = -limit;
  function checked(value: bigint): bigint {
    if (value <= minimum || value >= limit) {
      const text = formatDecimal(value, scale);
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Value ${text} exceeds the precision of ${type}`,
      );
    }
    return value;
  }
  if (unscaled) {
    return (value) => checked(coefficient(value));
  }
  let recent: Map<bigint, string> | undefined = new Map();
  let hits = 0;
  return (value) => {
    const number = coefficient(value);
    const cached = recent?.get(number);
    if (cached !== undefined) {
      hits++;
      return cached;
    }
    const text = formatDecimal(checked(number), scale);
    if (recent) {
      if (recent.size < 128) {
        recent.set(number, text);
      } else if (hits < 128) {
        recent = undefined;
      }
    }
    return text;
  };
}
