export const icebergPrimitiveNames = Object.freeze({
  boolean: true,
  int: true,
  long: true,
  float: true,
  double: true,
  date: true,
  time: true,
  time_ns: true,
  timestamp: true,
  timestamptz: true,
  timestamp_ns: true,
  timestamptz_ns: true,
  string: true,
  uuid: true,
  binary: true,
  unknown: true,
  variant: true,
});

export type Primitive =
  | keyof typeof icebergPrimitiveNames
  | 'uint32'
  | 'uint64'
  | 'file'
  | 'geometry'
  | 'geography'
  | `geometry(${string})`
  | `geography(${string})`
  | `fixed[${number}]`
  | `decimal(${number},${number})`
  | `decimal(${number}, ${number})`;
