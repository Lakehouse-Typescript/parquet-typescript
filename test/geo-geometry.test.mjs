import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  checkOrientation,
  decodeNative,
  decodeWKB,
  encodeNative,
  encodeWKB,
  geometryBounds,
  geometryType,
  nativeType,
} from '../dist/geo/geometry.js';

function samples(axes) {
  const p = (x, y) => [x, y, 3, -7].slice(0, axes.length);
  const line = [p(0, -2), p(4, 0)];
  const polygon = [[...line, p(-1, 8), p(0, -2)]];
  const tag = axes === 'XYM' ? { dimensions: axes } : {};
  const types = [
    { type: 'Point', coordinates: p(1, 2) },
    { type: 'LineString', coordinates: line },
    { type: 'Polygon', coordinates: polygon },
    { type: 'MultiPoint', coordinates: line },
    { type: 'MultiLineString', coordinates: [line, line] },
    { type: 'MultiPolygon', coordinates: [polygon, polygon] },
  ].map((geometry) => ({ ...geometry, ...tag }));
  return [
    ...types,
    { type: 'GeometryCollection', geometries: types, ...tag },
  ];
}

function empty(type, axes) {
  const geometry =
    type === 'GeometryCollection'
      ? { type, geometries: [] }
      : { type, coordinates: [] };
  if (axes !== 'XY') {
    geometry.dimensions = axes;
  }
  return geometry;
}

for (const [offset, axes] of ['XY', 'XYZ', 'XYM', 'XYZM'].entries()) {
  test(`ISO ${axes} WKB type codes, coordinates and empty geometries`, () => {
    for (const [index, geometry] of samples(axes).entries()) {
      const blank = empty(geometry.type, axes);
      assert.equal(geometryBounds(blank), undefined);
      for (const input of [geometry, blank]) {
        const suffix = offset === 0 ? '' : ' ' + axes.slice(2);
        assert.equal(geometryType(input), input.type + suffix);
        for (const littleEndian of [true, false]) {
          const bytes = encodeWKB(input, { littleEndian });
          assert.equal(bytes[0], +littleEndian);
          const code = new DataView(bytes.buffer).getUint32(1, littleEndian);
          assert.equal(code, offset * 1000 + index + 1);
          assert.deepEqual(decodeWKB(bytes), input);
        }
      }
    }
  });
}

test('WKB point matches independent big- and little-endian vectors', () => {
  const p = { type: 'Point', coordinates: [1, 2] };
  const le = Buffer.from('0101000000000000000000F03F0000000000000040', 'hex');
  const be = Buffer.from('00000000013FF00000000000004000000000000000', 'hex');
  assert.deepEqual(encodeWKB(p), new Uint8Array(le));
  assert.deepEqual(encodeWKB(p, { littleEndian: false }), new Uint8Array(be));
  // A child can override the containing geometry's byte order.
  const head = Buffer.from('010400000002000000', 'hex');
  const framed = Buffer.concat([
    Buffer.alloc(3),
    head,
    be,
    le,
    Buffer.alloc(1),
  ]);
  assert.deepEqual(decodeWKB(framed.subarray(3, -1)), {
    type: 'MultiPoint',
    coordinates: [
      [1, 2],
      [1, 2],
    ],
  });
});

test('every incomplete WKB prefix fails with a bounded read error', () => {
  for (const geometry of samples('XY')) {
    const bytes = encodeWKB(geometry);
    for (let end = 0; end < bytes.length; end++) {
      assert.throws(() => decodeWKB(bytes.subarray(0, end)), {
        icebergCode: 'CORRUPT_DATA',
        message: /truncated geometry/,
      });
    }
  }
});

test('WKB verifies framing, counts, dimensions and child types', () => {
  for (const [hex, message] of [
    ['0201000000', /byte order/],
    ['0100000000', /unsupported ISO/],
    ['0101000080', /unsupported ISO/],
    ['0101000020', /unsupported ISO/],
    ['0107000000ffffffff', /truncated/],
    ['0103000000ffffffff', /truncated/],
    ['0102000000ffffffff', /truncated/],
    ['01020000000000000000', /trailing/],
    ['010500000001000000010300000000000000', /expected LineString/],
    ['01070000000100000001ea03000000000000', /expected XY member/],
  ]) {
    assert.throws(() => decodeWKB(Buffer.from(hex, 'hex')), message);
  }
  const point = encodeWKB({ type: 'Point', coordinates: [3, 4] });
  const view = new DataView(point.buffer);
  for (const v of [Infinity, -Infinity, NaN]) {
    view.setFloat64(5, v, true);
    assert.throws(() => decodeWKB(point), /non-finite/);
  }
  const line = new Uint8Array(25);
  line.set([1, 2, 0, 0, 0, 1]);
  assert.throws(() => decodeWKB(line), /at least two/);
  const ring = encodeWKB(samples('XY')[2]);
  new DataView(ring.buffer).setFloat64(13, 99, true);
  assert.throws(() => decodeWKB(ring), /Unclosed/);
});

test('depth limits apply to both WKB data and object graphs', () => {
  const child = { type: 'GeometryCollection', geometries: [] };
  let root = child;
  for (let depth = 1; depth < 64; depth++) {
    root = { type: 'GeometryCollection', geometries: [root] };
  }
  const bytes = encodeWKB(root);
  assert.deepEqual(decodeWKB(bytes), root);
  const deep = Buffer.concat([bytes.subarray(0, 9), bytes]);
  assert.throws(() => decodeWKB(deep), /nesting/);
  child.geometries.push(child);
  assert.throws(() => encodeWKB(child), /nesting/);
});

test('invalid coordinates, array holes and shapes fail before writing', () => {
  for (const bad of [
    null,
    {},
    { type: 'Triangle', coordinates: [] },
    { type: 'Point', coordinates: [1] },
    { type: 'Point', coordinates: [null, 2] },
    { type: 'Point', coordinates: [NaN, 2] },
    { type: 'Point', coordinates: [2, 3, 4, 5, 6] },
    { type: 'Point', coordinates: [1, 2], dimensions: 'XYM' },
    { type: 'Point', coordinates: [], dimensions: 'XYZT' },
    { type: 'LineString', coordinates: [[1, 2]] },
    {
      type: 'MultiPoint',
      coordinates: [
        [1, 2],
        [1, 2, 3],
      ],
    },
    { type: 'MultiLineString', coordinates: [[[], []]] },
    {
      type: 'Polygon',
      coordinates: [
        [
          [0, 0],
          [1, 1],
          [0, 0],
        ],
      ],
    },
    {
      type: 'Polygon',
      coordinates: [
        [
          [0, 0],
          [1, 1],
          [1, 0],
          [2, 0],
        ],
      ],
    },
    { type: 'MultiPolygon', coordinates: [null] },
    { type: 'GeometryCollection', geometries: new Array(1) },
    {
      type: 'GeometryCollection',
      geometries: [empty('LineString', 'XYM'), empty('Polygon', 'XYZ')],
    },
  ]) {
    assert.throws(() => encodeWKB(bad), { icebergCode: 'INVALID_ARGUMENT' });
  }
});

for (const axes of ['XY', 'XYZ']) {
  test(`native ${axes} layouts, including empty points and lists`, () => {
    const depths = [0, 1, 2, 1, 2, 3];
    for (const [index, geometry] of samples(axes).slice(0, 6).entries()) {
      const encoding = geometry.type.toLowerCase();
      let type = nativeType(encoding, axes);
      for (let i = 0; i < depths[index]; i++) {
        assert.equal(type.type, 'list');
        assert.equal(type.elementRequired, true);
        type = type.element;
      }
      assert.equal(type.type, 'struct');
      assert.deepEqual(
        type.fields,
        [...axes.toLowerCase()].map((name) => ({
          name,
          type: 'double',
          required: true,
        })),
      );
      const native = encodeNative(geometry, encoding, axes);
      assert.deepEqual(decodeNative(native, encoding), geometry);
      const blank = empty(geometry.type, axes);
      const encoded = encodeNative(blank, encoding, axes);
      if (encoding === 'point') {
        assert.ok(Object.values(encoded).every(Number.isNaN));
      } else {
        assert.deepEqual(encoded, []);
      }
      assert.deepEqual(decodeNative(encoded, encoding, axes), blank);
    }
  });
}

test('native child lists and coordinates enforce the declared layout', () => {
  const point = { x: 1, y: 2 };
  assert.deepEqual(decodeNative([point], 'multipoint'), {
    type: 'MultiPoint', coordinates: [[1, 2]],
  });
  for (const [encoding, value] of [
    ['point', null],
    ['point', { x: NaN, y: 3 }],
    ['point', { x: null, y: null }],
    ['point', { x: 1, y: 2, m: 3 }],
    ['point', { x: '1', y: 2 }],
    ['point', { x: 1, y: undefined }],
    ['point', { x: 1, y: 2, z: null }],
    ['linestring', [point]],
    ['linestring', [point, null]],
    ['linestring', [point, { ...point, z: 3 }]],
    ['multipoint', [point, {}]],
    ['multilinestring', [null]],
    ['multilinestring', [[point]]],
    ['polygon', [[]]],
    ['polygon', [[point, point, point, { x: 1, y: 3 }]]],
    ['polygon', [[point, point]]],
    ['multipolygon', [[null]]],
  ]) {
    assert.throws(() => decodeNative(value, encoding), {
      icebergCode: 'CORRUPT_DATA',
    });
  }
  assert.throws(() => decodeNative(point, 'point', 'XYZ'), /Expected XYZ/);
  assert.throws(
    () => encodeNative(samples('XY')[2], 'point', 'XY'),
    /requires a Point/,
  );
  assert.throws(() => nativeType('__proto__', 'XY'), /Unknown native/);
  assert.throws(() => nativeType('polygon', 'XYM'), /XY or XYZ/);
});

test('bounds distinguish Z and M, skip empties and include all members', () => {
  assert.deepEqual(geometryBounds(samples('XYZ')[6]), [-1, -2, 3, 4, 8, 3]);
  assert.deepEqual(geometryBounds(samples('XYM')[6], true), [-1, -2, 4, 8]);
  assert.deepEqual(geometryBounds(samples('XYZM')[6]), [-1, -2, 3, 4, 8, 3]);
  assert.deepEqual(
    geometryBounds(samples('XYZM')[6], true),
    [-1, -2, 3, -7, 4, 8, 3, -7],
  );
  const geometry = { type: 'MultiPoint', coordinates: [[], [2, 3], []] };
  assert.deepEqual(geometryBounds(geometry), [2, 3, 2, 3]);
  assert.deepEqual(decodeWKB(encodeWKB(geometry)), geometry);
  assert.deepEqual(
    decodeNative(encodeNative(geometry, 'multipoint', 'XY'), 'multipoint'),
    geometry,
  );
});

test('ring orientation checks include every shell, hole and child', () => {
  const outer = [
    [0, 0],
    [4, 0],
    [4, 4],
    [0, 4],
    [0, 0],
  ];
  const hole = [
    [1, 1],
    [1, 2],
    [2, 2],
    [2, 1],
    [1, 1],
  ];
  const polygon = { type: 'MultiPolygon', coordinates: [[outer, hole]] };
  const g = { type: 'GeometryCollection', geometries: [polygon] };
  assert.equal(checkOrientation(g), true);
  hole.reverse();
  assert.equal(checkOrientation(g), false);
  hole.reverse();
  outer.reverse();
  assert.equal(checkOrientation(g), false);
});
