import assert from 'node:assert/strict';
import { test } from 'node:test';
import { variantObjectMembers } from '../dist/variant/containers.js';

test('reads Variant fields in physical order across offset widths', () => {
  const names = ['a', 'b', 'c'];
  const dict = { names, ids: new Map(names.map((name, i) => [name, i])) };
  for (const width of [1, 2, 3, 4]) {
    for (const offsets of [[0, 1, 2], [2, 0, 1], [0, 2, 1]]) {
      const value = Buffer.alloc(5 + 4 * width + 3);
      value.set([2 | ((width - 1) << 2), 3, 0, 1, 2]);
      [...offsets, 3].forEach((offset, i) =>
        value.writeUIntLE(offset, 5 + i * width, width),
      );
      value.set([0, 4, 8], value.length - 3);
      const members = variantObjectMembers(value, dict);
      assert.deepEqual([...members.values()].map(m => m.bytes[0]), [0, 4, 8]);
      names.forEach((name, i) =>
        assert.equal(members.get(name).bytes[0], offsets[i] * 4),
      );
    }
  }
});
