import assert from 'node:assert/strict';
import { test } from 'node:test';
import * as node from 'parquet-typescript/variant';
import * as browser from '../dist/variant.browser.js';

test('independent Variant bundles recognize each other’s scalars', () => {
  for (const [source, target] of [[node, browser], [browser, node]]) {
    const scalar = source.variantScalar({ type: 'date', value: 17 });
    assert.ok(target.isVariantScalar(scalar));
    assert.equal(target.isVariantScalar({ ...scalar }), false);
    assert.ok(Object.isFrozen(scalar));
  }
});
