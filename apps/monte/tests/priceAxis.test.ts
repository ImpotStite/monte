import assert from "node:assert/strict";
import test from "node:test";
import { priceTicks, quoteTags } from "../src/lib/priceAxis.ts";

test("the price axis leaves room for labels and respects fractional ticks", () => {
  for (const [low, high, tick] of [[0.0333, 0.0336, 0.000001], [22, 24, 0.25], [90000, 90100, 0.5]]) {
    const ticks = priceTicks(low, high, tick, 192);
    assert.ok(ticks.length >= 2 && ticks.length <= 9);
    for (const [i, value] of ticks.entries()) {
      assert.ok(value >= low && value <= high);
      assert.ok(Math.abs(value / tick - Math.round(value / tick)) < 1e-8);
      if (i) assert.ok((value - ticks[i - 1]) * 192 / (high - low) >= 24 - 1e-8);
    }
  }
});

test("prices without a known tick use round steps and empty ranges have no labels", () => {
  assert.deepEqual(priceTicks(0, 10, null, 120), [0, 2, 4, 6, 8, 10]);
  assert.deepEqual(priceTicks(1, 1, 0.01, 200), []);
});

test("tight quotes stay separate near either edge and keep the original price", () => {
  const y = (v: number) => 200 - v;
  for (const ask of [10, 100, 190]) {
    const tags = quoteTags(ask, ask - 1, y, 0, 200);
    assert.deepEqual(tags.map(t => t.price), [ask, ask - 1]);
    assert.ok(tags[0].y >= 8 && tags[1].y <= 192);
    assert.ok(tags[1].y - tags[0].y >= 18);
  }
  assert.deepEqual(quoteTags(140, 80, y, 0, 200).map(t => t.y), [60, 120]);
  assert.deepEqual(quoteTags(null, 80, y, 0, 200), [{ side: "bid", price: 80, y: 120 }]);
  assert.deepEqual(quoteTags(NaN, null, y, 0, 200), []);
});
