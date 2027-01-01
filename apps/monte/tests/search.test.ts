import { test } from "node:test";
import assert from "node:assert/strict";
import { lowerBound, nearestByTime } from "../src/lib/search.ts";

const at = (...ts: number[]) => ts.map(t => ({ t }));

test("lowerBound finds the first point at or after a time", () => {
  const items = at(1, 3, 3, 7);
  assert.equal(lowerBound(items, 0), 0);
  assert.equal(lowerBound(items, 3), 1);
  assert.equal(lowerBound(items, 4), 3);
  assert.equal(lowerBound(items, 8), 4);
  assert.equal(lowerBound([], 5), 0);
});

test("nearestByTime picks the closer neighbour, the earlier on a tie", () => {
  const items = at(0, 10, 20);
  assert.equal(nearestByTime(items, -5)?.t, 0);
  assert.equal(nearestByTime(items, 4)?.t, 0);
  assert.equal(nearestByTime(items, 5)?.t, 0);
  assert.equal(nearestByTime(items, 6)?.t, 10);
  assert.equal(nearestByTime(items, 99)?.t, 20);
  assert.equal(nearestByTime([], 1), null);
});
