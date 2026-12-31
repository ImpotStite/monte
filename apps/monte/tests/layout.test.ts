import test from "node:test";
import assert from "node:assert/strict";
import { arrange, moved } from "../src/lib/layout.ts";

test("a saved order wins; cards it does not know keep their place after it", () => {
  assert.deepEqual(arrange(["c", "a"], ["a", "b", "c"]), ["c", "a", "b"]);
  // Cards that are gone, and duplicates, are dropped.
  assert.deepEqual(arrange(["x", "b", "b"], ["a", "b"]), ["b", "a"]);
  assert.deepEqual(arrange(undefined, ["a", "b"]), ["a", "b"]);
});

test("insert closes up the cards in between; swap trades two places only", () => {
  assert.deepEqual(moved(["a", "b", "c"], 2, 0, false), ["c", "a", "b"]);
  assert.deepEqual(moved(["a", "b", "c"], 0, 2, false), ["b", "c", "a"]);
  // Dropping the third card on the first: the first takes the third's place, the second stays.
  assert.deepEqual(moved(["pnl", "markout", "horizon"], 2, 0, true), ["horizon", "markout", "pnl"]);
});
