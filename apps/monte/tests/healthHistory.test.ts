import { test } from "node:test";
import assert from "node:assert/strict";
import { healthyShare, mark, prune, strip, type Minutes } from "../src/lib/healthHistory.ts";

test("a minute keeps its worst moment", () => {
  const minutes: Minutes = {};
  mark(minutes, 10, "ok");
  mark(minutes, 10, "critical");
  mark(minutes, 10, "warning");
  assert.equal(minutes[10], "critical");
});

test("the strip is oldest first, ends now, and unknown minutes stay unknown", () => {
  const minutes: Minutes = { 8: "warning", 10: "ok" };
  assert.deepEqual(strip(minutes, 10, 4), ["none", "warning", "none", "ok"]);
  assert.deepEqual(strip(undefined, 10, 2), ["none", "none"]);
});

test("healthy share counts only known minutes", () => {
  assert.equal(healthyShare(["none", "ok", "ok", "warning", "ok"]), 0.75);
  assert.equal(healthyShare(["none", "none"]), null);
});

test("prune drops minutes older than the strip", () => {
  const minutes: Minutes = { 1: "ok", 5: "ok", 10: "critical" };
  prune(minutes, 10, 6);
  assert.deepEqual(Object.keys(minutes).map(Number), [5, 10]);
});
