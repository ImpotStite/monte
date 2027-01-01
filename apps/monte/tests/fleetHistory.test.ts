import { test } from "node:test";
import assert from "node:assert/strict";
import { pnlPoints, rangeStart, recentRun, sumRuns } from "../src/lib/fleetHistory.ts";

const run = (...points: [number, number][]) => points.map(([t, v]) => ({ t, v }));

test("an invalid mark is a missing point, not a PnL of zero", () => {
  const points = pnlPoints([
    { timestamp_ns: 1e6, pnl: null }, { timestamp_ns: 2e6, pnl: 0 }, { timestamp_ns: 3e6, pnl: "1.5" }, { timestamp_ns: 4e6, pnl: "x" },
  ]);
  assert.deepEqual(points, run([2, 0], [3, 1.5]));
});

test("runs add up at the same moments, each holding its last value", () => {
  const sum = sumRuns([run([0, 0], [10, 4]), run([0, 1], [5, 2])], 0, 10, 2);
  assert.deepEqual(sum, run([0, 1], [5, 2], [10, 6]));
});

test("a run met midway does not appear as a jump", () => {
  const sum = sumRuns([run([0, 10], [10, 10]), run([6, 50], [10, 51])], 0, 10, 2);
  assert.deepEqual(sum.map(p => p.v), [60, 60, 61]);
});

test("a range reaches back only as far as the oldest run", () => {
  const runs = [run([400, 0], [900, 1]), run([700, 0], [900, 1])];
  assert.equal(rangeStart(runs, 1000, 100), 900);
  assert.equal(rangeStart(runs, 1000, 5000), 400);
  assert.equal(rangeStart(runs, 1000, 0), 400);
  assert.equal(rangeStart([[]], 1000, 0), null);
  assert.deepEqual(sumRuns([[]], 0, 10), []);
});

test("a trend keeps its ends when it is thinned", () => {
  const long = Array.from({ length: 1000 }, (_, i) => ({ t: i, v: i }));
  const recent = recentRun(long, 999, 500, 50);
  assert.equal(recent.length, 50);
  assert.deepEqual([recent[0].t, recent[49].t], [499, 999]);
  assert.deepEqual(recentRun(run([0, 1], [990, 2]), 1000, 500), run([990, 2]));
});
