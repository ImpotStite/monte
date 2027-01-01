import test from "node:test";
import assert from "node:assert/strict";
import { binAfter, countInBins, countInWindow, inWindow, lineMs, logBins, spanOf } from "../src/lib/logActivity.ts";
import type { LogLine } from "../src/lib/types.ts";

const T0 = Date.UTC(2026, 0, 5, 11, 47, 3);
const line = (seconds: number, over: Partial<LogLine> = {}) =>
  ({ timestamp_ns: (T0 + seconds * 1000) * 1e6, text: "x", level: "info", ...over }) as LogLine;

test("bins are equal, start on a round time and cover every line once", () => {
  const log = Array.from({ length: 300 }, (_, i) => line(i));
  const bins = countInBins(logBins(log, 60), log);
  const step = bins[0].to - bins[0].from;
  assert.equal(step, 5000);
  assert.ok(bins.every((bin, i) => bin.from % step === 0 && (!i || bin.from === bins[i - 1].to)));
  assert.equal(bins.reduce((sum, bin) => sum + bin.lines, 0), log.length);
});

test("a new line changes the last bin, never what an earlier one counted", () => {
  const log = Array.from({ length: 300 }, (_, i) => line(i));
  const before = countInBins(logBins(log, 60), log);
  const longer = [...log, line(300)];
  const after = countInBins(logBins(longer, 60), longer);
  assert.deepEqual(after.slice(0, before.length - 1), before.slice(0, -1));
});

test("errors and warnings are counted apart, and a fill race is neither", () => {
  const log = [
    line(0), line(1, { level: "error" }), line(2, { level: "warn" }),
    line(3, { level: "error", kind: "cancel_reject", reject_reason: "order_already_filled" }),
  ];
  const bins = countInBins(logBins(log, 2), log);
  const sum = (key: "lines" | "errors" | "warnings") => bins.reduce((total, bin) => total + bin[key], 0);
  assert.deepEqual([sum("lines"), sum("errors"), sum("warnings")], [4, 1, 1]);
});

test("filtering the lines keeps the bins of the whole log", () => {
  const log = Array.from({ length: 100 }, (_, i) => line(i));
  const bins = countInBins(logBins(log, 20), log.slice(40, 45));
  assert.equal(bins[0].from <= lineMs(log[0]), true);
  assert.equal(bins.reduce((sum, bin) => sum + bin.lines, 0), 5);
});

test("a window holds the lines its bins counted, whichever way it was dragged", () => {
  const log = Array.from({ length: 100 }, (_, i) => line(i / 2));
  const bins = countInBins(logBins(log, 20), log);
  const window = spanOf(bins[6], bins[3]);
  assert.deepEqual(window, spanOf(bins[3], bins[6]));
  const counted = bins.slice(3, 7).reduce((sum, bin) => sum + bin.lines, 0);
  assert.equal(log.filter(item => inWindow(lineMs(item), window)).length, counted);
});

test("a window keeps its own count when the bins become wider", () => {
  const log = Array.from({ length: 101 }, (_, i) => line(i, i % 2 ? { level: "error" } : {}));
  const chosen = spanOf(logBins(log, 120)[42], logBins(log, 120)[42]);
  assert.equal(chosen.to - chosen.from, 1000);
  const longer = [...log, line(150)];
  const wider = logBins(longer, 120);
  assert.ok(wider[0].to - wider[0].from > 1000);
  const { lines, errors } = countInWindow(longer, chosen);
  assert.deepEqual([lines, errors], [1, 0]);
  assert.equal(longer.filter(item => inWindow(lineMs(item), chosen)).length, lines);
  // The arrows go on from the bin that now holds it.
  const at = wider[binAfter(wider, chosen.from)];
  assert.ok(at.from <= chosen.from && at.to > chosen.from);
  assert.equal(binAfter(wider, wider[wider.length - 1].to), -1);
});

test("a few old lines do not press the rest into the last bars", () => {
  const recent = Array.from({ length: 300 }, (_, i) => line(i));
  const bins = countInBins(logBins([line(-3 * 3600), ...recent], 60), recent);
  assert.equal(bins[0].to - bins[0].from, 5000);
  assert.ok(bins[0].from <= T0 + 10_000);
  // Without a stretch of silence before it, an old line keeps its place.
  const steady = Array.from({ length: 300 }, (_, i) => line(i));
  assert.ok(logBins(steady, 60)[0].from <= lineMs(steady[0]));
});

test("a log just begun is drawn at the end of the strip", () => {
  const log = [line(0), line(2)];
  const bins = countInBins(logBins(log, 60), log);
  assert.ok(bins.length >= 40);
  assert.equal(bins[bins.length - 1].lines, 1);
  assert.equal(bins[0].lines, 0);
});

test("a log with no times has no bins", () => {
  assert.deepEqual(logBins([], 60), []);
  assert.deepEqual(logBins([line(0, { timestamp_ns: 0 })], 60), []);
});
