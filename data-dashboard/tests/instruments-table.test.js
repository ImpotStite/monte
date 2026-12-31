"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");

const { DAY_NS, buildRows, filterOptions, filterRows, sortRows, duration, esc } = require("../instruments-table");

const now = 10 * DAY_NS;
const data = { generated_at_ns: now, colos: ["fal", "tok"], instruments: [
  { id: "BYBIT.BTCUSDT", colos: { fal: { last_ns: now - DAY_NS / 24 }, tok: { last_ns: now - 5 * DAY_NS } } },
  { id: "KURU1.MONUSDC", colos: { fal: { last_ns: now - 2 * DAY_NS } } },
  { id: "OKX.BTCUSDT", colos: { tok: { last_ns: now - DAY_NS / 24 } } },
] };
const coverage = { "BYBIT.BTCUSDT": { fal: 98, tok: 0 }, "KURU1.MONUSDC": { fal: 0 }, "OKX.BTCUSDT": { tok: 40 } };
const ids = rows => rows.map(row => row.id);

test("answers from the newest data first, and marks short coverage once known", () => {
  assert.deepEqual(buildRows(data).map(row => row.status), ["ok", "none", "ok"]);
  assert.deepEqual(buildRows(data, coverage).map(row => row.status), ["ok", "none", "partial"]);
});

test("filters by words, exchange, and status", () => {
  const rows = buildRows(data, coverage);
  assert.deepEqual(ids(filterRows(rows, { search: "btc okx" })), ["OKX.BTCUSDT"]);
  assert.deepEqual(ids(filterRows(rows, { exchange: new Set(["BYBIT", "KURU1"]) })), ["BYBIT.BTCUSDT", "KURU1.MONUSDC"]);
  assert.deepEqual(ids(filterRows(rows, { status: new Set(["none"]) })), ["KURU1.MONUSDC"]);
  assert.deepEqual(filterRows(rows, { family: new Set() }), []);
});

test("counts each filter's options under the other filters", () => {
  const rows = buildRows(data, coverage);
  const filters = { exchange: new Set(["OKX"]), family: new Set(["BTC"]), status: null };
  assert.deepEqual(filterOptions(rows, filters, "exchange"), [["BYBIT", 1], ["OKX", 1], ["KURU1", 0]]);
  assert.deepEqual(filterOptions(rows, filters, "family"), [["BTC", 1], ["MON", 0]]);
});

test("sorts by status, age, and one colo's coverage", () => {
  const rows = buildRows(data, coverage);
  assert.deepEqual(ids(sortRows(rows, [{ key: "status" }])), ["KURU1.MONUSDC", "OKX.BTCUSDT", "BYBIT.BTCUSDT"]);
  assert.equal(sortRows(rows, [{ key: "last" }])[0].id, "KURU1.MONUSDC");
  assert.deepEqual(ids(sortRows(rows, [{ key: "colo:tok", descending: true }])), ["OKX.BTCUSDT", "BYBIT.BTCUSDT", "KURU1.MONUSDC"]);
  // Rows that tie on the first sort keep the order of the one before it.
  assert.deepEqual(ids(sortRows(buildRows(data), [{ key: "status" }, { key: "exchange", descending: true }])),
    ["KURU1.MONUSDC", "OKX.BTCUSDT", "BYBIT.BTCUSDT"]);
});

test("formats durations and escapes text", () => {
  assert.deepEqual([5, 90, 3000].map(minutes => duration(minutes * 60e9)), ["5m", "1h 30m", "2d"]);
  assert.equal(esc(`<a b="c">`), "&lt;a b=&quot;c&quot;&gt;");
});
