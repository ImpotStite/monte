import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const chartSource = readFileSync(new URL("../src/ui/strategy_chart.js", import.meta.url), "utf8");
const viewerSource = readFileSync(new URL("../src/ui/viewer.js", import.meta.url), "utf8");

function charts() {
  const context = vm.createContext({ window: {} });
  vm.runInContext(chartSource, context);
  return context;
}

/// The page's chart sampling, with the history already loaded.
function page(history) {
  const context = vm.createContext({
    window: {},
    chartHistory: history, chartLatest: null, scheduled: 0, loads: 0,
    scheduleChartRender() { this.scheduled += 1; },
    finiteOrNull: value => (value == null || !Number.isFinite(Number(value)) ? null : Number(value)),
  });
  vm.runInContext(chartSource, context);
  for (const [start, end] of [
    ["function markoutNetOfFees(", "function renderMarkoutCell("],
    ["function markoutMarkLabel(", "/// Statuses arrive several times a second"],
  ]) {
    vm.runInContext(viewerSource.slice(viewerSource.indexOf(start), viewerSource.indexOf(end)), context);
  }
  vm.runInContext("scheduleChartRender = function () { scheduled += 1; };", context);
  vm.runInContext("loadChartHistory = function () { loads += 1; };", context);
  return context;
}

const SECOND_NS = 1_000_000_000;
const status = (session_id, seconds, pnl, markouts = [[0, -0.5], [1, -0.25]]) => ({
  session_id,
  timestamp_ns: seconds * SECOND_NS,
  pnl,
  markouts: markouts.map(([horizon_seconds, markout_quote]) => ({ horizon_seconds, markout_quote })),
});

test("live statuses sample one point per interval and keep the newest as latest", () => {
  const context = page({ session_id: "run-1", sample_interval_ms: 5000, horizons_seconds: [0, 1], points: [] });
  context.appendChartStatus(status("run-1", 100, 1));
  context.appendChartStatus(status("run-1", 102, 2));
  context.appendChartStatus(status("run-1", 105, 3, [[1, -0.75], [0, -1]]));
  context.appendChartStatus(status("run-1", 106, 4));
  const points = context.chartPoints();
  assert.deepEqual(Array.from(points, point => point.pnl), [1, 3, 4]);
  assert.deepEqual(Array.from(points[1].markouts), [-1, -0.75], "markouts follow the horizons' order");
  assert.equal(context.chartHistory.points.length, 2, "the newest status is not a sampled point");
});

test("the markout heading names what fills are marked to", () => {
  const { markoutMarkLabel } = page(null);
  assert.equal(markoutMarkLabel({}), "", "an older bot reports no marks");
  assert.equal(markoutMarkLabel(undefined), "");
  assert.equal(
    markoutMarkLabel({ pnl_mark_signals: { "KURU1.MONUSDC": "Midpoint:ref", "KURU2.MONUSDC": "Midpoint:ref" } }),
    "marked to Midpoint:ref",
  );
  assert.equal(
    markoutMarkLabel({ pnl_mark_signals: { "KURU1.MONUSDC": "Midpoint:a", "KURU2.MONUSDC": "Midpoint:b" } }),
    "marked to Midpoint:a (KURU1.MONUSDC); Midpoint:b (KURU2.MONUSDC)",
  );
});

test("every markout horizon has its own column and line style", () => {
  const ui = name => readFileSync(new URL(`../src/ui/${name}`, import.meta.url), "utf8");
  const context = vm.createContext({});
  for (const [start, end] of [
    ["const MARKOUT_HORIZONS_SECONDS", "const STRATEGY_GRID_COLUMNS"],
    ["function markoutSeriesClass(", "function chartPoints("],
  ]) {
    vm.runInContext(viewerSource.slice(viewerSource.indexOf(start), viewerSource.indexOf(end)), context);
  }
  // The bot's list, so a horizon added there cannot go missing here.
  const runtime = readFileSync(new URL("../../runtime/src/markouts.rs", import.meta.url), "utf8");
  const horizons = JSON.parse(runtime.match(/MARKOUT_HORIZONS_SECONDS: \[u64; \d+\] = (\[[^\]]+\])/)[1]);
  assert.deepEqual(Array.from(vm.runInContext("MARKOUT_HORIZONS_SECONDS", context)), horizons);
  const columns = Array.from(ui("body.html").matchAll(/data-strategy-sort="markout_(\d+)s"/g), match => Number(match[1]));
  assert.deepEqual(columns, horizons, "headers line up with the cells");
  const classes = horizons.map(seconds => context.markoutSeriesClass(seconds));
  assert.equal(new Set(classes).size, horizons.length);
  for (const name of classes) assert.ok(ui("viewer.css").includes(`.${name} { stroke:`), `${name} is styled`);
});

test("a new session reloads the chart from the server", () => {
  const context = page({ session_id: "run-1", sample_interval_ms: 20000, horizons_seconds: [1], points: [
    { timestamp_ns: 1, pnl: 5, markouts: [1] },
  ] });
  context.appendChartStatus(status("run-2", 200, -1, [[0, 0.1], [1, 0.2], [2, 0.3]]));
  assert.equal(context.chartHistory, null, "the old run is not charted under the new one");
  assert.equal(context.loads, 1, "the server's history, at its finest interval, replaces it");
});

test("nearest point picks the closer neighbour", () => {
  const { nearestPointIndex } = charts();
  const points = [10, 20, 40].map(ms => ({ timestamp_ns: ms * 1e6 }));
  assert.equal(nearestPointIndex(points, 0), 0);
  assert.equal(nearestPointIndex(points, 14), 0);
  assert.equal(nearestPointIndex(points, 16), 1);
  assert.equal(nearestPointIndex(points, 31), 2);
  assert.equal(nearestPointIndex(points, 99), 2);
  assert.equal(nearestPointIndex([], 5), -1);
});

test("downsampling keeps each bucket's extremes and the newest value", () => {
  const { downsampleMinMax } = charts();
  const values = Array.from({ length: 1000 }, (_, t) => ({ t, v: t === 500 ? 99 : t % 7 }));
  const out = downsampleMinMax(values, 50);
  assert.ok(out.length <= 101);
  assert.ok(out.some(value => value.v === 99), "a one-point spike survives");
  assert.equal(out[out.length - 1], values[values.length - 1]);
  for (let i = 1; i < out.length; i += 1) assert.ok(out[i].t > out[i - 1].t, "stays in time order");
  assert.equal(downsampleMinMax(values.slice(0, 10), 50).length, 10, "short series are drawn as is");
});

test("ticks are round and cover the range", () => {
  const { niceTicks } = charts();
  const ticks = Array.from(niceTicks(-1.99, 0.07));
  assert.ok(ticks[0] <= -1.99 && ticks[ticks.length - 1] >= 0.07);
  assert.ok(ticks.includes(0));
  assert.ok(ticks.every(tick => Math.abs(tick * 2 - Math.round(tick * 2)) < 1e-9), `${ticks}`);
  assert.ok(niceTicks(3, 3).length >= 2, "a flat line still gets an axis");
});

test("tick labels show the value of their gridline", () => {
  const { niceTicks, formatChartTick } = charts();
  for (const [min, max] of [[0, 12], [-0.02, 0], [-0.6, 0.5], [-0.011, 0], [0, 0.0000049]]) {
    const ticks = Array.from(niceTicks(min, max));
    const labels = ticks.map(tick => formatChartTick(tick, ticks[1] - ticks[0]));
    assert.equal(new Set(labels).size, labels.length, `${labels}`);
    ticks.forEach((tick, i) => assert.ok(Math.abs(Number(labels[i]) - tick) < 1e-9, `${labels} for ${ticks}`));
  }
  assert.equal(formatChartTick(-1e-12, 0.005), "0.000");
});

test("past the capacity, live points coarsen the way the server does", () => {
  const context = page({ session_id: "run-1", sample_interval_ms: 5000, capacity: 4, horizons_seconds: [0, 1], points: [] });
  for (const [index, seconds] of [100, 105, 110, 115, 120].entries()) {
    context.appendChartStatus(status("run-1", seconds, index));
  }
  assert.deepEqual(Array.from(context.chartHistory.points, point => point.pnl), [0, 2, 4], "every other, from the first");
  assert.equal(context.chartHistory.sample_interval_ms, 10000);
  context.appendChartStatus(status("run-1", 125, 5));
  assert.equal(context.chartHistory.points.length, 3, "too soon at the doubled interval");
  context.appendChartStatus(status("run-1", 130, 6));
  assert.deepEqual(Array.from(context.chartHistory.points, point => point.pnl), [0, 2, 4, 6]);
});

test("a chart with more values than a call takes as arguments renders", () => {
  const { renderLineChartSvg, chartValues } = charts();
  // Past the ~125k arguments V8 takes in a call, so a `Math.min(...values)`
  // would throw here.
  const points = Array.from({ length: 25_000 }, (_, index) => ({
    timestamp_ns: (index + 1) * 5 * SECOND_NS,
    markouts: Array.from({ length: 10 }, (_, horizon) => (index % 100) - 50 + horizon),
  }));
  const svg = renderLineChartSvg({
    width: 800,
    xDomain: [5000, points.length * 5000],
    chart: "markout",
    series: Array.from({ length: 10 }, (_, horizon) => ({
      className: `chart-series-${horizon + 1}`,
      values: chartValues(points, point => point.markouts[horizon]),
    })),
    ariaLabel: "markouts",
  });
  // The lines run from -50 (horizon 0) to 58 (horizon 9).
  const [, y0, y1] = svg.match(/data-y0="([^"]+)" data-y1="([^"]+)"/).map(Number);
  assert.ok(y0 <= -50 && y1 >= 58, `the axis covers every line: ${y0}..${y1}`);
});

test("a late status leaves the market chart's orders and fills as they are", () => {
  const context = charts();
  const history = vm.runInContext("new MarketChartHistory()", context);
  const start = 1_800_000_000_000;
  const strategy = {
    strategy_id: "one", timestamp_ns: start * 1e6, actors: [], recently_filled_orders: [],
    active_orders: [{
      internal_order_id: "1", instrument: "TEST.USD", side: "buy", price: 9, quantity: 5, remaining_quantity: 3,
      filled_quantity: 2, created_timestamp: start * 1e6, updated_timestamp: start * 1e6,
    }],
  };
  const books = new Map([["TEST.USD", { bids: [{ price: 9 }], asks: [{ price: 11 }] }]]);
  let label;
  const helpers = {
    canonicalInstrument: String, finiteOrNull: Number, strategyTelemetryStatus: () => ({ label }),
  };
  for (const [seconds, status] of [[1, "Online"], [5, "Stale"], [6, "Online"]]) {
    label = status;
    history.recordSnapshot(start + seconds * 1000, books, new Map([["one", strategy]]), helpers);
  }
  const { orders, fills } = history.byInstrument.get("TEST.USD");
  assert.deepEqual(Array.from(orders.get("one").history, order => order.outcome), ["active"]);
  assert.deepEqual(Array.from(fills.get("one").events, fill => fill.qty), [2]);
});

test("a restart during a late status keeps the two sessions' orders and fills apart", () => {
  const context = charts();
  const history = vm.runInContext("new MarketChartHistory()", context);
  const start = 1_800_000_000_000;
  // Both sessions use the same order ID.
  const session = (session_id, startMs, price, filled) => ({
    strategy_id: "one", session_id, timestamp_ns: startMs * 1e6, actors: [], recently_filled_orders: [],
    active_orders: [{
      internal_order_id: "1", instrument: "TEST.USD", side: "buy", price, quantity: 5, remaining_quantity: 5 - filled,
      filled_quantity: filled, created_timestamp: startMs * 1e6, updated_timestamp: startMs * 1e6,
    }],
  });
  const before = session("a", start, 9, 2);
  const after = session("b", start + 6000, 8, 1);
  const books = new Map([["TEST.USD", { bids: [{ price: 9 }], asks: [{ price: 11 }] }]]);
  let label;
  const helpers = {
    canonicalInstrument: String, finiteOrNull: Number, strategyTelemetryStatus: () => ({ label }),
  };
  for (const [seconds, status, strategy] of [[1, "Online", before], [5, "Stale", before], [6, "Online", after]]) {
    label = status;
    history.recordSnapshot(start + seconds * 1000, books, new Map([["one", strategy]]), helpers);
  }
  const { orders, fills } = history.byInstrument.get("TEST.USD");
  assert.deepEqual(Array.from(orders.get("one").history, order => `${order.price} ${order.outcome}`), ["9 filled", "8 active"]);
  assert.deepEqual(Array.from(fills.get("one").events, fill => `${fill.qty} at ${fill.price}`), ["2 at 9", "1 at 8"]);
});
