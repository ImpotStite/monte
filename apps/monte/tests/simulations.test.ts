import { test } from "node:test";
import assert from "node:assert/strict";
import { caseAlerts, casePauses,
  COMPARE_LIMIT, caseFigures, compareColor, dailyPnl, pnlParts, positionPath, reasonLabel, setCompare, simView, tabsFor, toggleCompare, windowAround, quoted, sinceStart,
} from "../src/lib/simulations.ts";
import type { SimulationCase, SimulationFill } from "../src/lib/types.ts";

const sim = (over: Partial<SimulationCase> = {}): SimulationCase => ({
  id: "run--a",
  run_id: "run",
  name: "a",
  instruments: ["HYPERLIQUID.MONUSDCP"],
  start_ns: 0,
  end_ns: 1e12,
  summary: {
    pnl: 120,
    instr_stats: {
      "HYPERLIQUID.MONUSDCP": { num_fills: 10, volume: 1000, pass_volume: 900, num_submit_attempts: 200, num_submit_rejects: 4, min_position: -30, max_position: 20 },
    },
  },
  max_drawdown: 40,
  ...over,
});

test("caseFigures adds up a case's summary", () => {
  const fig = caseFigures(sim());
  assert.equal(fig.pnl, 120);
  assert.equal(fig.net, 120);
  assert.equal(fig.gas, null);
  assert.equal(fig.fills, 10);
  assert.equal(fig.passiveShare, 0.9);
  assert.equal(fig.rejectRate, 0.02);
  assert.equal(fig.maxExposure, 30);
  assert.equal(fig.quote, "USDC");
});

test("caseFigures takes the PnL after gas as the net when the spec counted gas", () => {
  const fig = caseFigures(sim({ summary: { pnl: 10, gas_quote: 2, pnl_after_gas: 8 } }));
  assert.equal(fig.net, 8);
  assert.equal(fig.gas, 2);
  assert.equal(fig.passiveShare, null);
  assert.equal(fig.rejectRate, null);
});

test("caseFigures gives no position for several instruments: they do not add up", () => {
  const stats = { num_fills: 1, min_position: -1, max_position: 1 };
  const fig = caseFigures(sim({ instruments: ["A.XUSDC", "B.YUSDC"], summary: { pnl: 0, instr_stats: { "A.XUSDC": stats, "B.YUSDC": stats } } }));
  assert.equal(fig.maxExposure, null);
  assert.equal(fig.fills, 2);
});

test("positionPath follows the fills of one instrument from flat", () => {
  const fill = (t: number, side: "buy" | "sell", size: number, instrument = "X"): SimulationFill => ({ timestamp_ns: t * 1e6, instrument, side, price: 1, size, passive: true, fee: 0 });
  const path = positionPath([fill(10, "buy", 3), fill(20, "sell", 5), fill(25, "buy", 9, "Y"), fill(30, "buy", 1)], "X", 0);
  assert.deepEqual(path, [{ t: 0, v: 0 }, { t: 10, v: 3 }, { t: 20, v: -2 }, { t: 30, v: -1 }]);
});

test("windowAround keeps the window inside the run", () => {
  assert.deepEqual(windowAround(50, 20, 0, 100), { from: 40, to: 60 });
  assert.deepEqual(windowAround(5, 20, 0, 100), { from: 0, to: 20 });
  assert.deepEqual(windowAround(99, 20, 0, 100), { from: 80, to: 100 });
  assert.deepEqual(windowAround(50, 0, 0, 100), { from: 0, to: 100 });
  assert.deepEqual(windowAround(50, 500, 0, 100), { from: 0, to: 100 });
});

test("reasonLabel puts a venue code in words", () => {
  assert.equal(reasonLabel("post_only_would_cross"), "Post only would cross");
  assert.equal(reasonLabel(""), "Unknown");
});

test("tabsFor offers the live comparison only when a live run covers the case", () => {
  assert.deepEqual(tabsFor({}), ["performance", "fills", "activity"]);
  assert.deepEqual(tabsFor({ has_live: true }), ["performance", "fills", "activity", "live"]);
});

test("compared cases keep their colour when another is unticked, and a fifth is refused", () => {
  setCompare([]);
  for (const id of ["a", "b", "c", "d"]) assert.equal(toggleCompare(id), true);
  assert.equal(simView().compare.length, COMPARE_LIMIT);
  assert.equal(toggleCompare("e"), false);
  const c = compareColor("c");
  toggleCompare("a");
  assert.equal(compareColor("c"), c);
  // The colour freed by "a" goes to the next one ticked.
  toggleCompare("e");
  assert.equal(compareColor("e"), "var(--compare-1)");
  setCompare([]);
});

test("the PnL's parts add up to the PnL, less gas when there is any", () => {
  const summary = { pnl: 50, closed_usd: 0, gas_quote: 4, instr_stats: {} };
  const parts = pnlParts({ summary, breakdown: { spread: 120, adverse: 30, fees: 15, inventory: -25 } })!;
  assert.deepEqual(parts.map(p => p.key), ["spread", "adverse", "fees", "inventory", "gas"]);
  assert.equal(parts.reduce((sum, p) => sum + p.value, 0), 46);
  assert.equal(pnlParts({ summary }), null);
});

test("PnL by day counts each UTC day from the close of the one before", () => {
  const DAY = 86_400_000;
  const at = (ms: number, pnl: number) => ({ timestamp_ns: ms * 1e6, pnl });
  const days = dailyPnl([at(0, 0), at(DAY / 2, 10), at(DAY + 1, 12), at(2 * DAY - 1, 4), at(2 * DAY + 5, 9)]);
  assert.deepEqual(days.map(d => [d.day / DAY, d.pnl]), [[0, 10], [1, -6], [2, 5]]);
  assert.deepEqual(days.map(d => d.partial), [false, false, true]);
  assert.deepEqual(dailyPnl([]), []);
});

test("sinceStart reads a duration from a case's own start, in the largest two units", () => {
  assert.equal(sinceStart(0), "+0m");
  assert.equal(sinceStart(12 * 60_000 + 59_000), "+12m");
  assert.equal(sinceStart((6 * 60 + 30) * 60_000), "+6h 30m");
  assert.equal(sinceStart((28 * 60 + 5) * 60_000), "+1d 04h");
  assert.equal(sinceStart(-5_000), "+0m");
});

test("quoted carries the currency, and never on a missing amount", () => {
  assert.equal(quoted(12.4, "USDC"), "+12.40 USDC");
  assert.equal(quoted(-0.85, "ETH"), "\u22120.85 ETH");
  assert.equal(quoted(12.4, ""), "+12.40");
  assert.equal(quoted(null, "USDC"), "—");
});

test("caseAlerts says why a case stopped trading, and nothing for one that ran throughout", () => {
  assert.deepEqual(caseAlerts({ summary: { pnl: 1, instr_stats: {} } }), []);
  const alerts = caseAlerts({ summary: {
    reduce_position_mode: { at_ns: 1e18, cause: "drawdown_reduce", reason: "drawdown 5.1000 reached drawdown_reduce 5" },
    stopped_mode: { at_ns: 1.00000006e18, cause: "flat", reason: "flat" },
    missing_books: { "X.AUSDC": { open_since_ns: 1e18 } },
    silent_feeds: { "Y.AUSDC": { holds: 1, held_seconds: 200 } },
    ignore_drawdown_limits: true,
  } });
  assert.deepEqual(alerts.map(alert => [alert.key, Boolean(alert.early)]), [
    ["reduced", false], ["stopped", true], ["book-X.AUSDC", true], ["silent-Y.AUSDC", false], ["limits", false],
  ]);
  assert.match(alerts[0].text, /2001-09-09 01:46:40 UTC: drawdown 5\.1000 reached/);
  assert.match(alerts[1].text, /Stopped mode at 2001-09-09 01:47:40 UTC/);
  assert.match(alerts[3].text, /1 time, which paused trading for 3m 20s/);
});

test("casePauses adds up the causes, as a share of the run", () => {
  const sim = { start_ns: 0, end_ns: 100e9, summary: {} };
  assert.equal(casePauses(sim), null);
  const pauses = casePauses({ ...sim, summary: { paused: {
    feeds_invalid: { count: 2, seconds: 15 }, pnl_marks_invalid: { count: 1, seconds: 10.0691 },
  } } })!;
  assert.equal(pauses.time, "25.1s");
  assert.ok(Math.abs(pauses.share! - 0.250691) < 1e-9);
  assert.match(pauses.causes[0], /^15s in 2 pauses: a feed was missing/);
});
