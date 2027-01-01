import test from "node:test";
import assert from "node:assert/strict";
import {
  unjudgedAlerts, telemetry, strategyLists, strategyAlerts, worstSeverity, netMarkouts, countsAsError, AlertClock, drawdownLevel,
  walletState, gasBalance, gasRunwayMs, emaStep, ackId, modeChangeOf, BALANCE_STALE_MS, GAS_WARN_MS, GAS_CRITICAL_MS,
  RESTART_ALERT_MS,
} from "../src/lib/health.ts";
import type { Alert } from "../src/lib/types.ts";

const NOW = 1_800_000_000_000;

function strategy(overrides = {}) {
  return {
    strategy_id: "Strategy:a",
    received_unix_ms: NOW - 500,
    mode: "Normal",
    drawdown: 0,
    drawdown_reduce: 100,
    drawdown_shutdown: 400,
    pnl_mark_valid: true,
    feeds_valid: true,
    feeds: [{ instrument: "X.Y", valid: true, stale: false, crossed: false, gapped: false }],
    ...overrides,
  };
}

test("telemetry ages through online, stale and offline", () => {
  assert.equal(telemetry(strategy(), NOW).state, "online");
  assert.equal(telemetry(strategy({ received_unix_ms: NOW - 5000 }), NOW).state, "stale");
  assert.equal(telemetry(strategy({ received_unix_ms: NOW - 20000 }), NOW).state, "offline");
  assert.equal(telemetry(strategy({ received_unix_ms: 0 }), NOW).state, "unknown");
});

test("open alerts do not add an offline strategy to Online or Running", () => {
  const stopped = strategy({ mode: "Stopped", received_unix_ms: NOW - 20000 });
  const alerts = strategyAlerts(stopped, NOW);
  assert.equal(worstSeverity(alerts), "critical");
  const active = ["Normal", "ReducePosition", "Normal"].map((mode, i) => strategy({ strategy_id: String(i), mode }));
  const fleet = [stopped, ...active];
  assert.deepEqual(strategyLists(fleet, NOW), { all: fleet, online: active, running: active });
  assert.deepEqual(strategyLists(fleet, null), { all: fleet, online: [], running: [] });
});

test("only current telemetry is online and only active modes are running", () => {
  const inactive = ["Stopped", "NormalPaused", "ReducePositionOutsideTradingHours", undefined]
    .map(mode => strategy({ mode }));
  const fleet = [...inactive, strategy({ received_unix_ms: NOW - 3001 }), strategy({ received_unix_ms: 0 })];
  assert.deepEqual(strategyLists(fleet, NOW), { all: fleet, online: inactive, running: [] });
});

test("a healthy strategy raises nothing", () => {
  const alerts = strategyAlerts(strategy(), NOW);
  assert.deepEqual(alerts, []);
  assert.equal(worstSeverity(alerts), "ok");
});

test("a crossed feed is critical and names the instrument", () => {
  const alerts = strategyAlerts(strategy({
    feeds_valid: false,
    feeds: [{ instrument: "X.Y", valid: false, crossed: true, stale: false, gapped: false }],
  }), NOW);
  assert.equal(alerts.length, 1);
  assert.equal(alerts[0].severity, "critical");
  assert.match(alerts[0].title, /crossed/);
  assert.match(alerts[0].detail, /X\.Y/);
});

test("drawdown warns near reduce and is critical near shutdown", () => {
  const nearReduce = strategyAlerts(strategy({ drawdown: 80 }), NOW);
  assert.equal(nearReduce[0].severity, "warning");
  const nearShutdown = strategyAlerts(strategy({ drawdown: 320 }), NOW);
  assert.equal(nearShutdown[0].severity, "critical");
  assert.equal(strategyAlerts(strategy({ drawdown: 50 }), NOW).length, 0);
});

test("reduce and stopped modes warn, worst alerts sort first", () => {
  const alerts = strategyAlerts(strategy({ mode: "ReducePositionPaused", received_unix_ms: NOW - 60000 }), NOW);
  assert.deepEqual(alerts.map(a => a.severity), ["critical", "warning"]);
  assert.equal(strategyAlerts(strategy({ mode: "Stopped" }), NOW)[0].title, "Stopped");
});

test("only a burst of errors raises an alert", () => {
  assert.equal(strategyAlerts(strategy(), NOW, { recentErrors: 4 }).length, 0);
  const alerts = strategyAlerts(strategy(), NOW, { recentErrors: 5 });
  assert.equal(alerts[0].title, "Error burst");
  assert.match(alerts[0].detail, /5 errors in the last minute/);
});

test("markouts are net of fees", () => {
  const mo = netMarkouts({ strategy_id: "s", markouts: [{ horizon_seconds: 16, markout_quote: 10, fee_quote: 2.5 }] });
  assert.equal(mo.get(16), 7.5);
});

test("no markouts before the first fill", () => {
  const zeros = [{ horizon_seconds: 16, markout_quote: 0, fee_quote: 0 }];
  assert.equal(netMarkouts({ strategy_id: "s", fills: 0, markouts: zeros }).size, 0);
  assert.equal(netMarkouts({ strategy_id: "s", fills: 1, markouts: zeros }).get(16), 0);
});

test("a cancel that lost the race with its fill is not an error", () => {
  assert.equal(countsAsError({ level: "error", kind: "cancel_reject", reject_reason: "order_already_filled" }), false);
  assert.equal(countsAsError({ level: "error", kind: "submit_reject", reject_reason: "tick" }), true);
  assert.equal(countsAsError({ level: "info", kind: "submit" }), false);
});

test("alert clock keeps the first time an alert fired until it clears", () => {
  const clock = new AlertClock();
  const alert = (): Alert[] => [{ key: "a|x", strategyId: "a", severity: "warning", title: "t", detail: "d" }];
  const stamp = (alerts: Alert[], at: number) => clock.stamp(alerts, at, ["a"]).map(a => [a.since, a.atLeast ?? false]);
  assert.deepEqual(stamp(alert(), 100), [[100, true]], "there when the console opened: older than that");
  assert.deepEqual(stamp(alert(), 200), [[100, true]]);
  stamp([], 300);
  assert.deepEqual(stamp(alert(), 400), [[400, false]]);
  assert.deepEqual(stamp([{ ...alert()[0], since: 50 }], 500), [[50, false]], "one that knows when it began");
  clock.stamp([], 600, ["a"], ["a|x"]);
  assert.deepEqual(stamp(alert(), 700), [[700, true]], "its rule had nothing to go on just before");
  clock.stamp([], 800, []);
  assert.deepEqual(stamp(alert(), 900), [[900, true]], "nothing was heard just before");
});

test("an alert says since when it holds, where the strategy tells", () => {
  const offline = strategyAlerts(strategy({ received_unix_ms: NOW - 13 * 3_600_000 }), NOW);
  assert.deepEqual([offline[0].title, offline[0].since], ["Telemetry lost", NOW - 13 * 3_600_000]);
  const change = modeChangeOf({ timestamp_ns: (NOW - 60_000) * 1e6, text: "ERROR strategy mode Normal -> Stopped: drawdown" });
  assert.equal(strategyAlerts(strategy({ mode: "Stopped" }), NOW, { modeChange: change })[0].since, NOW - 60_000);
  assert.equal(strategyAlerts(strategy({ mode: "Stopped" }), NOW)[0].since, undefined);
});

test("drawdown level warns near reduce and is critical near shutdown", () => {
  const at = (drawdown: number) => drawdownLevel({ strategy_id: "s", drawdown, drawdown_reduce: 40, drawdown_shutdown: 100 });
  assert.equal(at(0), "ok");
  assert.equal(at(29), "ok");
  assert.equal(at(30), "warning");
  assert.equal(at(74), "warning");
  assert.equal(at(75), "critical");
});

test("balances are unavailable when failed, stale or never read", () => {
  const wallet = { address: "0x1", updated_unix_ms: NOW - 1000 };
  assert.deepEqual(walletState(wallet, NOW), { available: true, ageMs: 1000, reason: "ok" });
  assert.equal(walletState({ ...wallet, error: "rpc timeout" }, NOW).reason, "error");
  assert.equal(walletState({ ...wallet, updated_unix_ms: NOW - BALANCE_STALE_MS - 1 }, NOW).reason, "stale");
  assert.equal(walletState({ address: "0x1" }, NOW).reason, "waiting");
});

test("gas adds up across wallets and lasts as long as the rate allows", () => {
  const s = strategy({ wallets: [{ address: "a", native_balance: "3.5" }, { address: "b", native_balance: null }, { address: "c", native_balance: 1.5 }] });
  assert.equal(gasBalance(s), 5);
  assert.equal(gasBalance(strategy()), null);
  assert.equal(gasRunwayMs(10, 0.001), 10_000);
  assert.equal(gasRunwayMs(10, 0), null, "nothing spent: no runway, no alarm");
  assert.equal(gasRunwayMs(0, null), 0, "empty is empty at any rate");
  assert.equal(gasRunwayMs(null, 0.001), null);
});

test("gas alerts step from low to running out to empty", () => {
  const titles = (runway: number | null, balance = 12) =>
    strategyAlerts(strategy(), NOW, { gasBalance: balance, gasRunwayMs: runway }).map(a => `${a.severity}:${a.title}`);
  assert.deepEqual(titles(GAS_WARN_MS + 1), []);
  assert.deepEqual(titles(GAS_WARN_MS), ["warning:Gas low"]);
  assert.deepEqual(titles(GAS_CRITICAL_MS), ["critical:Gas running out"]);
  assert.deepEqual(titles(0, 0), ["critical:Out of gas"]);
  assert.deepEqual(titles(null), []);
});

test("the average moves halfway in one half-life and restarts without a previous value", () => {
  assert.equal(emaStep(null, 4, 1000, 10_000), 4);
  assert.equal(emaStep(0, 10, 10_000, 10_000), 5);
  assert.equal(emaStep(2, 2, 500, 10_000), 2);
});

test("acknowledged alerts stop counting, and an ack is lost when the alert changes", () => {
  const alerts = strategyAlerts(strategy({ mode: "Stopped" }), NOW);
  assert.equal(worstSeverity(alerts), "warning");
  alerts[0].acked = true;
  assert.equal(worstSeverity(alerts), "ok");
  const escalated = { ...alerts[0], severity: "critical" as const };
  assert.notEqual(ackId(alerts[0]), ackId(escalated));
});

test("a late status labels Stale at 3 s but only alerts after 5 s", () => {
  const late = (ms: number) => strategyAlerts(strategy({ received_unix_ms: NOW - ms }), NOW).map(a => a.title);
  assert.equal(telemetry(strategy({ received_unix_ms: NOW - 4000 }), NOW).state, "stale");
  assert.deepEqual(late(4000), []);
  assert.deepEqual(late(6000), ["Telemetry delayed"]);
});

test("mode changes are read from the strategy log, with their cause", () => {
  assert.deepEqual(modeChangeOf({ text: "ERROR strategy mode ReducePosition -> Stopped: drawdown 1600.0000 reached drawdown_shutdown 1500" }), {
    from: "ReducePosition", to: "Stopped", reason: "drawdown 1600.0000 reached drawdown_shutdown 1500", manual: false, atStart: false, at: null,
  });
  assert.equal(modeChangeOf({ text: "INFO strategy mode Stopped -> Normal: set by control command" })?.manual, true);
  assert.equal(modeChangeOf({ text: "ACK SUB Bid 10 MON @ 1 USDC" }), null);
  // Told by its code, whatever the words.
  const sent = (reason: string, message: string) => modeChangeOf({ kind: "mode_change", message, mode_change: { from: "Normal", to: "Stopped", reason } });
  assert.deepEqual(sent("control_command", "stopped by hand"), { from: "Normal", to: "Stopped", reason: "stopped by hand", manual: true, atStart: false, at: null });
  assert.equal(sent("rate_limited", "")?.reason, "rate_limited");
});

test("a strategy that stopped itself is critical and says why; one stopped by a control is not", () => {
  const stopped = strategy({ mode: "Stopped" });
  const auto = strategyAlerts(stopped, NOW, { modeChange: modeChangeOf({ text: "strategy mode Normal -> Stopped: submit reject policy: 5 rejects" }) });
  assert.equal(auto[0].severity, "critical");
  assert.equal(auto[0].title, "Switched to Stopped by itself");
  assert.match(auto[0].detail, /reject policy/);
  assert.equal(auto[0].notify, true);
  const manual = strategyAlerts(stopped, NOW, { modeChange: modeChangeOf({ text: "strategy mode Normal -> Stopped: set by control command" }) });
  assert.equal(manual[0].severity, "warning");
  const atStart = strategyAlerts(stopped, NOW, { modeChange: modeChangeOf({ text: "ERROR strategy mode Normal -> Stopped: initial mode at startup" }) });
  assert.deepEqual([atStart[0].title, atStart[0].severity], ["Started in Stopped", "critical"]);
  // A change that no longer matches the mode is old news.
  const old = strategyAlerts(stopped, NOW, { modeChange: modeChangeOf({ text: "strategy mode Normal -> ReducePosition: drawdown" }) });
  assert.equal(old[0].title, "Stopped");
  const reducing = strategyAlerts(strategy({ mode: "ReducePosition" }), NOW, { modeChange: modeChangeOf({ text: "strategy mode Normal -> ReducePosition: drawdown 600 reached drawdown_reduce 500" }) });
  assert.equal(reducing[0].title, "Reducing position by itself");
});

test("a restart is an alert for a while after it is noticed", () => {
  const titles = (at: number) => strategyAlerts(strategy(), NOW, { restartedAt: at }).map(a => a.title);
  assert.deepEqual(titles(NOW - 60_000), ["Restarted"]);
  assert.deepEqual(titles(NOW - RESTART_ALERT_MS), []);
});

test("gas from balances that are failing or stale does not count", () => {
  const s = strategy({ wallets: [
    { address: "a", native_balance: "3", updated_unix_ms: NOW - 1000 },
    { address: "b", native_balance: "7", updated_unix_ms: NOW - BALANCE_STALE_MS - 1 },
    { address: "c", native_balance: "9", updated_unix_ms: NOW - 1000, error: "rpc" },
  ] });
  assert.equal(gasBalance(s, NOW), 3);
  assert.equal(gasBalance(s), 19, "without a time every reported balance counts");
});

test("a feed waiting for its first snapshot is a warning, not a critical", () => {
  const unseeded = strategy({ feeds: [{ instrument: "X.Y", valid: false, stale: false, crossed: false, gapped: false }] });
  const alerts = strategyAlerts(unseeded, NOW);
  assert.equal(alerts.length, 1);
  assert.equal(alerts[0].severity, "warning");
  assert.equal(alerts[0].title, "Feed not seeded");
  const stale = strategy({ feeds: [{ instrument: "X.Y", valid: false, stale: true, crossed: false, gapped: false }] });
  assert.equal(strategyAlerts(stale, NOW)[0].severity, "critical");
});

test("a limit of 0 is off and never counts as near", () => {
  assert.equal(drawdownLevel(strategy({ drawdown: 1000, drawdown_reduce: 0, drawdown_shutdown: 0 })), "ok");
  assert.equal(drawdownLevel(strategy({ drawdown: 95, drawdown_reduce: 100, drawdown_shutdown: 0 })), "warning");
});

test("a rule without its figures says nothing, not that all is well", () => {
  const unjudged = (overrides = {}, evidence = {}) =>
    unjudgedAlerts(strategy(overrides), { gasBalance: 5, gasRate: 0, errorsHeard: true, ...evidence });
  assert.deepEqual(unjudged(), []);
  assert.deepEqual(unjudged({}, { gasRate: null }), ["Strategy:a|gas"]);
  assert.deepEqual(unjudged({}, { gasBalance: 0, gasRate: null }), [], "out of gas needs no rate");
  assert.deepEqual(unjudged({ drawdown: null }, { gasBalance: null, errorsHeard: false }), ["Strategy:a|gas", "Strategy:a|drawdown", "Strategy:a|errors"]);
});
