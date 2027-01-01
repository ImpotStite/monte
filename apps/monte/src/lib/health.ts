// What needs an operator's attention. Pure functions of strategy status, so
// the same rules can be tested without a browser.


import { chainOf } from "./chains.ts";
import { duration, finite, gasAmount } from "./format.ts";
import type { StrategyView } from "./prefs.ts";
import type { Alert, Feed, LogLine, Severity, Strategy, Wallet } from "./types.ts";

export const TELEMETRY_STALE_MS = 3000;
export const TELEMETRY_OFFLINE_MS = 10000;
/**
 * A status late by more than this raises an alert. The label says Stale from
 * TELEMETRY_STALE_MS; the alert waits a little longer so a tunnel's jitter
 * does not make it flap.
 */
export const TELEMETRY_DELAYED_MS = 5000;

/** How long a restart stays an alert after it is noticed. */
export const RESTART_ALERT_MS = 15 * 60 * 1000;

/** Drawdown, as a share of the limit that acts on it, from which we warn. */
export const DRAWDOWN_WARN_SHARE = 0.75;

/** Errors within `ERROR_WINDOW_MS` from which the log becomes an alert. */
export const ERROR_BURST = 5;
export const ERROR_WINDOW_MS = 60_000;

// A cancel or modify refused because the order had already filled is an
// error in the log but not a problem: a quoting strategy races its own fills.
const FILL_RACE_KINDS = new Set(["cancel_reject", "modify_reject"]);
const FILL_RACE_REASONS = new Set(["order_already_filled", "replaced_order_gone"]);

/** Balances older than this are shown as unavailable, as in the LiveViewer. */
export const BALANCE_STALE_MS = 90_000;

/** Gas left, at the current rate of spend, from which we warn and then alarm. */
export const GAS_WARN_MS = 2 * 60 * 60 * 1000;
export const GAS_CRITICAL_MS = 30 * 60 * 1000;

/** How worrying a gas runway is, or null when it is unknown. */
export function gasLevel(runwayMs: number | null | undefined): Severity | null {
  if (runwayMs == null) return null;
  return runwayMs <= GAS_CRITICAL_MS ? "critical" : runwayMs <= GAS_WARN_MS ? "warning" : "ok";
}

/** Half-life of the fair value against midpoint average, as in the LiveViewer. */
export const MID_OFFSET_HALF_LIFE_MS = 10_000;

export const SEVERITY_RANK: Record<Severity, number> = { critical: 0, warning: 1, ok: 2 };

export type TelemetryState = "online" | "stale" | "offline" | "unknown";

export interface Telemetry { state: TelemetryState; label: string; ageMs: number | null }

export function telemetry(strategy: Strategy | null | undefined, nowMs: number): Telemetry {
  const received = Number(strategy?.received_unix_ms ?? 0);
  if (!Number.isFinite(received) || received <= 0) {
    return { state: "unknown", label: "Unknown", ageMs: null };
  }
  const ageMs = Math.max(0, nowMs - received);
  if (ageMs <= TELEMETRY_STALE_MS) return { state: "online", label: "Online", ageMs };
  if (ageMs <= TELEMETRY_OFFLINE_MS) return { state: "stale", label: "Stale", ageMs };
  return { state: "offline", label: "Offline", ageMs };
}

/** Table membership depends on live telemetry and mode, never on acknowledgement. */
export function strategyLists(strategies: Iterable<Strategy>, liveNow: number | null): Record<StrategyView, Strategy[]> {
  const lists: Record<StrategyView, Strategy[]> = { all: [], online: [], running: [] };
  for (const strategy of strategies) {
    lists.all.push(strategy);
    if (liveNow == null || telemetry(strategy, liveNow).state !== "online") continue;
    lists.online.push(strategy);
    if (strategy.mode === "Normal" || strategy.mode === "ReducePosition") lists.running.push(strategy);
  }
  return lists;
}

export function countsAsError(line: LogLine | null | undefined): boolean {
  if (line?.level !== "error") return false;
  return !(FILL_RACE_KINDS.has(line.kind ?? "") && FILL_RACE_REASONS.has(line.reject_reason ?? ""));
}

/** Fees paid on fills this run. Read at the fill (horizon 0); older bots send no horizon 0, then the shortest one. */
export function feesPaid(strategy: Strategy): number | null {
  const markouts = (strategy.markouts ?? []).slice().sort((a, b) => a.horizon_seconds - b.horizon_seconds);
  return finite((markouts.find(m => m.horizon_seconds === 0) ?? markouts[0])?.fee_quote);
}

/** Markouts net of fees, keyed by horizon in seconds. */
export function netMarkouts(strategy: Strategy | null | undefined): Map<number, number> {
  const out = new Map<number, number>();
  // Before the first fill the bot still sends every horizon at 0: that is no
  // markout yet, not a markout of zero.
  if (strategy?.fills != null && Number(strategy.fills) === 0) return out;
  for (const entry of strategy?.markouts ?? []) {
    const markout = Number(entry?.markout_quote);
    if (entry?.markout_quote == null || !Number.isFinite(markout)) continue;
    const fee = Number(entry?.fee_quote);
    out.set(Number(entry.horizon_seconds), markout - (Number.isFinite(fee) ? fee : 0));
  }
  return out;
}

export function isReduceMode(mode: unknown): boolean {
  return typeof mode === "string" && mode.startsWith("ReducePosition");
}

/** Not quoting: set to Stopped, by a control or by its shutdown limit. */
export function isStopped(mode: unknown): boolean {
  return typeof mode === "string" && mode.toLowerCase() === "stopped";
}

/** The two modes are the same, including paused and outside-hours variants. */
export function sameMode(a: unknown, b: unknown): boolean {
  const base = (value: unknown) => typeof value === "string"
    ? value.replace(/^(Normal|ReducePosition)(Paused|OutsideTradingHours)$/, "$1") : value;
  return base(a) === base(b);
}

/** How a mode reads: quoting normally, reducing, or stopped. */
export function modeTone(mode: unknown): "ok" | "warning" | "critical" {
  return isStopped(mode) ? "critical" : mode === "Normal" ? "ok" : "warning";
}

export function feedProblems(feed: Feed): string[] {
  const problems: string[] = [];
  if (feed.crossed) problems.push("crossed");
  if (feed.gapped) problems.push("gapped");
  if (feed.stale) problems.push("stale");
  if (problems.length === 0 && feed.valid === false) problems.push("not seeded");
  return problems;
}

/** Invalid only because its first snapshot has not arrived: expected for a while after a start. */
export function feedUnseeded(feed: Feed): boolean {
  return feed.valid === false && !feed.crossed && !feed.gapped && !feed.stale;
}

/** Drawdown level against the limits: "critical" near shutdown, "warning" near reduce. */
export function drawdownLevel(strategy: Strategy): Severity {
  const drawdown = Number(strategy.drawdown);
  const shutdown = Number(strategy.drawdown_shutdown);
  const reduce = Number(strategy.drawdown_reduce);
  if (!Number.isFinite(drawdown) || drawdown <= 0) return "ok";
  if (shutdown > 0 && drawdown >= shutdown * DRAWDOWN_WARN_SHARE) return "critical";
  if (reduce > 0 && drawdown >= reduce * DRAWDOWN_WARN_SHARE) return "warning";
  return "ok";
}

export interface WalletState {
  /** Balances can be trusted: read recently and without error. */
  available: boolean;
  ageMs: number | null;
  reason: "ok" | "error" | "stale" | "waiting";
}

export function walletState(wallet: Wallet, nowMs: number): WalletState {
  const sampled = Number(wallet.updated_unix_ms);
  const ageMs = Number.isFinite(sampled) && sampled > 0 ? Math.max(0, nowMs - sampled) : null;
  if (wallet.error) return { available: false, ageMs, reason: "error" };
  if (ageMs == null) return { available: false, ageMs, reason: "waiting" };
  if (ageMs > BALANCE_STALE_MS) return { available: false, ageMs, reason: "stale" };
  return { available: true, ageMs, reason: "ok" };
}

export function wallets(strategy: Strategy | null | undefined): Wallet[] {
  if (strategy?.wallets?.length) return strategy.wallets;
  return strategy?.wallet ? [strategy.wallet] : [];
}

/**
 * Native MON for gas across the strategy's wallets, or null when none reports
 * it. Given `nowMs`, only balances read recently and without error count: a
 * stale number must not raise or clear an alert.
 */
export function gasBalance(strategy: Strategy, nowMs?: number): number | null {
  let total: number | null = null;
  for (const wallet of wallets(strategy)) {
    if (wallet.native_balance == null || wallet.native_balance === "") continue;
    if (nowMs != null && !walletState(wallet, nowMs).available) continue;
    const amount = Number(wallet.native_balance);
    if (Number.isFinite(amount)) total = (total ?? 0) + amount;
  }
  return total;
}

/**
 * How long the gas lasts at `ratePerMs` MON a millisecond. Null when nothing
 * is being spent, so a strategy at rest never reads as running out.
 */
export function gasRunwayMs(balance: number | null, ratePerMs: number | null): number | null {
  if (balance == null) return null;
  if (balance <= 0) return 0;
  if (ratePerMs == null || !(ratePerMs > 0)) return null;
  return balance / ratePerMs;
}

/**
 * One step of an exponential average with a half-life, for values sampled at
 * uneven intervals. A missing previous value starts the average afresh.
 */
export function emaStep(previous: number | null, value: number, elapsedMs: number, halfLifeMs: number): number {
  if (previous == null || !Number.isFinite(previous) || !(elapsedMs >= 0)) return value;
  const keep = Math.pow(0.5, elapsedMs / halfLifeMs);
  return previous * keep + value * (1 - keep);
}

/** What identifies an alert to the operator: it is acknowledged until any of this changes. */
export function ackId(alert: Pick<Alert, "key" | "severity" | "title">): string {
  return `${alert.key}|${alert.severity}|${alert.title}`;
}

/** A mode change as the strategy logs it. */
export interface ModeChange {
  from: string;
  to: string;
  reason: string;
  /** Set by an operator's control rather than by the strategy's own rules. */
  manual: boolean;
  /** The mode it was started in. */
  atStart: boolean;
  /** When, in Unix ms on the clock of whoever wrote the line; null for a line without its time. */
  at: number | null;
}

const MODE_CHANGE = /strategy mode (\w+) -> (\w+): (.+)$/;

/** From its fields, or from `strategy mode Normal -> Stopped: <reason>` where a strategy only sent that. */
export function modeChangeOf(line: LogLine): ModeChange | null {
  const sent = line.mode_change;
  const at = line.timestamp_ns == null ? null : finite(Number(line.timestamp_ns) / 1e6);
  if (sent) {
    return { from: sent.from, to: sent.to, reason: line.message?.trim() || sent.reason, manual: sent.reason === "control_command", atStart: sent.reason === "startup", at };
  }
  const match = MODE_CHANGE.exec(line.text ?? "");
  if (!match) return null;
  const reason = match[3].trim();
  return { from: match[1], to: match[2], reason, manual: reason.startsWith("set by control command"), atStart: reason === "initial mode at startup", at };
}

export interface AlertContext {
  recentErrors?: number;
  gasBalance?: number | null;
  gasRunwayMs?: number | null;
  /** The last mode change seen in the strategy's log, if any, its time on the backend's clock. */
  modeChange?: ModeChange | null;
  /** When a new session of the strategy was noticed. */
  restartedAt?: number | null;
}


/**
 * Every condition on one strategy that an operator should see, worst first.
 * `context.recentErrors` is the count of errors in the last minute.
 */
export function strategyAlerts(strategy: Strategy, nowMs: number, context: AlertContext = {}): Alert[] {
  const id = strategy.strategy_id;
  const alerts: Alert[] = [];
  const add = (key: string, severity: Severity, title: string, detail: string, since?: number | null) =>
    alerts.push({ key: `${id}|${key}`, strategyId: id, severity, title, detail, ...(since != null ? { since: Math.min(since, nowMs) } : null) });

  const tele = telemetry(strategy, nowMs);
  if (tele.state === "offline") {
    add("telemetry", "critical", "Telemetry lost", "No status from the strategy for over 10 s", nowMs - (tele.ageMs ?? 0));
  } else if (tele.state === "stale" && (tele.ageMs ?? 0) > TELEMETRY_DELAYED_MS) {
    add("telemetry", "warning", "Telemetry delayed", `Last status is more than ${TELEMETRY_DELAYED_MS / 1000} s old`, nowMs - (tele.ageMs ?? 0));
  }

  for (const feed of strategy.feeds ?? []) {
    const problems = feedProblems(feed);
    if (problems.length === 0) continue;
    if (feedUnseeded(feed)) {
      add(`feed:${feed.instrument}`, "warning", "Feed not seeded",
        `${feed.instrument}: waiting for its first snapshot; the strategy does not quote on it until then`);
      continue;
    }
    add(`feed:${feed.instrument}`, "critical", `Feed ${problems.join(", ")}`,
      `${feed.instrument}: the strategy cannot trust this book`);
  }
  if (strategy.feeds_valid === false && !(strategy.feeds ?? []).some(f => feedProblems(f).length)) {
    add("feeds", "critical", "Feeds invalid", "The strategy reports an invalid feed");
  }

  const drawdown = Number(strategy.drawdown);
  const shutdown = Number(strategy.drawdown_shutdown);
  const reduce = Number(strategy.drawdown_reduce);
  const level = drawdownLevel(strategy);
  if (level === "critical") {
    add("drawdown", "critical", drawdown >= shutdown ? "Over stop limit" : "Near stop limit",
      `Drawdown ${drawdown.toFixed(2)} of ${shutdown} stop limit`);
  } else if (level === "warning") {
    add("drawdown", "warning", drawdown >= reduce ? "Over reduce limit" : "Near reduce limit",
      `Drawdown ${drawdown.toFixed(2)} of ${reduce} reduce`);
  }

  // The log says why the mode changed. A change the strategy made by itself
  // (a limit, its reject policy, a restart) is news; one an operator made is not.
  const change = context.modeChange && sameMode(context.modeChange.to, String(strategy.mode ?? "")) ? context.modeChange : null;
  const automatic = change != null && !change.manual;
  const since = change?.at != null ? { since: Math.min(change.at, nowMs) } : null;
  if (isStopped(strategy.mode)) {
    if (automatic) {
      alerts.push({ key: `${id}|mode`, strategyId: id, severity: "critical", title: change.atStart ? "Started in Stopped" : "Switched to Stopped by itself", detail: change.reason, notify: true, ...since });
    } else {
      add("mode", "warning", "Stopped", change ? "Not quoting; set to Stopped by a control" : "The strategy is not quoting", change?.at);
    }
  } else if (isReduceMode(strategy.mode)) {
    if (automatic) {
      alerts.push({ key: `${id}|mode`, strategyId: id, severity: "warning", title: change.atStart ? "Started reducing position" : "Reducing position by itself", detail: change.reason, notify: true, ...since });
    } else {
      add("mode", "warning", "Reducing position", "Only orders that reduce the position are placed", change?.at);
    }
  }

  const restarted = context.restartedAt;
  if (restarted != null && nowMs - restarted >= 0 && nowMs - restarted < RESTART_ALERT_MS) {
    alerts.push({
      key: `${id}|restart`, strategyId: id, severity: "warning", title: "Restarted",
      detail: `A new session started ${duration(nowMs - restarted)} ago; a restart starts in Stopped`, notify: true,
    });
  }

  if (strategy.pnl_mark_valid === false) {
    add("pnl-mark", "warning", "PnL mark invalid", "PnL and markouts cannot be trusted right now");
  }

  const runway = context.gasRunwayMs;
  if (runway != null && context.gasBalance != null) {
    const left = `${gasAmount(context.gasBalance)} ${chainOf(wallets(strategy)[0]?.instrument)?.gas ?? "MON"} left`;
    if (runway <= 0) {
      add("gas", "critical", "Out of gas", `${left}: on-chain orders will fail`);
    } else if (runway <= GAS_CRITICAL_MS) {
      add("gas", "critical", "Gas running out", `About ${duration(runway)} at the current rate, ${left}`);
    } else if (runway <= GAS_WARN_MS) {
      add("gas", "warning", "Gas low", `About ${duration(runway)} at the current rate, ${left}`);
    }
  }

  // Single rejects are routine for a quoting strategy; only a burst is news.
  const recent = Number(context.recentErrors || 0);
  if (recent >= ERROR_BURST) {
    add("errors", "warning", "Error burst", `${recent} errors in the last minute`);
  }

  return alerts.sort((a, b) => SEVERITY_RANK[a.severity] - SEVERITY_RANK[b.severity]);
}

/** The worst alert still waiting for the operator; acknowledged ones do not count. */
export function worstSeverity(alerts: Alert[]): Severity {
  if (alerts.some(alert => !alert.acked && alert.severity === "critical")) return "critical";
  if (alerts.some(alert => !alert.acked && alert.severity === "warning")) return "warning";
  return "ok";
}

/** What the rules of `strategyAlerts` were given, to tell which of them had nothing to go on. */
export interface Evidence {
  gasBalance: number | null;
  /** Null until enough of its spending has been seen; zero when it spends none. */
  gasRate: number | null;
  /** A whole window of its log has been heard. */
  errorsHeard: boolean;
}

/** The alerts of a strategy whose absence says nothing yet, by key. */
export function unjudgedAlerts(strategy: Strategy, { gasBalance, gasRate, errorsHeard }: Evidence): string[] {
  const rules: string[] = [];
  if (gasBalance == null || (gasBalance > 0 && gasRate == null)) rules.push("gas");
  if (finite(strategy.drawdown) == null) rules.push("drawdown");
  if (!errorsHeard) rules.push("errors");
  return rules.map(rule => `${strategy.strategy_id}|${rule}`);
}

/**
 * Remembers when each alert first fired, for those that do not say since when
 * they hold. That is when it began only if the same rule found nothing wrong
 * just before; otherwise its age is the least it can be.
 */
export class AlertClock {
  private since = new Map<string, number>();
  private earlier = new Set<string>();
  private judged = new Set<string>();
  private unjudged = new Set<string>();

  /** `judged` are the strategies whose rules were run on live data, except for the alerts in `unjudged`. */
  stamp(alerts: Alert[], nowMs: number, judged: Iterable<string>, unjudged: Iterable<string> = []): Alert[] {
    const active = new Set<string>();
    for (const alert of alerts) {
      active.add(alert.key);
      if (!this.since.has(alert.key)) {
        this.since.set(alert.key, nowMs);
        if (!this.judged.has(alert.strategyId) || this.unjudged.has(alert.key)) this.earlier.add(alert.key);
      }
      if (alert.since != null) continue;
      alert.since = this.since.get(alert.key);
      if (this.earlier.has(alert.key)) alert.atLeast = true;
    }
    this.judged = new Set(judged);
    this.unjudged = new Set(unjudged);
    for (const key of this.since.keys()) {
      if (active.has(key)) continue;
      this.since.delete(key);
      this.earlier.delete(key);
    }
    return alerts;
  }
}
