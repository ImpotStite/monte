// Application state: what the backend sent, what the operator chose, and the
// small amount of history the console keeps itself for trend lines.
//
// Updates are grouped by topic and flushed once per animation frame; a
// component re-renders only when a topic it reads has changed (`useTopics`).

import { activePanels, editPanels, selectView, type Panel } from "./instrumentViews.ts";
import { validSort } from "./strategyColumns.ts";
import { changesOf, type Access, type Change } from "./controlPolicy.ts";
import { readLine, sameRun } from "./logLine.ts";
import { resolveMode, type ThemeMode } from "./appearance.ts";
import { LEVELS, MARKET_VIEWS, MARKET_WINDOWS, PREFS_KEY, STRATEGY_TABS, STRATEGY_VIEWS, TABLE_VIEWS, loadPrefs, validPrefs, type MarketView, type Prefs, type StrategyTab, type StrategyView, type TableView } from "./prefs.ts";
import { BACKEND_KEY, recordHealth } from "./healthHistory.ts";
import { useSyncExternalStore } from "react";
import { AlertClock, ackId, unjudgedAlerts, countsAsError, emaStep, gasBalance, gasRunwayMs, modeChangeOf, strategyAlerts, telemetry, worstSeverity, type ModeChange, SEVERITY_RANK, ERROR_WINDOW_MS, MID_OFFSET_HALF_LIFE_MS, netMarkouts, sameMode } from "./health.ts";
import * as f from "./format.ts";
import type { Alert, Book, ControlPayload, ControlRefusal, Feed, History, HistoryPoint, LogLine, Order, Severity, Snapshot, Strategy } from "./types.ts";
import { MarketHistory } from "./marketHistory.ts";
import { orderPast } from "./orderPast.ts";
import { isSecondaryWindow, sourceKey } from "./desktop.ts";

// The preferences' vocabulary, for the modules that read them through the store.
export { LEVELS, MARKET_VIEWS, MARKET_WINDOWS, STRATEGY_TABS, STRATEGY_VIEWS, TABLE_VIEWS };
export type { MarketView, Prefs, StrategyTab, StrategyView, TableView };

export type Topic =
  | "status" | "strategies" | "books" | "instruments" | "alerts" | "log" | "history" | "tick" | "prefs" | "trading";

const ACKS_KEY = "monte.acks.v2." + sourceKey;

// The console was first stored under another name: carry what was kept there
// over once, so nobody loses their layout.
try {
  for (const key of [PREFS_KEY]) {
    const old = key.replace(/^monte\./, "whiterose.");
    const value = localStorage.getItem(old);
    if (value != null && localStorage.getItem(key) == null) localStorage.setItem(key, value);
    localStorage.removeItem(old);
  }
} catch {
  // Storage can be unavailable; there is then nothing to carry over.
}
const LOG_LIMIT = 2000; // as many as the backend keeps per strategy
const SAMPLE_LIMIT = 300; // one per second: five minutes of trend

export interface Sample {
  t: number;
  pnl: number;
  drawdown: number;
  position: number;
  fills: number;
  volume: number;
  rejects: number;
  orders: number;
  /** MON spent on gas this run, for the rate it is being spent at. */
  gas: number | null;
}

/** One actor's fair value against its book's midpoint, averaged. */
export interface MidOffset { actor: string; instrument: string; value: number; t: number }

export type ConnectionState = "connecting" | "live" | "degraded" | "down";

/** One control this console sent, and what came of it. */
export interface ControlAction {
  at: number;
  what: string;
  /** What it was to change, from what to what. */
  changes: Change[];
  outcome: "sending" | "waiting" | "applied" | "refused" | "unconfirmed" | "no reply";
  detail?: string;
}

/** A control the strategy accepted but has not yet shown in its status. */
export type Pending = (
  | { kind: "mode"; mode: string }
  | { kind: "limits"; reduce: number; shutdown: number }
) & {
  since: number;
  session?: string;
  after?: number;
  unknown?: boolean;
  /** Records how it ended in the strategy's list of actions. */
  settle?: (outcome: ControlAction["outcome"], detail?: string) => void;
};

function loadAcks(): Set<string> {
  try {
    const stored = JSON.parse(localStorage.getItem(ACKS_KEY) || "[]");
    return new Set(Array.isArray(stored) ? stored.filter(item => typeof item === "string") : []);
  } catch {
    return new Set();
  }
}

export const state = {
  connection: {
    state: "connecting" as ConnectionState,
    message: "Connecting…",
    /** Local time of the last event from the backend. */
    lastEventMs: null as number | null,
    /** Local time of the next attempt to reconnect, when one is scheduled. */
    retryAt: null as number | null,
    /** Local time the connection last went from live to not live, or back. */
    sinceMs: Date.now(),
    /** The backend itself reports it lost its market data connection. */
    backendDegraded: false,
  },
  environment: "Unknown" as "Unknown" | "Mock" | "Live" | "Mixed" | "Shadow" | "Dry run" | "Validate",
  serverOffsetMs: 0,
  instruments: new Set<string>(),
  feeds: new Map<string, Feed>(),
  books: new Map<string, Book>(),
  strategies: new Map<string, Strategy>(),
  samples: new Map<string, Sample[]>(),
  historyErrors: new Set<string>(),
  history: new Map<string, History & { loadedAt: number }>(),
  logStatus: new Map<string, "loading" | "error" | "ready">(),
  logs: new Map<string, LogLine[]>(),
  unreadErrors: new Map<string, number>(),
  errorTimes: new Map<string, number[]>(),
  /** Touch, fair values, order lifetimes and fills per market, for the ladder charts. */
  market: new MarketHistory(),
  /** Our fills per strategy, newest last, kept beyond the backend's short window. */
  fillTape: new Map<string, Order[]>(),
  alerts: [] as Alert[],
  alertsByStrategy: new Map<string, Alert[]>(),
  /** Alerts the operator has acknowledged, by `ackId`. */
  acks: loadAcks(),
  pending: new Map<string, Pending>(),
  /** Fair value against the book midpoint, in bps, averaged per actor, by strategy. */
  midOffset: new Map<string, Map<string, MidOffset>>(),
  /** The last mode change each strategy logged, with its cause. */
  modeChanges: new Map<string, ModeChange>(),
  /** Session id per strategy, to notice restarts. */
  sessions: new Map<string, string>(),
  /** When a restart of each strategy was noticed. */
  restarts: new Map<string, number>(),
  /** Controls on their way, by strategy: what was sent, so a Stop can overtake anything else. */
  inflight: new Map<string, ControlPayload>(),
  access: "unknown" as Access,
  connectionEpoch: 0,
  get controlsRefused(): ControlRefusal | null {
    return this.access === "token" || this.access === "read-only" ? this.access : null;
  },
  /** What this console sent to each strategy and how it went, newest first. */
  actions: new Map<string, ControlAction[]>(),
  prefs: validPrefs(loadPrefs()),
};

// ---------- change notification ----------

const versions = new Map<Topic, number>();
const listeners = new Set<() => void>();
const dirty = new Set<Topic>();
/** Changes counted as they are made, not at the next frame: for caches. */
const changes = new Map<Topic, number>();

/**
 * A key that changes whenever any of `topics` is marked changed, at once:
 * what a derived value computed from those topics can be cached under.
 */
export function changeKey(...topics: Topic[]): string {
  return topics.map(topic => changes.get(topic) ?? 0).join(".");
}
let scheduled = false;

function flush() {
  scheduled = false;
  for (const topic of dirty) versions.set(topic, (versions.get(topic) ?? 0) + 1);
  dirty.clear();
  for (const listener of listeners) listener();
}

/** Marks topics as changed; components reading them redraw on the next frame. */
export function invalidate(...topics: Topic[]) {
  for (const topic of topics) {
    dirty.add(topic);
    changes.set(topic, (changes.get(topic) ?? 0) + 1);
  }
  if (scheduled) return;
  scheduled = true;
  requestAnimationFrame(flush);
}

function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

/**
 * A value read from the store, re-read whenever anything changes; the
 * component re-renders only when the value itself changes. `select` must
 * return a primitive (or a stable object), not a fresh one each call.
 */
export function useStore<T>(select: () => T): T {
  return useSyncExternalStore(subscribe, select);
}

/** Re-renders the calling component when any of `topics` changes. */
export function useTopics(...topics: Topic[]): void {
  useSyncExternalStore(subscribe, () => topics.map(topic => versions.get(topic) ?? 0).join("."));
}

// ---------- clock and preferences ----------

export function now(): number {
  return Date.now() - state.serverOffsetMs;
}

/**
 * How long ago something the bot timestamped happened, measured on the
 * bot's own clock (from the status it came in) plus how long ago that status
 * reached the backend, so a bot whose clock is off does not skew it.
 */
export function botAgeMs(strategy: Strategy | undefined, timestampNs: unknown): number | null {
  const at = Number(timestampNs) / 1e6;
  if (!Number.isFinite(at) || at <= 0) return null;
  const published = Number(strategy?.timestamp_ns) / 1e6;
  const received = Number(strategy?.received_unix_ms);
  if (!Number.isFinite(published) || published <= 0 || !Number.isFinite(received) || received <= 0) return now() - at;
  return published - at + Math.max(0, dataNow() - received);
}

/**
 * When, on the backend's clock, something the bot timestamped happened: its
 * own time, moved by how far apart the two clocks put the last status. A
 * moment, so it stays the same while time passes, connected or not.
 */
export function botTimeMs(strategy: Strategy | undefined, timestampNs: unknown): number | null {
  const at = Number(timestampNs) / 1e6;
  if (!Number.isFinite(at) || at <= 0) return null;
  const published = Number(strategy?.timestamp_ns) / 1e6;
  const received = Number(strategy?.received_unix_ms);
  if (!Number.isFinite(published) || published <= 0 || !Number.isFinite(received) || received <= 0) return at;
  return at + received - published;
}

/** The stream reported a connected backend. Its strategy list may be empty. */
export function dataLive(): boolean {
  return state.connection.state === "live";
}

export function waitingForStrategies(): boolean {
  return dataLive() && state.strategies.size === 0;
}

/** How long a connection may hiccup before the data on screen counts as frozen. */
export const FREEZE_GRACE_MS = 3000;

/** Acknowledgements are only forgotten after this long on live data, once every rule has had its say. */
const ACK_PRUNE_AFTER_MS = 2 * 60 * 1000;

/**
 * The data on screen stopped updating: the console lost the backend, or the
 * backend lost its own feed. A short hiccup does not count.
 */
export function dataFrozen(): boolean {
  const { lastEventMs, sinceMs } = state.connection;
  return !dataLive() && lastEventMs != null && Date.now() - sinceMs > FREEZE_GRACE_MS;
}

/** Nothing has ever arrived and the backend cannot be reached. */
export function notConnected(): boolean {
  const { state: current, lastEventMs } = state.connection;
  return lastEventMs == null && current === "down";
}

/** Moves the connection to `next`, remembering when it stopped or started being live. */
function setConnection(next: ConnectionState, message: string, changes: Partial<typeof state.connection> = {}) {
  const wasLive = state.connection.state === "live";
  if (wasLive && next !== "live") {
    // Prices stop where the data did; they are not drawn on as if still true.
    state.market.pause(now());
    state.connectionEpoch++;
    if (!state.controlsRefused) state.access = "unknown";
  }
  const sinceMs = wasLive !== (next === "live") ? Date.now() : state.connection.sinceMs;
  state.connection = { ...state.connection, ...changes, state: next, message, sinceMs };
}

/**
 * The time the data on screen describes. While updates arrive it is now;
 * once they stop it stays at the last update, so a strategy is not reported
 * as gone silent when it is the console that cannot hear it.
 */
export function dataNow(): number {
  const last = state.connection.lastEventMs;
  if (dataLive() || last == null) return now();
  return Math.min(now(), last - state.serverOffsetMs);
}

/**
 * A change about to move things on screen: preferences that rearrange cards,
 * an alert leaving the open list. The view registers how to animate it (the
 * store knows nothing of the page), and it runs before the change lands.
 */
export type LayoutChange = { kind: "cards"; exits: boolean } | { kind: "alerts" };
let beforeLayout: ((change: LayoutChange) => void) | null = null;
export function onLayoutChange(hook: ((change: LayoutChange) => void) | null) {
  beforeLayout = hook;
}

/** Preferences that rearrange cards: the cards travel to their new places. */
const LAYOUT_PREFS = new Set<keyof Prefs>(["instrumentViews", "levels", "bookLevels", "layouts", "marketView", "expanded"]);

export function setPref<K extends keyof Prefs>(key: K, value: Prefs[K]) {
  if (LAYOUT_PREFS.has(key) && value !== state.prefs[key]) beforeLayout?.({ kind: "cards", exits: key === "instrumentViews" });
  state.prefs = { ...state.prefs, [key]: value };
  if (key === "customColumns") state.prefs.tableView = state.prefs.customColumns ? "custom" : "overview";
  if (key === "tableView" || key === "customColumns") {
    if (state.prefs.tableView === "custom" && !state.prefs.customColumns) state.prefs.tableView = "overview";
    state.prefs.sort = validSort(state.prefs, state.prefs.sort);
  }
  // Choosing light or dark (the toggle, Shift+T) stops following the system.
  if (key === "theme") state.prefs.themeMode = value as Prefs["theme"];
  if (key === "themeMode") state.prefs.theme = resolveMode(value as ThemeMode);
  // A window opened from the main one keeps its choices to itself.
  if (!isSecondaryWindow) {
    try {
      localStorage.setItem(PREFS_KEY, JSON.stringify(state.prefs));
    } catch {
      // Storage can be unavailable; preferences then last for the session.
    }
  }
  invalidate("prefs");
}

export function workspace() {
  return activePanels(state.prefs.instrumentViews);
}

export function setWorkspace(panels: Panel[]) {
  setPref("instrumentViews", editPanels(state.prefs.instrumentViews, panels));
}

export function switchInstrumentView(name: string) {
  const views = state.prefs.instrumentViews;
  const next = selectView(views, name);
  if (next !== views) setPref("instrumentViews", next);
}

// ---------- backend updates ----------

export function executionLabel(mode?: string) {
  switch (mode) {
    case "live": return "Live";
    case "dry-run": return "Dry run";
    case "shadow-live": return "Shadow";
    case "validate-only": return "Validate";
    default: return "Unknown";
  }
}

// Incoming values are JSON, with no cycles or custom prototypes.
function sameSnapshotValue(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (!a || !b || typeof a !== "object" || typeof b !== "object") return false;
  if (Array.isArray(a)) {
    if (!Array.isArray(b) || a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) if (!sameSnapshotValue(a[i], b[i])) return false;
    return true;
  }
  if (Array.isArray(b)) return false;
  let count = 0;
  for (const key in a) {
    count++;
    if (!sameSnapshotValue((a as Record<string, unknown>)[key], (b as Record<string, unknown>)[key])) return false;
  }
  for (const _key in b) count--;
  return count === 0;
}

export function applySnapshot(snapshot: Snapshot) {
  // A health reply, partial update or open socket cannot establish a session.
  if (!dataLive() && (!Array.isArray(snapshot.strategies) || !snapshot.status?.connection)) return;
  const topics: Topic[] = [];
  const previous = state.connection;
  const environment = state.environment;
  if (Number.isFinite(snapshot.now_unix_ms)) {
    state.serverOffsetMs = Date.now() - Number(snapshot.now_unix_ms);
  }
  if (snapshot.status) {
    const connected = snapshot.status.connection === "connected";
    setConnection(
      connected ? "live" : "degraded",
      connected ? snapshot.status.message || "" : `The backend lost its market data connection${snapshot.status.message ? `: ${snapshot.status.message}` : ""}`,
      { lastEventMs: Date.now(), retryAt: null, backendDegraded: !connected },
    );
  } else {
    // An event means the stream is back; a backend without its feed stays degraded.
    const next = state.connection.backendDegraded ? "degraded" : "live";
    setConnection(next, state.connection.message, { lastEventMs: Date.now(), retryAt: null });
  }
  if (state.connection.state !== previous.state || state.connection.message !== previous.message) topics.push("status");
  for (const instrument of snapshot.available_instruments ?? []) {
    if (!state.instruments.has(instrument)) {
      state.instruments.add(instrument);
      topics.push("instruments");
    }
  }
  // Each snapshot is the backend's whole state: a feed or book it no longer
  // sends was dropped (its market data reconnected, or no one asks for it),
  // and must not stay on screen as if live.
  if (Array.isArray(snapshot.feeds)) {
    const feeds = new Map<string, Feed>();
    for (const feed of snapshot.feeds) {
      feeds.set(feed.instrument, feed);
      state.instruments.add(feed.instrument);
    }
    state.feeds = feeds;
  }
  if (Array.isArray(snapshot.books)) {
    const books = new Map<string, Book>();
    for (const book of snapshot.books) {
      book.previousMid = state.books.get(book.instrument)?.mid ?? null;
      books.set(book.instrument, book);
      state.instruments.add(book.instrument);
    }
    state.books = books;
    topics.push("books");
  }
  if (Array.isArray(snapshot.strategies)) {
    const modes = new Set(snapshot.strategies.map(s => executionLabel(s.execution_mode)));
    state.environment = snapshot.status?.environment === "mock" ? "Mock"
      : modes.size > 1 ? "Mixed" : modes.values().next().value ?? "Unknown";
    let changed = false;
    // A complete snapshot is authoritative even when the fleet is empty.
    if (snapshot.status) {
      const current = new Set(snapshot.strategies.map(s => s.strategy_id));
      for (const id of state.strategies.keys()) {
        if (current.has(id)) continue;
        changed = true;
        state.strategies.delete(id);
        state.inflight.delete(id);
        state.pending.get(id)?.settle?.("unconfirmed", "no longer reported");
        state.pending.delete(id);
        state.midOffset.delete(id);
      }
    }
    for (const strategy of snapshot.strategies) {
      // A publication can appear in many book events. Never assume that
      // matching timestamps imply equal payloads (including nested feeds).
      const prev = state.strategies.get(strategy.strategy_id);
      if (prev && prev.received_unix_ms === strategy.received_unix_ms
          && prev.timestamp_ns === strategy.timestamp_ns && sameSnapshotValue(prev, strategy)) continue;
      changed = true;
      noticeSession(strategy);
      state.strategies.set(strategy.strategy_id, strategy);
      recordFills(strategy);
      appendHistory(strategy);
      for (const position of strategy.positions ?? []) state.instruments.add(position.instrument);
    }
    if (!state.prefs.selected && snapshot.strategies.length > 0) {
      setPref("selected", snapshot.strategies[0].strategy_id);
    }
    if (changed || environment !== state.environment) topics.push("strategies");
  }
  if (snapshot.books) updateMidOffsets();
  if (snapshot.books || topics.includes("strategies")) recordMarkets();
  // sample() ages alerts once a second even on a quiet stream.
  const changed = topics.includes("status") || topics.includes("strategies");
  if (changed) {
    recomputeAlerts();
    topics.push("alerts");
  }
  if (topics.length) invalidate(...topics);
  return changed;
}

function recordMarkets() {
  const t = now();
  const contributors = Array.from(state.strategies.values(), strategy => ({
    strategy,
    online: telemetry(strategy, t).state === "online",
  }));
  // Books from a backend that lost its own feed are not the market's: their lines stop.
  state.market.record(t, dataLive() ? state.books : new Map(), contributors, (strategy, ns) => botTimeMs(strategy, ns));
  for (const id of state.strategies.keys()) readOrdersBack(id);
}

/**
 * Once a strategy's stored log is here, its charts reach back to what the
 * orders did before the console was watching. A line that does not name its
 * market belongs to the only one the strategy trades, if there is just one.
 */
function readOrdersBack(id: string) {
  const strategy = state.strategies.get(id);
  if (!strategy || state.logStatus.get(id) !== "ready" || !state.market.needsPast(id)) return;
  // One reading of the clock for all of them, so they keep their distances.
  const offset = botTimeMs(strategy, strategy.timestamp_ns);
  if (offset == null) return;
  const published = Number(strategy.timestamp_ns) / 1e6;
  const markets = tradedInstruments(strategy);
  state.market.addPast(id, orderPast(id, state.logs.get(id) ?? [], markets.length === 1 ? markets[0] : null,
    ns => Number(ns) / 1e6 - published + offset));
  invalidate("books");
}

/**
 * Each actor's fair value against its book's midpoint, averaged with a 10 s
 * half-life so a jittery book does not make it unreadable. Missing data, a
 * strategy gone quiet or a restart starts an actor's average again.
 */
function updateMidOffsets() {
  const t = now();
  for (const strategy of state.strategies.values()) {
    const id = strategy.strategy_id;
    if (!strategy.actors?.length) {
      state.midOffset.delete(id);
      continue;
    }
    const previous = state.midOffset.get(id);
    const next = new Map<string, MidOffset>();
    if (telemetry(strategy, t).state === "online") {
      for (const actor of strategy.actors ?? []) {
        if (!actor.instrument || !actor.fair_value_is_valid) continue;
        const book = state.books.get(actor.instrument);
        const mid = Number(book?.mid);
        const fv = Number(actor.fair_value_number ?? actor.fair_value);
        if (!book || book.valid === false || !(mid > 0) || !Number.isFinite(fv)) continue;
        const raw = ((fv - mid) / mid) * 1e4;
        const key = JSON.stringify([strategy.session_id ?? "", actor.actor_id, actor.instrument, actor.valuation ?? ""]);
        const before = previous?.get(key);
        next.set(key, {
          actor: actor.actor_id,
          instrument: actor.instrument,
          value: emaStep(before?.value ?? null, raw, before ? t - before.t : 0, MID_OFFSET_HALF_LIFE_MS),
          t,
        });
      }
    }
    if (next.size) state.midOffset.set(id, next);
    else state.midOffset.delete(id);
  }
}

/**
 * A strategy's averaged offsets, one per market and value shown (rounded to
 * 0.01 bps), with the actors holding each.
 */
export function midOffsets(strategyId: string): { instrument: string; value: number; actors: string[] }[] {
  const groups = new Map<string, { instrument: string; value: number; actors: string[] }>();
  for (const offset of state.midOffset.get(strategyId)?.values() ?? []) {
    const value = Math.round(offset.value * 100) / 100;
    const key = `${offset.instrument}|${value}`;
    const group = groups.get(key) ?? { instrument: offset.instrument, value, actors: [] };
    group.actors.push(offset.actor);
    groups.set(key, group);
  }
  return Array.from(groups.values()).sort((a, b) => a.instrument.localeCompare(b.instrument) || a.value - b.value);
}

/** A new session id means the strategy process restarted; the first one seen is not news. */
function noticeSession(strategy: Strategy) {
  const id = strategy.strategy_id;
  const session = strategy.session_id;
  if (!session) return;
  const known = state.sessions.get(id);
  if (known && known !== session) {
    state.restarts.set(id, now());
    state.inflight.delete(id);
    state.pending.get(id)?.settle?.("unconfirmed", "strategy restarted");
    state.pending.delete(id);
    // What the old process logged about its mode no longer describes the new one.
    state.modeChanges.delete(id);
    state.logStatus.delete(id);
    state.logs.delete(id);
    state.unreadErrors.delete(id);
    state.errorTimes.delete(id);
    state.samples.delete(id);
    state.midOffset.delete(id);
    state.fillTape.delete(id);
    filledSeen.delete(id);
    state.history.delete(id);
    state.historyErrors.delete(id);
    invalidate("history", "log");
  }
  state.sessions.set(id, session);
}

const FILL_TAPE_LIMIT = 50;

const orderKey = (order: Order) => order.internal_order_id
  || `${order.side}|${order.instrument}|${order.price}|${order.created_timestamp}|${order.actor_id}`;

/** How long an order is remembered after it left both lists, so one that reappears is not counted twice. */
const FILLED_MEMORY_MS = 60_000;
/** Per strategy: each order's filled quantity already on the tape, and when it was last listed. */
const filledSeen = new Map<string, Map<string, { quantity: number; fee: number; at: number }>>();

/**
 * Adds what filled since the last status to the strategy's tape. The bot
 * lists an order under recently filled only once it is fully filled, so
 * partial fills are read from the growth of open orders' filled quantity;
 * each tape entry is the quantity that filled, not the order's total.
 */
function recordFills(strategy: Strategy) {
  const id = strategy.strategy_id;
  const seen = filledSeen.get(id) ?? new Map<string, { quantity: number; fee: number; at: number }>();
  filledSeen.set(id, seen);
  const t = Date.now();
  const added: Order[] = [];
  for (const order of [...(strategy.active_orders ?? []), ...(strategy.recently_filled_orders ?? [])]) {
    const key = orderKey(order);
    const filled = Number(order.filled_quantity) || 0;
    const fee = Number(order.fee_quote) || 0;
    const previous = seen.get(key);
    const before = previous?.quantity ?? 0;
    const feeBefore = previous?.fee ?? 0;
    seen.set(key, { quantity: Math.max(before, filled), fee: Math.max(feeBefore, fee), at: t });
    if (filled > before + 1e-12) added.push({ ...order, filled_quantity: filled - before, fee_quote: fee - feeBefore });
  }
  for (const [key, entry] of seen) if (t - entry.at > FILLED_MEMORY_MS) seen.delete(key);
  if (!added.length) return;
  const tape = state.fillTape.get(id) ?? [];
  const next = tape.concat(added).sort((a, b) => Number(a.updated_timestamp) - Number(b.updated_timestamp));
  state.fillTape.set(strategy.strategy_id, next.slice(-FILL_TAPE_LIMIT));
}

export function applyInstruments(update: { available_instruments?: string[] }) {
  for (const instrument of update.available_instruments ?? []) state.instruments.add(instrument);
  invalidate("instruments");
}

/** Whether the operator is reading this strategy's log right now. */
let readingLogOf: string | null = null;
export function setReadingLog(strategyId: string | null) {
  readingLogOf = strategyId;
  if (strategyId) markErrorsRead(strategyId);
}

export function applyLog(update: { strategy_id: string; lines?: LogLine[] }) {
  const id = update.strategy_id;
  const lines = (update.lines ?? []).map(readLine);
  if (!id || lines.length === 0) return;
  // Numbered anew after a restart: with the old lines here, the new ones would be taken for them.
  const existing = sameRun(state.logs.get(id) ?? [], lines);
  const lastId = existing.length ? existing[existing.length - 1].id ?? -Infinity : -Infinity;
  const fresh = lines.filter(line => line.id == null || line.id > lastId);
  state.logs.set(id, existing.concat(fresh).slice(-LOG_LIMIT));
  countLines(id, fresh);
}

/** Resolve the latest mode in this session, counting errors only in new lines. */
function countLines(id: string, fresh: LogLine[], modes = fresh) {
  let modeChanged = false;
  for (let i = modes.length - 1; i >= 0; i--) {
    if (modes[i].new_session) {
      modeChanged = state.modeChanges.delete(id);
      break;
    }
    const change = modeChangeOf(modes[i]);
    // Paused and resumed, or out of its hours and back: still in the mode that was set before.
    if (change && !sameMode(change.from, change.to)) {
      state.modeChanges.set(id, change);
      modeChanged = true;
      break;
    }
  }
  const errorCount = fresh.filter(countsAsError).length;
  if (errorCount) {
    const times = state.errorTimes.get(id) ?? [];
    const t = now();
    for (let i = 0; i < errorCount; i += 1) times.push(t);
    state.errorTimes.set(id, times);
    if (readingLogOf !== id) state.unreadErrors.set(id, (state.unreadErrors.get(id) ?? 0) + errorCount);
  }
  if (modeChanged || errorCount) {
    recomputeAlerts();
    invalidate("alerts", "strategies");
  }
  invalidate("log");
}

/**
 * Merges the stored log, as fetched, with what the stream brought. Lines are
 * matched by id, so those that went by while the stream was down fill their
 * gap instead of being dropped; their mode changes and errors count as if
 * they had been streamed.
 */
export function replaceLog(strategyId: string, sent: LogLine[]) {
  const lines = sent.map(readLine);
  const streamed = sameRun(state.logs.get(strategyId) ?? [], lines);
  const firstStreamed = streamed.find(line => line.id != null)?.id ?? Infinity;
  const known = new Set(streamed.map(line => line.id));
  const byId = new Map<string, LogLine>();
  // Live copies win when the fetched range overlaps the stream.
  for (const line of [...lines, ...streamed]) {
    const key = String(line.id ?? JSON.stringify([line.timestamp_ns, line.text]));
    byId.set(key, line);
  }
  const merged = [...byId.values()].sort((a, b) => a.id != null && b.id != null
    ? a.id - b.id : Number(a.timestamp_ns ?? 0) - Number(b.timestamp_ns ?? 0)).slice(-LOG_LIMIT);
  state.logs.set(strategyId, merged);

  // Earlier history explains the mode, but only gaps in this session can add unread errors.
  const start = merged.findLastIndex(line => line.new_session);
  const missed = merged.filter((line, i) => i > start && line.id != null && line.id > firstStreamed && !known.has(line.id));
  countLines(strategyId, missed, merged);
}

export function markErrorsRead(strategyId: string) {
  if (!state.unreadErrors.has(strategyId)) return;
  state.unreadErrors.delete(strategyId);
  recomputeAlerts();
  invalidate("alerts", "strategies");
}

/**
 * Samples a live status into a loaded history the way the backend does: one
 * point per interval, halving the points past the capacity. So the chart
 * stays current without fetching the whole history again. A new session
 * drops it, and the run's history is fetched afresh.
 */
function appendHistory(strategy: Strategy) {
  const id = strategy.strategy_id;
  const history = state.history.get(id);
  if (!history) return;
  if (history.session_id && strategy.session_id && history.session_id !== strategy.session_id) {
    state.history.delete(id);
    invalidate("history");
    return;
  }
  const t = Number(strategy.timestamp_ns);
  if (!Number.isFinite(t)) return;
  const points = history.points ?? [];
  const last = points[points.length - 1];
  const intervalNs = Number(history.sample_interval_ms || 5000) * 1e6;
  if (last && t < Number(last.timestamp_ns) + intervalNs) return;
  const net = netMarkouts(strategy);
  const point: HistoryPoint = {
    timestamp_ns: t,
    pnl: f.finite(strategy.pnl) as number,
    drawdown: f.finite(strategy.drawdown) as number,
    markouts: (history.horizons_seconds ?? []).map(h => net.get(h) ?? null) as number[],
  };
  let next = points.concat(point);
  let interval = history.sample_interval_ms;
  if (history.capacity && next.length > history.capacity) {
    next = next.filter((_, index) => index % 2 === 0);
    interval = Number(interval || 5000) * 2;
  }
  state.history.set(id, { ...history, points: next, sample_interval_ms: interval });
  invalidate("history");
}

export function setHistory(strategyId: string, history: History) {
  state.historyErrors.delete(strategyId);
  state.history.set(strategyId, { ...history, loadedAt: Date.now() });
  invalidate("history");
}

/** Health proves reachability, never the age of the last stream event. */
export function backendAlive() {
  if (!dataLive() && state.connection.state !== "degraded") {
    setConnection("down", "Backend reachable. Waiting for a complete snapshot.");
    invalidate("status");
  }
}

/**
 * Once a second: keep a short trend of values the backend sends only as
 * current totals, and re-age telemetry.
 */
export function sample() {
  const t = now();
  // Frozen data is not sampled: a gap in a trend line is honest, a flat line is not.
  if (!dataLive()) {
    recomputeAlerts();
    // Without data the strategies' minutes stay unknown; only the connection is recorded.
    recordHealth(Date.now(), backendHealth());
    invalidate("tick", "alerts", "status");
    return;
  }
  for (const strategy of state.strategies.values()) {
    const id = strategy.strategy_id;
    const series = state.samples.get(id) ?? [];
    series.push({
      t,
      pnl: Number(strategy.pnl),
      drawdown: Number(strategy.drawdown),
      position: onlyPosition(strategy) ?? 0,
      fills: Number(strategy.fills) || 0,
      volume: Number(strategy.fill_volume_quote) || 0,
      rejects: Number(strategy.rejects) || 0,
      orders: (strategy.active_orders ?? []).length,
      gas: f.finite(strategy.gas_spent_mon),
    });
    if (series.length > SAMPLE_LIMIT) series.splice(0, series.length - SAMPLE_LIMIT);
    state.samples.set(id, series);
  }
  recomputeAlerts();
  recordHealth(Date.now(), [
    ...backendHealth(),
    ...Array.from(state.strategies.keys(), id => [id, severityOf(id)] as [string, Severity]),
  ]);
  invalidate("tick", "alerts", "status");
}

/** The connection's row: nothing while it first connects. */
function backendHealth(): [string, Severity][] {
  const level = ({ live: "ok", degraded: "warning", down: "critical" } as const)[state.connection.state as "live" | "degraded" | "down"];
  return level ? [[BACKEND_KEY, level]] : [];
}

export function setDisconnected(message: string, retryAt: number | null) {
  setConnection("down", message, { retryAt });
  recomputeAlerts();
  invalidate("status", "alerts");
  // Background tabs run interval timers as little as once a minute; one
  // timeout after the grace makes the tab say so as soon as it counts.
  window.setTimeout(() => {
    recomputeAlerts();
    invalidate("status", "alerts");
  }, FREEZE_GRACE_MS + 50);
}

/** MON a millisecond the strategy has spent on gas over the trend window, or null. */
export function gasRate(strategyId: string): number | null {
  const series = (state.samples.get(strategyId) ?? []).filter(point => point.gas != null);
  if (series.length < 2) return null;
  const first = series[0];
  const last = series[series.length - 1];
  const span = last.t - first.t;
  // A restarted strategy counts its gas from zero again.
  if (span < 60_000 || (last.gas as number) < (first.gas as number)) return null;
  return ((last.gas as number) - (first.gas as number)) / span;
}

const alertClock = new AlertClock();

const alertListeners = new Set<() => void>();

/**
 * Runs after every recount of alerts, even in a background tab, where
 * redraws wait for the tab to come back: the tab title and notifications
 * hang off this.
 */
export function onAlerts(listener: () => void): () => void {
  alertListeners.add(listener);
  return () => {
    alertListeners.delete(listener);
  };
}

export function alertIdentity(alert: Alert) {
  return JSON.stringify([state.sessions.get(alert.strategyId) ?? "", ackId(alert)]);
}

function recomputeAlerts() {
  const t = dataNow();
  const all: Alert[] = [];
  const unjudged: string[] = [];
  const errorsHeard = Date.now() - state.connection.sinceMs >= ERROR_WINDOW_MS;
  state.alertsByStrategy = new Map();
  for (const strategy of state.strategies.values()) {
    const id = strategy.strategy_id;
    const times = (state.errorTimes.get(id) ?? []).filter(time => t - time <= ERROR_WINDOW_MS);
    state.errorTimes.set(id, times);
    const gas = gasBalance(strategy, t);
    const rate = gasRate(id);
    const change = state.modeChanges.get(id);
    unjudged.push(...unjudgedAlerts(strategy, { gasBalance: gas, gasRate: rate, errorsHeard }));
    const alerts = strategyAlerts(strategy, t, {
      recentErrors: times.length,
      gasBalance: gas,
      gasRunwayMs: gasRunwayMs(gas, rate),
      modeChange: change ? { ...change, at: change.at == null ? null : botTimeMs(strategy, change.at * 1e6) } : null,
      restartedAt: state.restarts.get(id) ?? null,
    });
    for (const alert of alerts) alert.acked = state.acks.has(alertIdentity(alert));
    state.alertsByStrategy.set(id, alerts);
    all.push(...alerts);
  }
  // What begins while the console is not hearing is only noticed afterwards.
  alertClock.stamp(all, now(), dataLive() ? state.strategies.keys() : [], unjudged);
  // Retire a known occurrence as soon as it resolves. Only acknowledgements
  // restored before rules have enough local history need the warm-up grace.
  if (dataLive() && state.acks.size && state.strategies.size) {
    const active = new Set(all.map(alertIdentity));
    const warmed = Date.now() - state.connection.sinceMs > ACK_PRUNE_AFTER_MS;
    const previous = new Set(state.alerts.filter(alert => alert.acked).map(alertIdentity));
    let pruned = false;
    for (const id of state.acks) {
      if (!active.has(id) && (warmed || previous.has(id))) {
        state.acks.delete(id);
        pruned = true;
      }
    }
    if (pruned) saveAcks();
  }
  state.alerts = all.sort((a, b) =>
    Number(a.acked ?? false) - Number(b.acked ?? false)
    || SEVERITY_RANK[a.severity] - SEVERITY_RANK[b.severity]
    || (a.since ?? 0) - (b.since ?? 0));
  for (const listener of alertListeners) listener();
}

function saveAcks() {
  try {
    localStorage.setItem(ACKS_KEY, JSON.stringify(Array.from(state.acks)));
  } catch {
    // Storage can be unavailable; acknowledgements then last for the session.
  }
}

// Another window of the app (the drawer, a view opened on its own) shares
// this storage: an alert acknowledged there is acknowledged here too.
if (typeof window !== "undefined") {
  window.addEventListener("storage", event => {
    // The look is shared: the drawer and other windows follow a change made here.
    if (event.key === PREFS_KEY) {
      const next = loadPrefs();
      const keys = ["theme", "themeMode", "palette", "customAccent", "customChrome", "marketColors", "pnlColors", "density"] as const;
      if (keys.some(k => next[k] !== state.prefs[k])) {
        state.prefs = { ...state.prefs, ...Object.fromEntries(keys.map(k => [k, next[k]])) };
        invalidate("prefs");
      }
      return;
    }
    if (event.key !== ACKS_KEY) return;
    state.acks = loadAcks();
    recomputeAlerts();
    invalidate("alerts", "strategies");
  });
}

/** Marks an alert as seen, or takes that back. */
export function setAcked(alert: Alert, acked: boolean) {
  // The row leaves the open list: the rest close up over it.
  beforeLayout?.({ kind: "alerts" });
  const id = alertIdentity(alert);
  if (acked) state.acks.add(id);
  else state.acks.delete(id);
  saveAcks();
  recomputeAlerts();
  invalidate("alerts", "strategies");
}

/** Alerts still waiting for the operator, across the fleet. */
export function openAlerts(): Alert[] {
  return state.alerts.filter(alert => !alert.acked);
}

// ---------- controls sent from this console ----------

const ACTION_LIMIT = 12;

/** Records a control being sent; returns a function that records how it went. */
export function startAction(strategyId: string, what: string, payload: ControlPayload): (outcome: ControlAction["outcome"], detail?: string) => void {
  const strategy = state.strategies.get(strategyId);
  const action: ControlAction = { at: Date.now(), what, changes: strategy ? changesOf(strategy, payload) : [], outcome: "sending" };
  state.actions.set(strategyId, [action, ...(state.actions.get(strategyId) ?? [])].slice(0, ACTION_LIMIT));
  // A Stop supersedes both the outstanding request and any previous watch.
  const previous = state.pending.get(strategyId);
  previous?.settle?.("unconfirmed", "superseded by Stop");
  state.pending.delete(strategyId);
  state.inflight.set(strategyId, payload);
  invalidate("strategies");
  return (outcome, detail) => {
    action.outcome = outcome;
    action.detail = detail;
    // A Stop sent meanwhile took the slot: it stays until its own answer.
    if (outcome !== "sending" && state.inflight.get(strategyId) === payload) state.inflight.delete(strategyId);
    state.actions.set(strategyId, [...(state.actions.get(strategyId) ?? [])]);
    invalidate("strategies");
  };
}

export function setControlAccess(access: Access) {
  if (state.access === access) return;
  state.access = access;
  invalidate("strategies", "status");
}

// ---------- controls waiting for the strategy to confirm ----------

export function setPending(strategyId: string, pending: Pending | null) {
  const previous = state.pending.get(strategyId);
  // A Stop replaces a change still waiting to show: that one is not watched any more.
  if (pending && previous && previous !== pending) previous.settle?.("unconfirmed", "replaced by a later change");
  if (pending) state.pending.set(strategyId, pending);
  else state.pending.delete(strategyId);
  invalidate("strategies");
}

/** Whether a strategy's status shows the change that is pending for it. */
export function pendingDone(strategy: Strategy, pending: Pending): boolean {
  if (pending.session !== strategy.session_id) return false;
  if (pending.after != null && !(Number(strategy.received_unix_ms) > pending.after)) return false;
  if (pending.kind === "mode") {
    const mode = String(strategy.mode ?? "");
    return sameMode(mode, pending.mode);
  }
  return f.finite(strategy.drawdown_reduce) === pending.reduce && f.finite(strategy.drawdown_shutdown) === pending.shutdown;
}

// ---------- derived values ----------

export function severityOf(strategyId: string): Severity {
  return worstSeverity(state.alertsByStrategy.get(strategyId) ?? []);
}

/** How many of `strategies` are at each severity. */
export function countBySeverity(strategies: Iterable<Strategy>): Record<Severity, number> {
  const counts: Record<Severity, number> = { critical: 0, warning: 0, ok: 0 };
  for (const s of strategies) counts[severityOf(s.strategy_id)] += 1;
  return counts;
}

/**
 * The strategy's position when it holds one instrument; null with none or
 * several. Positions are per instrument and never summed across them (see
 * `docs/glossary.md`): two instruments on one base asset are still two.
 */
export function onlyPosition(strategy: Strategy): number | null {
  const positions = strategy.positions ?? [];
  if (positions.length !== 1) return null;
  const value = Number(positions[0].position);
  return Number.isFinite(value) ? value : null;
}

/** Markets the strategy trades on. */
export function tradedInstruments(strategy: Strategy | null | undefined): string[] {
  const set = new Set((strategy?.positions ?? []).map(p => p.instrument));
  for (const actor of strategy?.actors ?? []) if (actor.instrument) set.add(actor.instrument);
  return Array.from(set);
}

/**
 * Every market the strategy reads: traded ones first, then the references it
 * values them from (its status lists every feed it consumes).
 */
export function strategyInstruments(strategy: Strategy | null | undefined): string[] {
  const set = new Set(tradedInstruments(strategy));
  for (const feed of strategy?.feeds ?? []) if (feed.instrument) set.add(feed.instrument);
  return Array.from(set);
}

/** What is on screen that needs live books. */
export interface BookNeeds {
  /** The strategy whose page is open: the markets it trades. */
  strategy: string | null;
  /** The Instruments page: the workspace's markets. */
  workspace?: boolean;
  /** Every market a strategy trades, for the fair value against midpoint column. */
  everyTraded?: boolean;
}

/**
 * Instruments the stream must carry books for: only what is on screen. The
 * backend sends every client the books any of them asks for, so a book asked
 * for and not shown costs every page watching this backend, not just this one.
 */
export function wantedInstruments(needs: BookNeeds): Set<string> {
  const wanted = new Set(needs.workspace ? workspace().map(panel => panel.instrument) : []);
  const strategy = needs.strategy ? state.strategies.get(needs.strategy) : null;
  for (const instrument of tradedInstruments(strategy)) wanted.add(instrument);
  if (needs.everyTraded) {
    for (const other of state.strategies.values()) for (const instrument of tradedInstruments(other)) wanted.add(instrument);
  }
  return wanted;
}

/**
 * The strategies whose orders and fair values a ladder shows: one, on its own
 * page, or every one still reporting (a silent strategy's last orders may be
 * long gone from the book).
 */
export function contributing(strategyId?: string): Strategy[] {
  if (strategyId) {
    const one = state.strategies.get(strategyId);
    return one ? [one] : [];
  }
  const t = dataNow();
  return Array.from(state.strategies.values()).filter(s => telemetry(s, t).state !== "offline");
}

/** Fair values the strategies hold for an instrument (one strategy's, given its id). */
export function fairValuesFor(instrument: string, strategyId?: string) {
  const values: { value: number; actor: string; strategy: string }[] = [];
  for (const strategy of contributing(strategyId)) {
    for (const actor of strategy.actors ?? []) {
      if (actor.instrument !== instrument || !actor.fair_value_is_valid) continue;
      const value = Number(actor.fair_value_number ?? actor.fair_value);
      if (Number.isFinite(value)) values.push({ value, actor: actor.actor_id, strategy: strategy.strategy_id });
    }
  }
  return values;
}

// ---------- session-only view state ----------

/** Choices that last for the session only. */
export const ui = {
  healthFilter: null as Severity | null,
  /** Markets the strategies table is narrowed to; null for every one. */
  instrumentFilter: null as Set<string> | null,
  /** The strategy a market card shows orders and fair value for, when it is not every one. */
  cardStrategy: new Map<string, string>(),
  /** A zoom step chosen by hand for a market's grid, overriding the automatic one. */
  zoom: new Map<string, number>(),
  /** What the open log shows. */
  logFilter: "all" as LogFilter,
  /** The burst of errors a strategy's log points out, after its alert was followed: from `sinceMs` to `untilMs`. */
  logBurst: null as { id: string; sinceMs: number; untilMs: number } | null,
  /** The section a strategy's page opens at, when an alert led to it. */
  arriveAt: null as { id: string; section: StrategyTab } | null,
};

export const LOG_FILTERS = ["all", "errors", "fills", "orders"] as const;
export type LogFilter = (typeof LOG_FILTERS)[number];

export function setLogFilter(filter: LogFilter) {
  ui.logFilter = filter;
  ui.logBurst = null;
  invalidate("log", "prefs");
}

/** Points a strategy's log at the errors its burst alert is counting now; null lets go of them. */
export function showLogBurst(strategyId: string | null) {
  if (strategyId) ui.logFilter = "errors";
  ui.logBurst = strategyId ? { id: strategyId, sinceMs: dataNow() - ERROR_WINDOW_MS, untilMs: dataNow() } : null;
  invalidate("log", "prefs");
}

export function setInstrumentFilter(filter: Set<string> | null) {
  ui.instrumentFilter = filter;
  invalidate("prefs");
}

export function setCardStrategy(instrument: string, strategyId: string | null) {
  if (strategyId) ui.cardStrategy.set(instrument, strategyId);
  else ui.cardStrategy.delete(instrument);
  invalidate("prefs");
}

export function setZoom(instrument: string, step: number | null) {
  if (step == null) ui.zoom.delete(instrument);
  else ui.zoom.set(instrument, step);
  invalidate("prefs");
}

export function setHealthFilter(filter: Severity | null) {
  ui.healthFilter = filter;
  invalidate("prefs");
}
