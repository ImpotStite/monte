// Simulation results as the console reads them: the figures a case is judged
// by, worked out from what `strategy_simulation` wrote, and what the
// simulations pages have chosen to show (the cases to compare, the open tab).

import { useSyncExternalStore } from "react";
import { duration, nsToMs, plural, signed } from "./format.ts";
import { parseMarket, quoteOf } from "./market.ts";
import type { SimulationCase, SimulationDetail, SimulationFill, SimulationInstrumentStats } from "./types.ts";

export const SIM_TABS = ["performance", "fills", "activity", "live"] as const;
export type SimTab = (typeof SIM_TABS)[number];

/** Reserved for imports. These ids never go to the simulation API. */
export function isImported(id: string) {
  return /^local-[a-f0-9]{24}--[0-9]+$/.test(id);
}

/** The tab's title on the simulations pages: the case's name on its own page. */
export function simulationPageName(id: string | undefined): string {
  if (!id) return "Simulations";
  if (isImported(id)) return "Imported simulation";
  const name = id.split("--").pop() || id;
  return `${name} · Simulation`;
}

/** At most this many cases side by side: past four, the lines stop being told apart. */
export const COMPARE_LIMIT = 4;

/** A case's figures, added up over its instruments. */
export interface CaseFigures {
  pnl: number | null;
  /** PnL less gas, when the spec counted gas; otherwise the PnL. */
  net: number | null;
  gas: number | null;
  maxDrawdown: number | null;
  fills: number;
  /** Base quantity for imports, quote amount for backend runs. */
  volume: number | null;
  /** Share of the volume that rested on the book. */
  passiveShare: number | null;
  /** Share of submits the venue refused. */
  rejectRate: number | null;
  /** The furthest from flat the case went, on either side. */
  maxExposure: number | null;
  quote: string;
}

const num = (value: unknown): number | null => {
  const n = typeof value === "number" ? value : Number(value);
  return value == null || value === "" || !Number.isFinite(n) ? null : n;
};

function totals(stats: SimulationInstrumentStats[]) {
  let fills = 0, volume = 0, passive = 0, submits = 0, rejects = 0;
  let exposure: number | null = null;
  for (const s of stats) {
    fills += num(s.num_fills) ?? 0;
    volume += num(s.volume) ?? 0;
    passive += num(s.pass_volume) ?? 0;
    submits += num(s.num_submit_attempts) ?? 0;
    rejects += num(s.num_submit_rejects) ?? 0;
    const lo = num(s.min_position);
    const hi = num(s.max_position);
    if (lo != null || hi != null) exposure = Math.max(exposure ?? 0, Math.abs(lo ?? 0), Math.abs(hi ?? 0));
  }
  return { fills, volume, passive, submits, rejects, exposure };
}

export function caseFigures(sim: SimulationCase): CaseFigures {
  const stats = Object.values(sim.summary?.instr_stats ?? {});
  const t = totals(stats);
  const local = isImported(sim.id);
  const quotes = local ? new Set(sim.instruments.map(name => parseMarket(name).quote)) : null;
  const distinctUnits = local && stats.length > 1;
  const pnl = num(sim.summary?.pnl);
  const gas = num(sim.summary?.gas_quote);
  const afterGas = num(sim.summary?.pnl_after_gas);
  return {
    pnl,
    net: afterGas ?? pnl,
    gas,
    maxDrawdown: num(sim.max_drawdown),
    fills: t.fills,
    volume: distinctUnits ? null : t.volume,
    passiveShare: !distinctUnits && t.volume > 0 ? t.passive / t.volume : null,
    rejectRate: t.submits > 0 ? t.rejects / t.submits : null,
    // Positions in different instruments do not add up; one instrument's is the figure.
    maxExposure: stats.length === 1 && (!local || (stats[0].min_position != null && stats[0].max_position != null)) ? t.exposure : null,
    quote: quotes ? (quotes.size === 1 ? [...quotes][0] : "") : quoteOf(sim.instruments ?? []),
  };
}

export interface CaseAlert { key: string; text: string; /** The strategy stopped trading before the run ended. */ early?: boolean }

const PAUSES: Record<string, string> = {
  feeds_invalid: "a feed was missing, crossed or silent",
  pnl_marks_invalid: "a PnL mark was invalid, or just valid again",
  outside_trading_hours: "outside trading hours",
};

/**
 * What to know before reading a case's figures: why the strategy stopped
 * trading, and what it traded without. Empty for a case that ran throughout.
 */
export function caseAlerts(sim: Pick<SimulationCase, "summary">): CaseAlert[] {
  const { stopped_mode: stopped, reduce_position_mode: reduced, missing_books, silent_feeds, ignore_drawdown_limits } = sim.summary ?? {};
  const at = (ns: number) => {
    const ms = nsToMs(ns);
    return ms == null ? "an unknown time" : `${new Date(ms).toISOString().slice(0, 19).replace("T", " ")} UTC`;
  };
  const alerts: CaseAlert[] = [];
  if (reduced) alerts.push({ key: "reduced", text: `Only reduced its position from ${at(reduced.at_ns)}: ${reduced.reason}.` });
  if (stopped) alerts.push({ key: "stopped", early: true, text: `Entered Stopped mode at ${at(stopped.at_ns)}: ${stopped.reason}.` });
  for (const [instrument, book] of Object.entries(missing_books ?? {})) {
    alerts.push({ key: `book-${instrument}`, early: true, text: `Lost the ${instrument} book at ${at(book.open_since_ns)} and never got it back, so it stopped trading.` });
  }
  for (const [instrument, feed] of Object.entries(silent_feeds ?? {})) {
    alerts.push({ key: `silent-${instrument}`, text: `${instrument} went silent ${feed.holds} ${plural(feed.holds, "time")}, which paused trading for ${pauseTime(feed.held_seconds)}.` });
  }
  if (ignore_drawdown_limits) alerts.push({ key: "limits", text: "Ran with the drawdown limits off." });
  return alerts;
}

/** Short pauses keep their decimals: "0.07s", "12.4s", then "3m 20s". */
function pauseTime(seconds: number): string {
  return seconds < 60 ? `${Number(seconds.toPrecision(3))}s` : duration(seconds * 1000);
}

/** Time the case could send no new order, without being in Stopped mode. Null when the summary predates it or has none. */
export function casePauses(sim: Pick<SimulationCase, "summary" | "start_ns" | "end_ns">) {
  const entries = Object.entries(sim.summary?.paused ?? {});
  if (!entries.length) return null;
  const seconds = entries.reduce((sum, [, pause]) => sum + pause.seconds, 0);
  return {
    time: pauseTime(seconds),
    share: sim.end_ns > sim.start_ns ? seconds * 1e9 / (sim.end_ns - sim.start_ns) : null,
    causes: entries.map(([cause, pause]) => `${pauseTime(pause.seconds)} in ${pause.count} ${plural(pause.count, "pause")}: ${PAUSES[cause] ?? reasonLabel(cause).toLowerCase()}`),
  };
}

/** Why the venue refused a case's requests, most frequent first. */
export function rejectReasons(sim: Pick<SimulationCase, "summary">): { reason: string; submits: number; cancels: number }[] {
  const rows = new Map<string, { reason: string; submits: number; cancels: number }>();
  for (const stats of Object.values(sim.summary?.instr_stats ?? {})) {
    for (const [key, reasons] of [["submits", stats.submit_reject_reasons], ["cancels", stats.cancel_reject_reasons]] as const) {
      for (const [reason, count] of Object.entries(reasons ?? {})) {
        const row = rows.get(reason) ?? { reason, submits: 0, cancels: 0 };
        row[key] += count;
        rows.set(reason, row);
      }
    }
  }
  return [...rows.values()].sort((a, b) => b.submits + b.cancels - a.submits - a.cancels);
}

/**
 * Time since a case's start, for cases compared from their own starts:
 * "+1d 04h", "+6h 30m", "+12m". Not a clock time, so no zone.
 */
export function sinceStart(ms: number): string {
  const minutes = Math.max(0, Math.floor(ms / 60_000));
  const hours = Math.floor(minutes / 60);
  const days = Math.floor(hours / 24);
  const pad = (n: number) => String(n).padStart(2, "0");
  if (days) return `+${days}d ${pad(hours % 24)}h`;
  if (hours) return `+${hours}h ${pad(minutes % 60)}m`;
  return `+${minutes}m`;
}

/** An amount with the currency it is in: "+12.40 USDC". */
export function quoted(value: number | null, quote: string): string {
  const text = signed(value, 2);
  return value == null || !Number.isFinite(value) || !quote ? text : `${text} ${quote}`;
}

const precise = new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 8, signDisplay: "exceptZero" });

export function caseAmount(value: number | null, quote: string, local: boolean) {
  if (!local || value == null) return quoted(value, quote);
  const amount = value && Math.abs(value) < 1e-8 ? value.toExponential(3) : precise.format(value);
  return `${amount.replace(/^-/, "−")} ${quote || "· Unit unavailable"}`;
}

/** Empty means the imported cases have comparable declared conditions. */
export function comparisonWarning(cases: SimulationCase[]): string {
  const first = cases[0];
  if (!first) return "";
  if (!isImported(first.id)) {
    if (cases.some(sim => sim.run_id !== first.run_id || sim.instruments.join(",") !== first.instruments.join(","))) {
      return "Different backend runs or instruments.";
    }
    return "";
  }
  if (cases.some(sim => !sim.replay)) return "Reimport these cases to verify replay conditions.";
  if (cases.some(sim => (sim.replay?.phase ?? "unspecified") !== (first.replay?.phase ?? "unspecified"))) {
    return "Different research phases. Keep training and evaluation results separate.";
  }
  if (cases.some(sim => sim.instruments.join(",") !== first.instruments.join(","))) return "Different instruments.";
  if (cases.some(sim => sim.replay!.start !== first.replay!.start || sim.replay!.end !== first.replay!.end)) {
    return "Different time windows.";
  }
  if (!caseFigures(first).quote) return "The PnL unit is mixed or unknown.";
  if (cases.some(sim => sim.replay!.conditions !== first.replay!.conditions)) {
    return "Different replay conditions. Check fees, data, simulator settings and starting positions.";
  }
  return "";
}

/** The position after each fill, from flat: the states do not carry it. */
export function positionPath(fills: readonly SimulationFill[], instrument: string, startMs: number): { t: number; v: number }[] {
  let position = 0;
  const path = [{ t: startMs, v: 0 }];
  for (const fill of fills) {
    if (fill.instrument !== instrument) continue;
    position += (fill.side === "buy" ? 1 : -1) * (num(fill.size) ?? 0);
    path.push({ t: fill.timestamp_ns / 1e6, v: position });
  }
  return path;
}

/** The fills inside [from, to] ms. Fills are in time order. */
export function fillsBetween(fills: readonly SimulationFill[], from: number, to: number): SimulationFill[] {
  return fills.filter(fill => {
    const t = fill.timestamp_ns / 1e6;
    return t >= from && t <= to;
  });
}

/** A window of `span` ms around `center`, kept inside [start, end]. */
export function windowAround(center: number, span: number, start: number, end: number): { from: number; to: number } {
  if (span <= 0 || span >= end - start) return { from: start, to: end };
  const from = Math.min(Math.max(start, center - span / 2), end - span);
  return { from, to: from + span };
}

/** A reason as the venue code names it, in words: "post_only_would_cross" → "Post only would cross". */
export function reasonLabel(reason: string): string {
  const words = reason.replace(/[_-]+/g, " ").trim();
  return words ? words[0].toUpperCase() + words.slice(1) : "Unknown";
}

/** The case a compare id names, in a list of runs. */
export function caseById<T extends { cases: SimulationCase[] }>(runs: readonly T[], id: string): SimulationCase | undefined {
  for (const run of runs) for (const sim of run.cases) if (sim.id === id) return sim;
  return undefined;
}

/** Which tabs a case has: the live comparison only when a live run covers it. */
export function tabsFor(sim: Pick<SimulationDetail, "live" | "has_live"> | undefined): SimTab[] {
  return SIM_TABS.filter(tab => tab !== "live" || Boolean(sim?.live || sim?.has_live));
}

// ---------- What the pages chose to show ----------

export const COMPARE_VIEWS = ["table", "bars"] as const;
export type CompareView = (typeof COMPARE_VIEWS)[number];

export type SimulationSource = "local" | "backend";

interface SimView {
  source?: SimulationSource;
  baseline?: string;
  /** Undefined for recent runs, null for the index, otherwise a hypothesis key. */
  history?: string | null;
  /** Cases ticked for comparison, in the order they were ticked. */
  compare: string[];
  /** The figures as a table, or as bars to read sizes at a glance. */
  compareView: CompareView;
  tab: SimTab;
}

const view: SimView = { compare: [], compareView: "table", tab: "performance" };
let version = 0;
const listeners = new Set<() => void>();

function changed() {
  version += 1;
  for (const listener of listeners) listener();
}

function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

/** Re-renders the caller when the cases to compare or the tab change. */
export function useSimView(): SimView {
  useSyncExternalStore(subscribe, () => version);
  return view;
}

export function simView(): Readonly<SimView> {
  return view;
}

/**
 * Each compared case keeps its colour while it stays ticked: unticking one
 * never repaints the others. A new one takes the first colour free.
 */
const slots = new Map<string, number>();

export function setSimulationSource(source: SimulationSource) {
  if (view.source === source) return;
  view.source = source;
  if (view.compare.length) setCompare([]);
  else changed();
}

export function setCompare(ids: string[]) {
  const next = Array.from(new Set(ids)).filter(id => isImported(id) === isImported(ids[0])).slice(0, COMPARE_LIMIT);
  if (next.join(",") === view.compare.join(",")) return;
  for (const id of Array.from(slots.keys())) if (!next.includes(id)) slots.delete(id);
  for (const id of next) {
    if (slots.has(id)) continue;
    const taken = new Set(slots.values());
    let slot = 0;
    while (taken.has(slot)) slot += 1;
    slots.set(id, slot);
  }
  if (next.length) view.source = isImported(next[0]) ? "local" : "backend";
  if (view.baseline && !next.includes(view.baseline)) view.baseline = undefined;
  view.compare = next;
  changed();
}

export function setBaseline(id?: string) {
  const next = id && view.compare.includes(id) ? id : undefined;
  if (next === view.baseline) return;
  view.baseline = next;
  changed();
}

export function setHistory(key?: string | null) {
  if (key === view.history) return;
  view.history = key;
  changed();
}

export function setCompareView(value: CompareView) {
  if (value === view.compareView) return;
  view.compareView = value;
  changed();
}

/** A compared case's colour, fixed while it is ticked. */
export function compareColor(id: string): string {
  return `var(--compare-${(slots.get(id) ?? 0) + 1})`;
}

/** The fourth colour is the closest to another: its line is dashed as well. */
export function compareDashed(id: string): boolean {
  return slots.get(id) === COMPARE_LIMIT - 1;
}

/** Ticks or unticks a case; a fifth is refused, so the four already chosen stay. */
export function toggleCompare(id: string): boolean {
  if (view.compare.includes(id)) {
    setCompare(view.compare.filter(other => other !== id));
    return true;
  }
  if (view.compare.length && isImported(id) !== isImported(view.compare[0])) {
    setCompare([id]);
    return true;
  }
  if (view.compare.length >= COMPARE_LIMIT) return false;
  setCompare([...view.compare, id]);
  return true;
}

export function setSimTab(tab: SimTab) {
  if (tab === view.tab) return;
  view.tab = tab;
  changed();
}

/** One step of the PnL taken apart: what it adds (or takes, negative). */
export interface PnlPart { key: string; label: string; value: number; note: string }

/**
 * The case's PnL in the order it is earned and spent, each part signed, gas
 * last when there is any. Null when the simulator did not take it apart.
 * The parts add up to the net: PnL less gas.
 */
export function pnlParts(sim: Pick<SimulationDetail, "breakdown" | "summary">): PnlPart[] | null {
  const b = sim.breakdown;
  if (!b) return null;
  const parts: PnlPart[] = [
    { key: "spread", label: "Spread captured", value: b.spread, note: "The edge quoted against the fair value, at each fill" },
    { key: "adverse", label: "Adverse selection", value: -b.adverse, note: "What the price took back within 16s of the fills" },
    { key: "fees", label: "Fees", value: -b.fees, note: "Maker and taker fees paid, less rebates" },
    { key: "inventory", label: "Inventory", value: b.inventory, note: "Holding the position through the price's moves" },
  ];
  if (sim.summary.gas_quote) parts.push({ key: "gas", label: "Gas", value: -sim.summary.gas_quote, note: "Paid on chain to send the orders" });
  return parts;
}

/**
 * The PnL made on each UTC day of the run: the day's last state less the
 * previous day's (the first day starts from zero). The first and last days
 * may be partial.
 */
export function dailyPnl(states: readonly { timestamp_ns: number; pnl: number }[]): { day: number; pnl: number; partial: boolean }[] {
  const DAY = 86_400_000;
  const days: { day: number; pnl: number; partial: boolean }[] = [];
  if (!states.length) return days;
  const first = states[0].timestamp_ns / 1e6;
  const last = states[states.length - 1].timestamp_ns / 1e6;
  let previous = 0;
  let current: { day: number; close: number } | null = null;
  const close = () => {
    if (!current) return;
    const partial = current.day < first || current.day + DAY > last + 1;
    days.push({ day: current.day, pnl: current.close - previous, partial });
    previous = current.close;
  };
  for (const s of states) {
    const day = Math.floor(s.timestamp_ns / 1e6 / DAY) * DAY;
    if (current && current.day !== day) close();
    if (!current || current.day !== day) current = { day, close: s.pnl };
    else current.close = s.pnl;
  }
  close();
  return days;
}
