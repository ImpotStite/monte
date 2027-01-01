import type { SimulationEnteredMode, SimulationInstrumentStats, SimulationSummary } from "../../lib/types.ts";

export type RecordValue = Record<string, unknown>;
export function object(value: unknown, key: string): RecordValue {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error(`Invalid ${key}.`);
  return value as RecordValue;
}

export function text(value: unknown, key: string, limit = 120): string {
  if (typeof value !== "string" || !value.trim() || value.length > limit) {
    throw new Error(`Expected 1–${limit} characters for ${key}.`);
  }
  return value.trim();
}

function number(value: unknown, key: string, count = false): number {
  if (typeof value !== "number" || !Number.isFinite(value) || (count && (!Number.isSafeInteger(value) || value < 0))) {
    throw new Error(`Invalid or missing ${key}.`);
  }
  return value;
}

function close(a: number, b: number) {
  return Number.isFinite(b) && Math.abs(a - b) <= 1e-10 * Math.max(Math.abs(a), Math.abs(b), 1e-4);
}

const INSTRUMENT = /^[\w-]{1,48}\.[\w.-]{1,80}$/;

/** A map the simulator writes only when it has something to say. */
function optionalMap<T>(value: unknown, key: string, read: (item: unknown, name: string) => T, name = /^[^\n]{1,120}$/) {
  if (value == null) return undefined;
  const entries = Object.entries(object(value, key));
  if (entries.length > 256 || entries.some(([item]) => !name.test(item))) throw new Error(`Invalid ${key}.`);
  return entries.length ? Object.fromEntries(entries.map(([item, raw]) => [item, read(raw, item)])) : undefined;
}

function nonNegative(value: unknown, key: string) {
  const result = number(value, key);
  if (result < 0) throw new Error(`Invalid ${key}.`);
  return result;
}

function enteredMode(value: unknown, key: string): SimulationEnteredMode {
  const raw = object(value, key);
  return { at_ns: nonNegative(raw.at_ns, key), cause: text(raw.cause, key), reason: text(raw.reason, key, 1000) };
}

/** What kept the strategy from trading: figures alone would read as a full run. */
function interruptions(raw: RecordValue): Partial<SimulationSummary> {
  const found: Partial<SimulationSummary> = {
    ignore_drawdown_limits: raw.ignore_drawdown_limits === true || undefined,
    stopped_mode: raw.stopped_mode == null ? undefined : enteredMode(raw.stopped_mode, "stopped_mode"),
    reduce_position_mode: raw.reduce_position_mode == null ? undefined : enteredMode(raw.reduce_position_mode, "reduce_position_mode"),
    paused: optionalMap(raw.paused, "paused", item => {
      const pause = object(item, "paused");
      return { count: number(pause.count, "paused", true), seconds: nonNegative(pause.seconds, "paused") };
    }),
    missing_books: optionalMap(raw.missing_books, "missing_books", item => (
      { open_since_ns: nonNegative(object(item, "missing_books").open_since_ns, "missing_books") }), INSTRUMENT),
    silent_feeds: optionalMap(raw.silent_feeds, "silent_feeds", item => {
      const feed = object(item, "silent_feeds");
      return { holds: number(feed.holds, "silent_feeds", true), held_seconds: nonNegative(feed.held_seconds, "silent_feeds") };
    }, INSTRUMENT),
  };
  // Absent keys, not undefined ones: a run without alerts keeps the import ID it had.
  return Object.fromEntries(Object.entries(found).filter(([, value]) => value !== undefined));
}

function instrumentStats(value: unknown): SimulationInstrumentStats {
  const raw = object(value, "instrument statistics");
  const stats: SimulationInstrumentStats = {};
  const fills = number(raw.num_fills, "num_fills", true);
  const attempts = number(raw.num_submit_attempts, "num_submit_attempts", true);
  const rejects = number(raw.num_submit_rejects, "num_submit_rejects", true);
  const volume = number(raw.volume, "volume");
  const passive = number(raw.pass_volume, "pass_volume");
  if (volume < 0 || passive < 0 || passive > volume || rejects > attempts || (fills === 0) !== (volume === 0)) {
    throw new Error("Inconsistent fill, volume or submit counts.");
  }
  if (raw.aggr_volume != null) {
    const aggressive = number(raw.aggr_volume, "aggr_volume");
    if (aggressive < 0 || !close(volume, passive + aggressive)) throw new Error("Inconsistent passive and aggressive volume.");
  }
  for (const key of ["ending_position", "min_position", "max_position", "ending_mark_price"] as const) {
    if (raw[key] != null) stats[key] = number(raw[key], key);
  }
  for (const [key, total] of [["submit_reject_reasons", rejects], ["cancel_reject_reasons", raw.num_cancel_rejects]] as const) {
    const reasons = optionalMap(raw[key], key, count => number(count, key, true));
    if (!reasons) continue;
    if (Object.values(reasons).reduce((sum, count) => sum + count, 0) !== total) throw new Error("Inconsistent reject reasons.");
    stats[key] = reasons;
  }
  const { min_position: min, max_position: max, ending_position: end } = stats;
  if ((min != null && max != null && min > max) || (end != null && (
    (min != null && end < min) || (max != null && end > max)))) {
    throw new Error("Inconsistent position bounds.");
  }
  return { ...stats, volume, pass_volume: passive, num_fills: fills, num_submit_attempts: attempts, num_submit_rejects: rejects };
}

export function summary(value: unknown, instruments: Set<unknown>): SimulationSummary {
  const raw = object(value, "case summary");
  const entries = Object.entries(object(raw.instr_stats, "instr_stats"));
  if (!entries.length || entries.length > 256) throw new Error("Expected 1–256 instruments per case.");
  const instr_stats = Object.fromEntries(entries.map(([instrument, stats]) => {
    if (!INSTRUMENT.test(instrument)) throw new Error("Invalid instrument name.");
    if (!instruments.has(instrument)) throw new Error("The summary includes an instrument outside the simulation spec.");
    return [instrument, instrumentStats(stats)];
  }));
  const pnl = number(raw.pnl, "pnl");
  const result: SimulationSummary = { pnl, instr_stats, ...interruptions(raw) };
  const stats = Object.values(instr_stats);
  for (const key of ["num_fills", "num_submit_attempts", "num_submit_rejects"] as const) {
    number(stats.reduce((sum, item) => sum + item[key]!, 0), key, true);
  }
  if (raw.closed_usd != null && stats.every(item => item.ending_position != null && item.ending_mark_price != null)) {
    const marked = stats.reduce((sum, item) => sum + item.ending_position! * item.ending_mark_price!, 0);
    if (!close(number(raw.closed_usd, "closed_usd"), pnl - marked)) throw new Error("Inconsistent closed PnL and ending marks.");
  }
  if (raw.gas_quote != null || raw.pnl_after_gas != null) {
    const gas = number(raw.gas_quote, "gas_quote");
    const net = number(raw.pnl_after_gas, "pnl_after_gas");
    if (gas < 0 || !close(net, pnl - gas)) throw new Error("Inconsistent PnL after gas.");
    result.gas_quote = gas;
    result.pnl_after_gas = net;
  }
  return result;
}
