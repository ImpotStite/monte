import type { SimulationInstrumentStats, SimulationSummary } from "../../lib/types.ts";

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
    if (!/^[\w-]{1,48}\.[\w.-]{1,80}$/.test(instrument)) throw new Error("Invalid instrument name.");
    if (!instruments.has(instrument)) throw new Error("The summary includes an instrument outside the simulation spec.");
    return [instrument, instrumentStats(stats)];
  }));
  const pnl = number(raw.pnl, "pnl");
  const result: SimulationSummary = { pnl, instr_stats };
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
