import { state } from "../../lib/store.ts";

/** A strategy's history over the range chosen for its charts, each point with its time in milliseconds. */
export function runPoints(strategyId: string) {
  const history = state.history.get(strategyId);
  if (!history?.points?.length) return { points: [], horizons: [] as number[] };
  const range = state.prefs.chartRange;
  const last = Number(history.points[history.points.length - 1].timestamp_ns) / 1e6;
  const from = range ? last - range : -Infinity;
  const points = history.points.map(p => ({ ...p, t: Number(p.timestamp_ns) / 1e6 })).filter(p => p.t >= from);
  return { points, horizons: history.horizons_seconds ?? [] };
}
