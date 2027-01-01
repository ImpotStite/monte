// The fleet's PnL over time, added up from each run's own history. Pure: the
// store holds the histories, the overview draws the result.

export interface RunPoint { t: number; v: number }

// A history's points are replaced, never edited, so each list is read once.
const read = new WeakMap<object, RunPoint[]>();

/** A run's PnL in time order, without the moments its mark was invalid. */
export function pnlPoints(points: readonly { timestamp_ns?: unknown; pnl?: unknown }[]): readonly RunPoint[] {
  const known = read.get(points);
  if (known) return known;
  const out: RunPoint[] = [];
  for (const point of points) {
    // Null is how the backend sends an invalid mark; Number(null) would read it as 0.
    if (point.pnl == null) continue;
    const t = Number(point.timestamp_ns) / 1e6;
    const v = Number(point.pnl);
    if (Number.isFinite(t) && Number.isFinite(v)) out.push({ t, v });
  }
  read.set(points, out);
  return out;
}

/** The last point at or before `t`, from `from` on; -1 before the first. */
function lastAt(points: readonly RunPoint[], t: number, from: number): number {
  let at = from;
  while (at + 1 < points.length && points[at + 1].t <= t) at++;
  return at;
}

/**
 * Several runs' PnL added up at `steps` even moments between `from` and `to`.
 * A run holds its last value between points. Before its first point it counts
 * as that first value: a run starts at zero, so a new one adds nothing before
 * it began, and one the backend met midway does not appear as a jump.
 */
export function sumRuns(runs: readonly (readonly RunPoint[])[], from: number, to: number, steps = 240): RunPoint[] {
  const known = runs.filter(run => run.length > 0);
  if (!known.length || !(to > from)) return [];
  const at = known.map(() => -1);
  const out: RunPoint[] = [];
  for (let i = 0; i <= steps; i++) {
    const t = from + ((to - from) * i) / steps;
    let v = 0;
    known.forEach((run, r) => {
      at[r] = lastAt(run, t, at[r]);
      v += run[Math.max(0, at[r])].v;
    });
    out.push({ t, v });
  }
  return out;
}

/**
 * Where a chart of the last `rangeMs` begins (0: everything): the range, or
 * the oldest point any run has when that is later.
 */
export function rangeStart(runs: readonly (readonly RunPoint[])[], now: number, rangeMs: number): number | null {
  const first = Math.min(...runs.map(run => run[0]?.t ?? Infinity));
  if (!Number.isFinite(first)) return null;
  return rangeMs ? Math.max(first, now - rangeMs) : first;
}

/** One run's last `spanMs` in at most `max` points, ending at its latest: a table's trend line. */
export function recentRun(run: readonly RunPoint[], now: number, spanMs: number, max = 60): RunPoint[] {
  let start = run.length;
  while (start > 0 && run[start - 1].t >= now - spanMs) start--;
  const recent = run.slice(start);
  if (recent.length <= max) return recent;
  const step = (recent.length - 1) / (max - 1);
  return Array.from({ length: max }, (_, i) => recent[Math.round(i * step)]);
}
