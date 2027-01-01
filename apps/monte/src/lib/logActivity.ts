// How a log's lines fall over time: what the strip above the log draws, and
// the window of time chosen on it.

import { countsAsError } from "./health.ts";
import { timeTicks } from "./timeTicks.ts";
import type { LogLine } from "./types.ts";

export interface TimeWindow { from: number; to: number }

export interface Tally { lines: number; errors: number; warnings: number }

export interface ActivityBin extends TimeWindow, Tally {}

export const lineMs = (line: LogLine) => Number(line.timestamp_ns) / 1e6;

/** From its start up to, but not including, its end: a line on the edge of two bins is in one. */
export const inWindow = (at: number, { from, to }: TimeWindow) => at >= from && at < to;

/** A log of a few seconds is a few bars at the end of the strip, not a few wide ones across it. */
const FEWEST = 40;

/** The share of a log's lines, its oldest, that may be left off the strip. */
const STRAY = 0.02;

/**
 * Where the strip starts. A few old lines, a session's start and then hours
 * of silence, would press everything since into its last bars: they are left
 * off when that frees most of it. The list still has them.
 */
function startOf(times: number[]): number {
  const first = times[0];
  const last = times[times.length - 1];
  const settled = times[Math.floor(times.length * STRAY)];
  return last - first > 3 * (last - settled) && last > settled ? settled : first;
}

/**
 * The time a log covers, cut in about `count` equal bins on round clock
 * times: as lines arrive the last bin fills and new ones are added, and none
 * of the earlier ones changes what it counts, until the log outgrows `count`
 * and every bin gets wider.
 */
export function logBins(lines: readonly LogLine[], count: number): ActivityBin[] {
  const times = lines.map(lineMs).filter(at => at > 0).sort((a, b) => a - b);
  if (!times.length) return [];
  const first = startOf(times);
  const last = times[times.length - 1];
  const { step } = timeTicks(first, last, count);
  const bins: ActivityBin[] = [];
  const end = Math.floor(last / step) * step;
  for (let from = Math.min(Math.floor(first / step) * step, end - (FEWEST - 1) * step); from <= end; from += step) bins.push({ from, to: from + step, lines: 0, errors: 0, warnings: 0 });
  return bins;
}

/** Fill races are not errors, as everywhere else. */
function add(to: Tally, line: LogLine) {
  to.lines += 1;
  if (countsAsError(line)) to.errors += 1;
  else if (line.level === "warn") to.warnings += 1;
}

/** Counts `lines` in `bins`, which it fills. */
export function countInBins(bins: ActivityBin[], lines: readonly LogLine[]): ActivityBin[] {
  if (!bins.length) return bins;
  const start = bins[0].from;
  const step = bins[0].to - start;
  for (const line of lines) {
    const bin = bins[Math.floor((lineMs(line) - start) / step)];
    if (bin) add(bin, line);
  }
  return bins;
}

/** What a window holds. Not the sum of its bins: they may have become wider since it was chosen. */
export function countInWindow(lines: readonly LogLine[], window: TimeWindow): Tally {
  const tally: Tally = { lines: 0, errors: 0, warnings: 0 };
  for (const line of lines) if (inWindow(lineMs(line), window)) add(tally, line);
  return tally;
}

/** The bin a time falls in, or the first one after it; -1 past the last. */
export const binAfter = (bins: readonly TimeWindow[], at: number) => bins.findIndex(bin => bin.to > at);

/** The window two bins span, whichever of them the drag began at. */
export function spanOf(a: TimeWindow, b: TimeWindow): TimeWindow {
  return { from: Math.min(a.from, b.from), to: Math.max(a.to, b.to) };
}
