// Each strategy's health, and the backend connection's, minute by minute: the
// worst it was in each minute, for the strips of the last hour. The backend
// keeps no such history, so the console records it while it runs, and keeps
// it between launches so a restart does not empty the hour. Minutes it was
// not running, or had no data, stay unknown: drawn hatched, never as healthy.

import { sourceKey } from "./desktop.ts";
import type { Severity } from "./types.ts";

/** One bar per minute, this many of them. */
export const HEALTH_MINUTES = 60;
export const MINUTE_MS = 60_000;
/** The row for the console's own connection to the backend. */
export const BACKEND_KEY = "@backend";

export type Mark = Severity | "none";
/** Minute index (ms / 60 000) → the worst severity seen in it. */
export type Minutes = Record<number, Severity>;

const RANK: Record<Severity, number> = { critical: 0, warning: 1, ok: 2 };

export const minuteOf = (ms: number) => Math.floor(ms / MINUTE_MS);

/** Records a severity in its minute: a minute is only ever as good as its worst moment. */
export function mark(minutes: Minutes, minute: number, severity: Severity): void {
  const before = minutes[minute];
  if (before == null || RANK[severity] < RANK[before]) minutes[minute] = severity;
}

/** The last `count` minutes ending with the current one, oldest first. */
export function strip(minutes: Minutes | undefined, nowMinute: number, count = HEALTH_MINUTES): Mark[] {
  const out: Mark[] = [];
  for (let m = nowMinute - count + 1; m <= nowMinute; m++) out.push(minutes?.[m] ?? "none");
  return out;
}

/** Share of the known minutes that were healthy, or null when none is known. */
export function healthyShare(marks: Mark[]): number | null {
  const known = marks.filter(m => m !== "none");
  if (!known.length) return null;
  return known.filter(m => m === "ok").length / known.length;
}

/** Drops minutes older than the strip, in place. */
export function prune(minutes: Minutes, nowMinute: number, count = HEALTH_MINUTES): void {
  for (const key of Object.keys(minutes)) if (Number(key) <= nowMinute - count) delete minutes[Number(key)];
}

// What the console has recorded, kept in local storage.
const STORE_KEY = "monte.health.v2." + sourceKey;
const history = new Map<string, Minutes>();
let loaded = false;
let savedMinute = -1;

function load() {
  if (loaded) return;
  loaded = true;
  try {
    const raw = JSON.parse(window.localStorage.getItem(STORE_KEY) ?? "{}") as Record<string, Minutes>;
    for (const [key, minutes] of Object.entries(raw)) {
      if (minutes && typeof minutes === "object") history.set(key, minutes);
    }
  } catch {
    // A damaged record is only an hour of history: start again.
  }
}

/** Called once a second with each row's current severity. */
export function recordHealth(nowMs: number, rows: Iterable<[string, Severity]>): void {
  load();
  const minute = minuteOf(nowMs);
  for (const [key, severity] of rows) {
    const minutes = history.get(key) ?? {};
    mark(minutes, minute, severity);
    history.set(key, minutes);
  }
  // Saved once a minute, and when the minute's worst got worse is caught by the next save.
  if (minute !== savedMinute) {
    savedMinute = minute;
    for (const [key, minutes] of history) {
      prune(minutes, minute);
      if (!Object.keys(minutes).length) history.delete(key);
    }
    try {
      window.localStorage.setItem(STORE_KEY, JSON.stringify(Object.fromEntries(history)));
    } catch {
      // Storage full or refused: the strips still work for this run.
    }
  }
}

export function healthStrip(key: string, nowMs: number): Mark[] {
  load();
  return strip(history.get(key), minuteOf(nowMs));
}
