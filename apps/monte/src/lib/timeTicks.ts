// Time axis ticks on round clock times (every 15 s, 1 min, 5 min, 1 h...),
// so labels read 08:10 / 08:15 / 08:20 rather than wherever the range
// happened to start. Times are UTC, like every clock in the app.

const SECOND = 1000;
const MINUTE = 60 * SECOND;
const HOUR = 60 * MINUTE;

const STEPS = [
  1 * SECOND, 2 * SECOND, 5 * SECOND, 10 * SECOND, 15 * SECOND, 30 * SECOND,
  1 * MINUTE, 2 * MINUTE, 5 * MINUTE, 10 * MINUTE, 15 * MINUTE, 30 * MINUTE,
  1 * HOUR, 2 * HOUR, 3 * HOUR, 6 * HOUR, 12 * HOUR, 24 * HOUR,
];

export interface TimeTicks {
  step: number;
  ticks: number[];
  /** Formats a tick: seconds shown only when the step is under a minute. */
  format: (t: number) => string;
}

/** Round ticks within [t0, t1], at most about `count` of them. */
export function timeTicks(t0: number, t1: number, count: number): TimeTicks {
  const span = Math.max(1, t1 - t0);
  const wanted = span / Math.max(1, count);
  const step = STEPS.find(s => s >= wanted) ?? Math.ceil(wanted / (24 * HOUR)) * 24 * HOUR;
  const ticks: number[] = [];
  for (let t = Math.ceil(t0 / step) * step; t <= t1; t += step) ticks.push(t);
  const seconds = step < MINUTE;
  // A tick a day or more apart names the day: every one would read 00:00.
  // Hourly ticks name the day at midnight, so a range of days reads as one.
  const format = step >= 24 * HOUR ? dayLabel
    : (t: number) => (step >= HOUR && t % (24 * HOUR) === 0 ? dayLabel(t) : new Date(t).toISOString().slice(11, seconds ? 19 : 16));
  return { step, ticks, format };
}

/** "08 Dec", in UTC like the times. */
export function dayLabel(t: number): string {
  return new Date(t).toLocaleDateString("en-GB", { day: "2-digit", month: "short", timeZone: "UTC" });
}

/** "08 Dec 14:05", for a moment in a range of several days. */
export function dayTimeLabel(t: number): string {
  return `${dayLabel(t)} ${new Date(t).toISOString().slice(11, 16)}`;
}
