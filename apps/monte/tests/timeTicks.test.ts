import { test } from "node:test";
import assert from "node:assert/strict";
import { timeTicks } from "../src/lib/timeTicks.ts";

const at = (hhmmss: string) => Date.parse(`2026-12-07T${hhmmss}Z`);

test("ticks fall on round clock times", () => {
  const { ticks, step, format } = timeTicks(at("08:03:17"), at("08:41:02"), 5);
  assert.equal(step, 10 * 60e3);
  assert.deepEqual(ticks.map(format), ["08:10", "08:20", "08:30", "08:40"]);
});

test("short windows show seconds", () => {
  const { ticks, format } = timeTicks(at("08:00:07"), at("08:01:07"), 4);
  assert.deepEqual(ticks.map(format), ["08:00:15", "08:00:30", "08:00:45", "08:01:00"]);
});

test("never more ticks than asked for, give or take one", () => {
  for (const span of [30e3, 5 * 60e3, 47 * 60e3, 5 * 3600e3, 3 * 86400e3]) {
    const t0 = at("08:03:17");
    const { ticks } = timeTicks(t0, t0 + span, 4);
    assert.ok(ticks.length >= 2 && ticks.length <= 5, `${span}: ${ticks.length}`);
  }
});

test("timeTicks names the day for daily ticks and at midnight", () => {
  const day = (text: string) => Date.parse(`2026-12-${text}Z`);
  const daily = timeTicks(day("01T00:00:00"), day("08T00:00:00"), 4);
  assert.ok(daily.ticks.map(daily.format).every(label => /^\d\d [A-Z][a-z]{2}$/.test(label)));
  const hourly = timeTicks(day("01T18:00:00"), day("02T06:00:00"), 4);
  assert.ok(hourly.ticks.map(hourly.format).includes("02 Dec"));
  assert.ok(hourly.ticks.map(hourly.format).includes("18:00"));
});
