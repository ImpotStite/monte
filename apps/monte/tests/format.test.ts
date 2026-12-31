import test from "node:test";
import assert from "node:assert/strict";
import * as f from "../src/lib/format.ts";

test("signed amounts always carry their sign", () => {
  assert.equal(f.signed(12.345), "+12.35");
  assert.equal(f.signed(-0.5), "−0.50");
  assert.equal(f.signed(0), "0.00");
  assert.equal(f.signed(-0.001), "0.00");
  assert.equal(f.signed(null), "—");
});

test("a very small size does not read as none", () => {
  assert.equal(f.quantity(0.00003), "0.00003");
  assert.equal(f.quantity(0.00407), "0.00407");
  assert.equal(f.quantity(0.4139), "0.4139");
  assert.equal(f.quantity(0), "0");
});

test("a little gas does not read as none", () => {
  assert.equal(f.gasAmount("0.003"), "0.00300");
  assert.equal(f.gasAmount(0.0421), "0.0421");
  assert.equal(f.gasAmount("399.6"), "399.60");
  assert.equal(f.gasAmount(0), "0.00");
  assert.equal(f.gasAmount(null), "—");
});

test("compact quantities", () => {
  assert.equal(f.compact(1_014_326), "1M");
  assert.equal(f.compact(-2_500_000), "−2.5M");
  assert.equal(f.compact(12_345), "12.3K");
  assert.equal(f.compact(812), "812");
  assert.equal(f.compact(-9547.4), "−9,547");
  assert.equal(f.compact(0.25), "0.25");
  assert.equal(f.compact(0.001), "0.001");
  assert.equal(f.compact(0.00571778), "0.00572");
  assert.equal(f.compact(0), "0");
});

test("small prices keep five significant figures", () => {
  assert.equal(f.price(0.034233), "0.034233");
  assert.equal(f.price(97999.2), "97,999.20");
  assert.equal(f.price(1.23456), "1.2346");
});

test("instrument and strategy names", () => {
  assert.equal(f.plural(1, "alert"), "alert");
  assert.equal(f.plural(0, "alert"), "alerts");
  assert.equal(f.plural(2, "child", "children"), "children");
  assert.equal(f.strategyName("Strategy:demo-quoter-1"), "demo-quoter-1");
  assert.equal(f.modeLabel("ReducePosition"), "Reduce");
});

test("durations read naturally", () => {
  assert.equal(f.duration(42_000), "42s");
  assert.equal(f.duration(3 * 60_000 + 5_000), "3m 5s");
  assert.equal(f.duration(2 * 3_600_000 + 13 * 60_000), "2h 13m");
});

test("long hashes are shortened, short ones kept", () => {
  assert.equal(f.shortHash("0x1234567890abcdef1234"), "0x1234…1234");
  assert.equal(f.shortHash("0xabc"), "0xabc");
});

test("limits read off at 0, and log times keep milliseconds", () => {
  assert.equal(f.limit(0), "off");
  assert.equal(f.limit(250, 0), "250");
  assert.equal(f.limit(250), "250");
  // A small limit keeps its decimals, so it never reads as 0 (off).
  assert.equal(f.limit(0.4), "0.40");
  assert.equal(f.limit(150.5), "150.50");
  assert.equal(f.limit(null), "—");
  assert.equal(f.clockMs(Date.UTC(2026, 0, 2, 14, 3, 7, 412)), "14:03:07.412");
});

test("a countdown rounds up and stops at zero", () => {
  assert.equal(f.countdown(300_000), "5:00");
  assert.equal(f.countdown(59_100), "1:00");
  assert.equal(f.countdown(1), "0:01");
  assert.equal(f.countdown(-5), "0:00");
});
