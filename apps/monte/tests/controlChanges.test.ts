import test from "node:test";
import assert from "node:assert/strict";
import { changesOf } from "../src/lib/controlPolicy.ts";

const strategy = { strategy_id: "s", mode: "Normal", drawdown_reduce: 150, drawdown_shutdown: 400, high_water_mark: 61.31 };

test("only the limit that changes is recorded, and off reads as off", () => {
  assert.deepEqual(changesOf(strategy, { command: "set_drawdown_params", drawdown_reduce: 200, drawdown_shutdown: 400 }),
    [{ label: "Reduce at", before: "150", after: "200" }]);
  assert.deepEqual(changesOf(strategy, { command: "set_drawdown_params", drawdown_reduce: 0, drawdown_shutdown: 400 }),
    [{ label: "Reduce at", before: "150", after: "off" }]);
});

test("a mode is recorded from the one it was in; a reset, only from what it was", () => {
  const [mode] = changesOf(strategy, { command: "set_mode", mode: "Stopped" });
  assert.equal(mode.before, "Normal");
  assert.equal(mode.after, "Stopped");
  assert.deepEqual(changesOf(strategy, { command: "reset_high_water_mark" }), [{ label: "High water mark reset", before: "61.31" }]);
});
