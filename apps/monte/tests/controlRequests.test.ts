import { test } from "node:test";
import assert from "node:assert/strict";
import { exactLimit } from "../src/lib/format.ts";
import { canConfirm } from "../src/lib/controlPolicy.ts";

Object.assign(globalThis, { __MONTE__: { controlsEnabled: true, backendLabel: "test" }, requestAnimationFrame: () => 1 });
const { dispatchControl, validRequest, recheckControls } = await import("../src/lib/controlRequests.ts");
const { state, pendingDone, applySnapshot, setDisconnected } = await import("../src/lib/store.ts");
const { controlReply } = await import("../src/lib/api.ts");
Object.assign(globalThis, { window: globalThis });
const strategy = { strategy_id: "test", session_id: "run", mode: "ReducePosition", drawdown: 5, received_unix_ms: Date.now() };
const stop = { command: "set_mode", mode: "Stopped" } as const;
const normal = { command: "set_mode", mode: "Normal" } as const;

test("ambiguous replies are never confirmations or safe to retry", () => {
  for (const [status, text] of [[502, '{"accepted":false}'], [503, ""], [200, "<html>"], [200, '{"accepted":true,"status":{}}']] as const) {
    assert.equal(controlReply("test", status, text).unknown, true);
  }
  assert.equal(controlReply("test", 403, "read-only").refused, "read-only");
  assert.equal(controlReply("test", 200, '{"accepted":false}').unknown, false);
});

test("recheck the consequences of changing limits without rounding", () => {
  const limits = { command: "set_drawdown_params", drawdown_reduce: 5.0001, drawdown_shutdown: 10 } as const;
  assert.equal(exactLimit(limits.drawdown_reduce), "5.0001");
  assert.equal(canConfirm(strategy, strategy, limits, true, () => true), true);
  for (const update of [{ drawdown: 6 }, { drawdown_shutdown: 20 }, { mode: "Normal" }, { session_id: "next" }]) {
    assert.equal(canConfirm(strategy, { ...strategy, ...update }, limits, true, () => true), false);
  }
});

test("Stop preempts Normal and a late reply cannot replace the watch", async () => {
  applySnapshot({ status: { connection: "connected" }, strategies: [strategy] });
  globalThis.fetch = async () => new Response("<html>");
  await recheckControls();
  assert.equal(validRequest(strategy, normal, 0), false);
  assert.equal(validRequest(strategy, stop, 0), true);
  globalThis.fetch = async () => new Response('{"accepted":false,"message":"strategy control request is missing strategy_id"}', { status: 502 });
  await recheckControls();
  let resolve!: (response: Response) => void;
  globalThis.fetch = () => new Promise(done => { resolve = done; });
  const slow = dispatchControl(strategy, normal, 0, "Normal");
  globalThis.fetch = async () => new Response('{"accepted":true}');
  assert.equal((await dispatchControl(strategy, stop, 0, "Stop")).outcome, "waiting");
  resolve(new Response('{"accepted":true}'));
  assert.equal((await slow).outcome, "superseded");
  const pending = state.pending.get("test")!;
  const stopped = { ...strategy, mode: "Stopped" };
  assert.equal(pendingDone(stopped, pending), false);
  assert.equal(pendingDone({ ...stopped, received_unix_ms: strategy.received_unix_ms + 1 }, pending), true);
  applySnapshot({ strategies: [{ ...stopped, session_id: "next" }] });
  assert.equal(state.pending.size, 0);
  assert.equal(validRequest(strategy, stop, 0), false);
  setDisconnected("lost", null);
  assert.equal(validRequest({ ...stopped, session_id: "next" }, { ...normal, mode: "ReducePosition" }, 0), false);
});

test("a missing reset reply stays unconfirmed even with zero drawdown", async () => {
  const fresh = { ...strategy, session_id: "third", pnl: 1, drawdown: 0 };
  applySnapshot({ status: { connection: "connected" }, strategies: [fresh] });
  state.access = "available";
  globalThis.fetch = async () => { throw new Error("offline"); };
  const reset = { command: "reset_high_water_mark" } as const;
  assert.equal((await dispatchControl(fresh, reset, 0, "Reset")).outcome, "changed");
  assert.equal((await dispatchControl(fresh, reset, state.connectionEpoch, "Reset")).outcome, "unknown");
  assert.equal(state.actions.get("test")![0].outcome, "unconfirmed");
});

test("missing and unsupported modes allow only emergency Stop", () => {
  for (const mode of [undefined, "Unexpected"]) {
    const current = { ...strategy, mode };
    applySnapshot({ status: { connection: "connected" }, strategies: [current] });
    state.access = "available";
    assert.equal(validRequest(current, normal, state.connectionEpoch), false);
    assert.equal(validRequest(current, stop, state.connectionEpoch), true);
  }
});
