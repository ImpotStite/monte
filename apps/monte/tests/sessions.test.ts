import { test } from "node:test";
import assert from "node:assert/strict";
import { applySnapshot, backendAlive, dataLive, waitingForStrategies, setAcked, state, replaceLog, applyLog, sample } from "../src/lib/store.ts";
import { invalidateLogReads, loadLog } from "../src/lib/log.ts";

Object.assign(globalThis, { requestAnimationFrame: () => 1 });
const status = { connection: "connected" };
const example = { strategy_id: "example", session_id: "one", mode: "Stopped", received_unix_ms: Date.now() };
const modeAlert = () => state.alerts.find(a => a.key === "example|mode")!;

test("reachability alone never makes the fleet live", () => {
  backendAlive();
  applySnapshot({ books: [] });
  assert.equal(dataLive(), false);
  assert.equal(state.connection.lastEventMs, null);
  applySnapshot({ status: { ...status, environment: "mock" }, strategies: [example] });
  assert.equal(dataLive(), true);
  assert.equal(state.environment, "Mock");
  applySnapshot({ status, strategies: [example] });
  assert.equal(state.environment, "Unknown");
});

test("a resolved alert can recur immediately, also across restarts", () => {
  setAcked(modeAlert(), true);
  assert.ok(modeAlert().acked);
  applySnapshot({ strategies: [{ ...example, mode: "Normal" }] });
  applySnapshot({ strategies: [example] });
  assert.equal(modeAlert().acked, false);
  setAcked(modeAlert(), true);
  applySnapshot({ strategies: [{ ...example, session_id: "two" }] });
  assert.equal(modeAlert().acked, false);
});

test("log backfill fills gaps and retains overlapping streamed lines exactly once", () => {
  applyLog({ strategy_id: "example", lines: [{ id: 2 }, { id: 4, text: "live" }] });
  replaceLog("example", [{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }, { id: 5 }]);
  assert.deepEqual(state.logs.get("example")?.map(line => line.id), [1, 2, 3, 4, 5]);
  assert.equal(state.logs.get("example")?.[3].text, "live");
});

test("a pause is not a change of mode: who set it stands", () => {
  const id = "paused";
  const change = (n: number, from: string, to: string, reason: string) =>
    ({ id: n, kind: "mode_change", level: "info", text: "", message: reason, mode_change: { from, to, reason } });
  applyLog({ strategy_id: id, lines: [change(1, "Normal", "ReducePosition", "control_command")] });
  applyLog({ strategy_id: id, lines: [change(2, "ReducePosition", "ReducePositionPaused", "pnl_marks_invalid"), change(3, "ReducePositionPaused", "ReducePosition", "pnl_marks_valid")] });
  assert.equal(state.modeChanges.get(id)?.manual, true);
  applyLog({ strategy_id: id, lines: [change(4, "ReducePosition", "Stopped", "drawdown_shutdown")] });
  assert.equal(state.modeChanges.get(id)?.manual, false);
});

test("the age of a mode does not depend on the bot's clock", () => {
  for (const skewMs of [-3_600_000, 3_600_000]) {
    const id = `skewed${skewMs}`;
    const received = Date.now();
    applyLog({ strategy_id: id, lines: [{ id: 1, kind: "mode_change", level: "error", text: "", timestamp_ns: (received + skewMs - 60_000) * 1e6,
      message: "drawdown", mode_change: { from: "Normal", to: "Stopped", reason: "drawdown_shutdown" } }] });
    applySnapshot({ status, strategies: [{ strategy_id: id, mode: "Stopped", received_unix_ms: received, timestamp_ns: (received + skewMs) * 1e6 }] });
    const { since } = state.alerts.find(a => a.key === `${id}|mode`)!;
    assert.ok(Math.abs(received - 60_000 - since!) < 1000, `${skewMs}: ${received - since!}`);
  }
});

test("an alert began when it did, however long the console is disconnected", () => {
  const id = "frozen";
  const received = Date.now();
  applyLog({ strategy_id: id, lines: [{ id: 1, kind: "mode_change", level: "error", text: "", timestamp_ns: (received - 60_000) * 1e6,
    message: "drawdown", mode_change: { from: "Normal", to: "Stopped", reason: "drawdown_shutdown" } }] });
  applySnapshot({ status, strategies: [{ strategy_id: id, mode: "Stopped", pnl_mark_valid: false, received_unix_ms: received, timestamp_ns: received * 1e6 }] });
  const began = () => state.alerts.filter(a => a.strategyId === id).map(a => [a.key, a.since]);
  const before = began();
  assert.equal(before.length, 2);
  const { now: clock } = Date;
  const { connection } = state;
  try {
    state.connection = { ...connection, state: "down" };
    for (const minutes of [1, 10]) {
      Date.now = () => received + minutes * 60_000;
      sample();
      assert.deepEqual(began(), before);
    }
  } finally {
    Date.now = clock;
    state.connection = connection;
  }
});

test("a backend that restarted starts the log again", () => {
  const at = (id: number, s: number) => ({ id, timestamp_ns: s * 1e9 });
  applyLog({ strategy_id: "restarted", lines: [at(900, 10), at(901, 11)] });
  // Its first lines are numbered as if they were long past.
  applyLog({ strategy_id: "restarted", lines: [at(1, 30), at(2, 31)] });
  assert.deepEqual(state.logs.get("restarted")?.map(line => line.id), [1, 2]);
  applyLog({ strategy_id: "refetched", lines: [at(900, 10)] });
  replaceLog("refetched", [at(1, 30), at(2, 31)]);
  assert.deepEqual(state.logs.get("refetched")?.map(line => line.id), [1, 2]);
  // A short log: the new lines reuse the numbers of the old ones, and go past them.
  applyLog({ strategy_id: "short", lines: [at(1, 10), at(2, 11)] });
  applyLog({ strategy_id: "short", lines: [{ ...at(1, 30), level: "error" }, at(3, 31)] });
  assert.deepEqual(state.logs.get("short")?.map(line => line.timestamp_ns), [30e9, 31e9]);
  assert.equal(state.unreadErrors.get("short"), 1);
  // The stream was first, then the whole log is read.
  applyLog({ strategy_id: "both", lines: [at(4, 10)] });
  applyLog({ strategy_id: "both", lines: [at(6, 32)] });
  replaceLog("both", [at(4, 30), at(6, 32)]);
  assert.deepEqual(state.logs.get("both")?.map(line => line.timestamp_ns), [30e9, 32e9]);
});

test("log recovery counts each missed error once and preserves the newest mode", () => {
  const id = "recovered";
  applyLog({ strategy_id: id, lines: [{ id: 2 }, { id: 6, text: "strategy mode Normal -> Stopped: latest" }] });
  const lines = [
    { id: 1, level: "error" }, { id: 3, level: "error" }, { id: 4, text: "new session" },
    { id: 5, level: "error", text: "strategy mode Stopped -> Normal: older" }, { id: 6 },
  ];
  replaceLog(id, lines);
  replaceLog(id, lines);
  assert.equal(state.unreadErrors.get(id), 1);
  assert.equal(state.errorTimes.get(id)?.length, 1);
  assert.equal(state.modeChanges.get(id)?.reason, "latest");
  replaceLog(id, [{ id: 7, text: "new session" }]);
  assert.equal(state.modeChanges.has(id), false);
});

test("reopening books reuses a stored log but a dropped stream invalidates outstanding reads", async t => {
  let reply!: (r: Response) => void;
  const fetch = t.mock.method(globalThis, "fetch", async () => new Response('{"lines":[{"id":2}]}'));
  fetch.mock.mockImplementationOnce(() => new Promise<Response>(resolve => { reply = resolve; }));
  const old = loadLog("reconnect");
  invalidateLogReads();
  await loadLog("reconnect");
  reply(new Response('{"lines":[{"id":8}]}'));
  await old;
  await loadLog("reconnect");
  assert.equal(fetch.mock.callCount(), 2);
  assert.deepEqual(state.logs.get("reconnect")?.map(line => line.id), [2]);
  assert.equal(state.logStatus.get("reconnect"), "ready");
});

test("old log responses are ignored and a failed fetch is retryable", async () => {
  let reply!: (r: Response) => void;
  globalThis.fetch = () => new Promise(resolve => { reply = resolve; });
  const slow = loadLog("example");
  applySnapshot({ strategies: [{ ...example, session_id: "three" }] });
  reply(new Response('{"lines":[{"id":7}]}'));
  await slow;
  assert.equal(state.logs.has("example"), false);
  globalThis.fetch = async () => new Response("offline", { status: 503 });
  await loadLog("example");
  assert.equal(state.logStatus.get("example"), "error");
  globalThis.fetch = async () => new Response('{"lines":[]}');
  await loadLog("example");
  assert.equal(state.logStatus.get("example"), "ready");
});

test("repeated publications skip fleet invalidation without hiding nested changes", () => {
  const snapshot = { status, strategies: [{ ...example, timestamp_ns: 123, feeds: [{ instrument: "test", valid: true }] }] };
  assert.equal(applySnapshot(snapshot), true);
  assert.equal(applySnapshot(structuredClone(snapshot)), false);
  const changed = structuredClone(snapshot);
  changed.strategies[0].feeds[0].valid = false;
  assert.equal(applySnapshot(changed), true);
  assert.equal(state.strategies.get("example")?.feeds?.[0].valid, false);
  applySnapshot({ status, strategies: [] });
  assert.equal(state.strategies.size, 0);
});

test("a connected viewer can be empty until the first strategy arrives", () => {
  applySnapshot({ status: { ...status, message: "waiting for open ladders" }, strategies: [] });
  assert.equal(dataLive(), true);
  assert.equal(waitingForStrategies(), true);
  assert.equal(state.environment, "Unknown");
  applySnapshot({ status, strategies: [example] });
  assert.equal(waitingForStrategies(), false);
  applySnapshot({ status: { connection: "disconnected" }, strategies: [] });
  assert.equal(waitingForStrategies(), false);
});

test("data transport ignores a retired event source", async t => {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  const { createStream } = await import("../src/lib/api.ts");
  const sources: EventTarget[] = [];
  class Source extends EventTarget {
    constructor() { super(); sources.push(this); }
    close() {}
  }
  Object.assign(globalThis, { EventSource: Source, window: globalThis });
  let calls = 0;
  const stream = createStream({ snapshot() { calls++; }, log() {}, instruments() {} });
  const receive = (source: EventTarget) => source.dispatchEvent(new MessageEvent("snapshot", { data: "{}" }));
  try {
    stream.open([]);
    stream.open(["test"]);
    // Switching books waits for the selection to settle before replacing the stream.
    assert.equal(sources.length, 1);
    t.mock.timers.tick(400);
    assert.equal(sources.length, 2);
    receive(sources[0]);
    assert.equal(calls, 0);
    receive(sources[1]);
    assert.equal(calls, 1);
  } finally {
    stream.close();
  }
  receive(sources[1]);
  assert.equal(calls, 1);
});
