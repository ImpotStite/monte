import { test } from "node:test";
import assert from "node:assert/strict";

// The store reads the page and its storage at load.
const g = globalThis as Record<string, unknown>;
g.window ??= { location: { host: "test", hash: "", search: "" }, matchMedia: () => ({ matches: false, addEventListener() {} }), addEventListener() {}, setTimeout, clearTimeout, setInterval, clearInterval };
g.requestAnimationFrame ??= (fn: () => void) => setTimeout(fn, 0);
g.cancelAnimationFrame ??= () => {};
g.localStorage ??= { getItem: () => null, setItem() {}, removeItem() {} };
const store = await import("../src/lib/store.ts");
const { state } = store;
import { nameView } from "../src/lib/instrumentViews.ts";
import type { Strategy } from "../src/lib/types.ts";

const strategy = {
  strategy_id: "s1",
  actors: [{ actor_id: "a", instrument: "KURU.MONUSDC" }],
  positions: [{ instrument: "KURU.MONUSDC", position: 1 }],
  feeds: [{ instrument: "KURU.MONUSDC" }, { instrument: "BINANCE.MONUSDT" }, { instrument: "OKX.MONUSDT" }],
} as unknown as Strategy;
state.strategies.set("s1", strategy);

test("the stream asks only for the books on screen", () => {
  store.setWorkspace([{ instrument: "BINANCE.BTCUSDT" }]);
  const wanted = (needs: Parameters<typeof store.wantedInstruments>[0]) => [...store.wantedInstruments(needs)].sort();
  assert.deepEqual(wanted({ strategy: null }), [], "a page without books asks for none, workspace included");
  assert.deepEqual(wanted({ strategy: null, workspace: true }), ["BINANCE.BTCUSDT"]);
  assert.deepEqual(wanted({ strategy: "s1" }), ["KURU.MONUSDC"], "what it trades, not what it reads");
});

test("a log read after a drop fills the lines the stream missed, once", () => {
  const line = (id: number, text = `line ${id}`) => ({ id, text });
  state.logs.set("s1", []);
  store.applyLog({ strategy_id: "s1", lines: [line(5), line(6)] });
  // The stream drops; 7 and 8 go by; it comes back with 9.
  store.applyLog({ strategy_id: "s1", lines: [line(9)] });
  store.replaceLog("s1", [line(3), line(4), line(5), line(6), line(7), line(8), line(9)]);
  assert.deepEqual(state.logs.get("s1")!.map(l => l.id), [3, 4, 5, 6, 7, 8, 9]);
  // Read again: nothing doubles.
  store.replaceLog("s1", [line(5), line(6), line(7), line(8), line(9)]);
  store.applyLog({ strategy_id: "s1", lines: [line(9), line(10)] });
  assert.deepEqual(state.logs.get("s1")!.map(l => l.id), [3, 4, 5, 6, 7, 8, 9, 10]);
});

test("switching instrument views subscribes only to the active list", () => {
  const previous = state.prefs;
  try {
    store.setWorkspace([{ instrument: "A" }]);
    const original = state.prefs.instrumentViews.active;
    store.setPref("instrumentViews", nameView(state.prefs.instrumentViews, "new", "Second"));
    const wanted = () => [...store.wantedInstruments({ strategy: null, workspace: true })];
    assert.deepEqual(wanted(), []);
    store.setWorkspace([{ instrument: "B" }]);
    assert.deepEqual(wanted(), ["B"]);
    store.switchInstrumentView(original);
    assert.deepEqual(wanted(), ["A"]);
    store.switchInstrumentView("Second");
    assert.deepEqual(wanted(), ["B"]);
  } finally {
    state.prefs = previous;
  }
});
