import { test, mock } from "node:test";
import assert from "node:assert/strict";

// A stand-in for the browser's EventSource: records what was opened and lets a test fire its events.
class FakeSource {
  static CLOSED = 2;
  static opened: FakeSource[] = [];
  readyState = 1;
  closed = false;
  onerror: (() => void) | null = null;
  private listeners = new Map<string, (() => void)[]>();
  readonly url: string;
  constructor(url: string) {
    this.url = url;
    FakeSource.opened.push(this);
  }
  addEventListener(name: string, listener: () => void) { this.listeners.set(name, [...(this.listeners.get(name) ?? []), listener]); }
  close() { this.closed = true; this.readyState = FakeSource.CLOSED; }
  fire(name: string) { for (const listener of this.listeners.get(name) ?? []) listener(); }
}

mock.timers.enable({ apis: ["setTimeout", "setInterval", "Date"] });
const g = globalThis as Record<string, unknown>;
g.EventSource = FakeSource;
g.window = {
  location: { host: "test" },
  setTimeout: (fn: () => void, ms: number) => setTimeout(fn, ms),
  clearTimeout: (id: ReturnType<typeof setTimeout>) => clearTimeout(id),
  setInterval: (fn: () => void, ms: number) => setInterval(fn, ms),
  clearInterval: (id: ReturnType<typeof setInterval>) => clearInterval(id),
};
const { createStream } = await import("../src/lib/api.ts");

const instruments = (source: FakeSource) => decodeURIComponent(source.url.split("instruments=")[1] ?? "");

test("a new set of books reopens the stream once it settles, not on every change", () => {
  FakeSource.opened = [];
  const stream = createStream({ snapshot() {}, log() {}, instruments() {} });
  stream.open(["A"]);
  assert.equal(FakeSource.opened.length, 1, "the first stream opens at once");
  // Moving through three strategies quickly.
  stream.open(["B"]);
  mock.timers.tick(100);
  stream.open(["C"]);
  mock.timers.tick(100);
  stream.open(["D", "C"]);
  assert.equal(FakeSource.opened.length, 1);
  mock.timers.tick(400);
  assert.equal(FakeSource.opened.length, 2);
  assert.equal(instruments(FakeSource.opened[1]), "C,D");
  assert.ok(FakeSource.opened[0].closed);
  stream.close();
});

test("going back to the books already streamed reopens nothing", () => {
  FakeSource.opened = [];
  const stream = createStream({ snapshot() {}, log() {}, instruments() {} });
  stream.open(["A"]);
  stream.open(["B"]);
  stream.open(["A"]);
  mock.timers.tick(1000);
  assert.equal(FakeSource.opened.length, 1);
  stream.close();
});

test("an open after a drop says the stream resumed; a reopen for other books does not", () => {
  FakeSource.opened = [];
  const opens: boolean[] = [];
  const stream = createStream({ snapshot() {}, log() {}, instruments() {}, error() {}, open: ({ resumed }) => opens.push(resumed) });
  stream.open(["A"]);
  FakeSource.opened[0].fire("open");
  stream.open(["B"]);
  mock.timers.tick(400);
  FakeSource.opened[1].fire("open");
  // The browser retries a dropped stream itself and opens it again.
  FakeSource.opened[1].onerror?.();
  FakeSource.opened[1].fire("open");
  assert.deepEqual(opens, [false, false, true]);
  stream.close();
});
