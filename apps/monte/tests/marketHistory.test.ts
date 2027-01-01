import test from "node:test";
import assert from "node:assert/strict";
import { MIN_CHART_MS, MarketHistory, chartStart, inferTick } from "../src/lib/marketHistory.ts";
import type { Book, Order, Strategy } from "../src/lib/types.ts";

const M = "KURU2.MONUSDC";
const book = (bid: number, ask: number): Book => ({
  instrument: M,
  bids: [{ price: bid, quantity: 1 }, { price: bid - 0.0002, quantity: 1 }],
  asks: [{ price: ask, quantity: 1 }],
});
// The bot stamps in ns; this clock reads them as ms on the backend's clock.
const clock = (_s: Strategy, ns: unknown) => (Number(ns) > 0 ? Number(ns) / 1e6 : null);
const order = (id: string, price: number, filled: number, extra: Partial<Order> = {}): Order => ({
  internal_order_id: id,
  side: "buy",
  instrument: M,
  price,
  quantity: 10,
  remaining_quantity: 10 - filled,
  filled_quantity: filled,
  status: "resting",
  created_timestamp: 1_000_000 * 1e6,
  updated_timestamp: 1_000_500 * 1e6,
  ...extra,
} as Order);
const strategy = (active: Order[], filled: Order[] = []): Strategy => ({
  strategy_id: "s1",
  active_orders: active,
  recently_filled_orders: filled,
  actors: [{ actor_id: "a", instrument: M, fair_value_number: 0.0251, fair_value_is_valid: true }],
} as Strategy);

test("the tick is the smallest price gap, never coarsened later", () => {
  assert.equal(inferTick(null, book(0.0250, 0.0252)), 0.0002);
  assert.equal(inferTick(0.0001, book(0.0250, 0.0252)), 0.0001);
  assert.equal(inferTick(null, { bids: [{ price: 0.1, quantity: 1 }], asks: [{ price: 0.30000000000000004, quantity: 1 }] }), 0.2);
});

test("samples keep the touch and each strategy's fair value", () => {
  const history = new MarketHistory();
  history.record(1_000_000, new Map([[M, book(0.025, 0.0252)]]), [{ strategy: strategy([]), online: true }], clock);
  history.record(1_001_000, new Map([[M, { ...book(0.025, 0.0252), valid: false }]]), [{ strategy: strategy([]), online: true }], clock);
  const samples = history.get(M)!.samples;
  assert.equal(samples.length, 2);
  assert.deepEqual([samples[0].bid, samples[0].ask, samples[0].fvs.s1], [0.025, 0.0252, 0.0251]);
  assert.equal(samples[1].bid, null, "an unseeded book leaves a gap");
});

test("orders become spans that end filled, canceled or moved, and partial fills are events", () => {
  const history = new MarketHistory();
  const books = new Map([[M, book(0.025, 0.0252)]]);
  history.record(1_001_000, books, [{ strategy: strategy([order("o1", 0.025, 0), order("o2", 0.0249, 0)]), online: true }], clock);
  const spans = history.get(M)!.spans;
  assert.equal(spans.length, 2);
  assert.equal(spans[0].start, 1_000_000, "starts when the bot created it");

  // o1 fills 4 of 10; o2 moves to another price.
  history.record(1_002_000, books, [{ strategy: strategy([order("o1", 0.025, 4, { updated_timestamp: 1_001_800 * 1e6 }), order("o2", 0.0248, 0)]), online: true }], clock);
  const entry = history.get(M)!;
  assert.deepEqual(entry.fills.map(f => [f.quantity, f.partial, f.t]), [[4, true, 1_001_800]]);
  assert.equal(entry.spans.find(s => s.id === "o2" && s.end != null)?.outcome, "moved");
  assert.equal(entry.spans.find(s => s.id === "o2" && s.end == null)?.start, 1_002_000);

  // o1 completes; another order disappears without filling.
  history.record(1_003_000, books, [{ strategy: strategy([], [order("o1", 0.025, 10, { updated_timestamp: 1_002_900 * 1e6 })]), online: true }], clock);
  assert.deepEqual(entry.fills.map(f => [f.quantity, f.partial]), [[4, true], [6, false]]);
  assert.equal(entry.spans.find(s => s.id === "o1")?.outcome, "filled");
  assert.equal(entry.spans.find(s => s.id === "o2" && s.price === 0.0248)?.outcome, "canceled");
});

test("a silent strategy's orders are not closed, and an old fill is not drawn at now", () => {
  const history = new MarketHistory();
  const books = new Map([[M, book(0.025, 0.0252)]]);
  history.record(1_001_000, books, [{ strategy: strategy([order("o1", 0.025, 0)]), online: true }], clock);
  history.record(1_002_000, books, [{ strategy: strategy([]), online: false }], clock);
  assert.equal(history.get(M)!.spans[0].end, null);

  const late = new MarketHistory();
  const old = order("o9", 0.025, 10, { updated_timestamp: 1 * 1e6 });
  late.record(5_000_000, books, [{ strategy: strategy([], [old]), online: true }], clock);
  assert.equal(late.get(M)!.fills.length, 0);
});

test("a change is recorded at the snapshot that carried it, and a repeat is not recorded", () => {
  const history = new MarketHistory();
  const online = [{ strategy: strategy([]), online: true }];
  history.record(1_000_000, new Map([[M, book(0.025, 0.0252)]]), online, clock);
  history.record(1_000_100, new Map([[M, book(0.025, 0.0252)]]), online, clock);
  history.record(1_000_200, new Map([[M, book(0.0251, 0.0252)]]), online, clock);
  history.record(1_000_300, new Map([[M, book(0.0251, 0.0252)]]), online, clock);
  const samples = history.get(M)!.samples;
  // Two snapshots 200 ms apart, the second a new bid: its jump is at its own time, not the first's.
  assert.deepEqual(samples.map(s => [s.t, s.bid]), [[1_000_000, 0.025], [1_000_200, 0.0251]]);
});

test("a book no longer sent, or a stream lost, stops the line until data comes back", () => {
  const history = new MarketHistory();
  const online = [{ strategy: strategy([]), online: true }];
  history.record(1_000_000, new Map([[M, book(0.025, 0.0252)]]), online, clock);
  history.record(1_001_000, new Map(), online, clock);
  history.record(1_002_000, new Map(), online, clock);
  history.record(1_003_000, new Map([[M, book(0.025, 0.0252)]]), online, clock);
  history.pause(1_004_000);
  history.pause(1_004_500);
  history.record(1_005_000, new Map([[M, book(0.025, 0.0252)]]), online, clock);
  const samples = history.get(M)!.samples;
  assert.deepEqual(samples.map(s => [s.t, s.gap ?? false]), [
    [1_000_000, false],
    [1_001_000, true],
    // The same prices after a gap are drawn again: nothing is known of the time between.
    [1_003_000, false],
    [1_004_000, true],
    [1_005_000, false],
  ]);
});

test("the window keeps the sample in force at its start", () => {
  const history = new MarketHistory();
  const online = [{ strategy: strategy([]), online: true }];
  history.record(1_000_000, new Map([[M, book(0.025, 0.0252)]]), online, clock);
  history.record(1_000_000 + 40 * 60_000, new Map([[M, book(0.025, 0.0253)]]), online, clock);
  const samples = history.get(M)!.samples;
  // The first is 40 minutes old, past the window, but it is still the price at the window's start.
  assert.deepEqual(samples.map(s => s.ask), [0.0252, 0.0253]);
});

test("a chart reaches back as far as its history, up to its window", () => {
  const now = 10 * 3_600_000;
  const window = 30 * 60_000;
  assert.equal(chartStart(undefined, now, window), now - MIN_CHART_MS, "nothing yet: the least span");
  assert.equal(chartStart(now - 5_000, now, window), now - MIN_CHART_MS, "a few seconds are not stretched");
  assert.equal(chartStart(now - 4 * 60_000, now, window), now - 4 * 60_000, "what there is fills the chart");
  assert.equal(chartStart(now - 3 * window, now, window), now - window, "never more than was asked");
});
