import { test } from "node:test";
import assert from "node:assert/strict";
import { readLine } from "../src/lib/logLine.ts";
import { orderPast } from "../src/lib/orderPast.ts";
import { MarketHistory, firstKnown } from "../src/lib/marketHistory.ts";
import type { Book, LogLine, Order, Strategy } from "../src/lib/types.ts";

const M = "KURU2.MONUSDC";
let next = 0;
const line = (s: number, kind: string, id: string | null, text: string, replaces?: string): LogLine =>
  readLine({ id: ++next, timestamp_ns: s * 1e9, level: "info", kind, text, internal_order_id: id, replaces_order_id: replaces });
const read = (lines: LogLine[], market: string | null = M) => orderPast("s1", lines, market, ns => Number(ns) / 1e6);

test("an order is followed from its confirmation to its end", () => {
  const { spans, fills } = read([
    line(1, "submit", "a", "SUB Bid 10 MON @ 0.02 USDC"),
    line(2, "ack", "a", "ACK SUB Bid 10 MON @ 0.02 USDC"),
    line(4, "modify_ack", "a2", "ACK MOD Bid 10 MON @ 0.021 USDC"),
    line(5, "fill", "a2", "FILL Bid 4 MON @ 0.021 USDC"),
    line(6, "fill", "a2", "FILL Bid 6 MON @ 0.021 USDC"),
    line(7, "ack", "b", "ACK SUB Ask 5 MON @ 0.03 USDC"),
    line(8, "cancel_ack", "b", "ACK CXL Ask 5 MON @ 0.03 USDC"),
    line(9, "ack", "c", "ACK SUB Ask 5 MON @ 0.031 USDC"),
  ]);
  assert.deepEqual(spans.map(s => [s.id, s.side, s.price, s.start, s.end, s.outcome]), [
    ["a", "buy", 0.02, 2000, 4000, "moved"],
    ["a2", "buy", 0.021, 4000, 6000, "filled"],
    ["b", "sell", 0.03, 7000, 8000, "canceled"],
    ["c", "sell", 0.031, 9000, null, "active"],
  ]);
  assert.deepEqual(fills.map(f => [f.quantity, f.partial]), [[4, true], [6, false]]);
});

test("another run's orders, and lines whose market is unknown, are left out", () => {
  const lines = [
    line(1, "fill", "a", "FILL Bid 4 MON @ 0.021 USDC"),
    line(2, "note", null, "new session x"),
    line(3, "fill", "a", "FILL Bid 5 MON @ 0.022 USDC"),
  ];
  assert.deepEqual(read(lines).fills.map(f => f.quantity), [5]);
  assert.equal(read(lines, null).fills.length, 0);
});

test("the past joins what was recorded without repeating it", () => {
  const book: Book = { instrument: M, bids: [{ price: 0.02, quantity: 1 }], asks: [{ price: 0.03, quantity: 1 }] };
  const order = (id: string, price: number, filled: number): Order => ({
    internal_order_id: id, side: "buy", instrument: M, price, quantity: 10, remaining_quantity: 10 - filled,
    filled_quantity: filled, created_timestamp: 50e9, updated_timestamp: 90e9,
  });
  const strategy = { strategy_id: "s1", active_orders: [order("open", 0.021, 4)] } as Strategy;
  const history = new MarketHistory();
  const lines = [
    line(1, "ack", "first", "ACK SUB Bid 10 MON @ 0.02 USDC"),
    line(20, "ack", "gone", "ACK SUB Bid 10 MON @ 0.019 USDC"),
    line(30, "fill", "gone", "FILL Bid 10 MON @ 0.019 USDC"),
    line(50, "modify_ack", "open", "ACK MOD Bid 10 MON @ 0.021 USDC"),
    line(70, "fill", "open", "FILL Bid 1 MON @ 0.021 USDC"),
    line(90, "fill", "open", "FILL Bid 3 MON @ 0.021 USDC"),
    line(120, "ack", "later", "ACK SUB Bid 10 MON @ 0.02 USDC"),
    line(130, "cancel_ack", "later", "ACK CXL Bid 10 MON @ 0.02 USDC"),
  ];
  assert.equal(history.needsPast("s1"), false, "nothing to join until its orders have been seen");
  history.record(100_000, new Map([[M, book]]), [{ strategy, online: true }], (_s, ns) => Number(ns) / 1e6);
  assert.equal(history.needsPast("s1"), true);
  history.addPast("s1", read(lines));
  history.addPast("s1", read(lines));

  const entry = history.get(M)!;
  assert.deepEqual(entry.spans.map(s => [s.id, s.price, s.start, s.end]).sort((a, b) => Number(a[2]) - Number(b[2])), [
    ["first", 0.02, 1000, 50_000],
    ["gone", 0.019, 20_000, 30_000],
    ["open", 0.021, 50_000, null],
  ]);
  assert.deepEqual(entry.fills.map(f => [f.orderId, f.t, f.quantity]), [["gone", 30_000, 10], ["open", 70_000, 1], ["open", 90_000, 3]],
    "the one fill recorded for an order that had several gives way to them");
  assert.equal(firstKnown(entry, ["s1"]), 1000);
  assert.equal(firstKnown(entry, ["other"]), 100_000, "another strategy's orders do not stretch the chart");
});

test("a replaced order ends only when it is known which one it was", () => {
  const id = (actor: string, side: string, n: number) => `Strategy:s|Quoter:${actor}|${side}|${n}`;
  const ends = (lines: LogLine[]) => Object.fromEntries(read(lines).spans.map(s => [s.id.split("|").slice(1).join("|"), s.outcome]));

  assert.deepEqual(ends([
    line(1, "ack", id("q1", "buy", 1), "ACK SUB Bid 10 MON @ 0.02 USDC"),
    line(1, "ack", id("q1", "sell", 2), "ACK SUB Ask 10 MON @ 0.03 USDC"),
    line(1, "ack", id("q2", "buy", 1), "ACK SUB Bid 10 MON @ 0.019 USDC"),
    line(2, "modify_ack", id("q1", "buy", 3), "ACK MOD Bid 10 MON @ 0.021 USDC"),
    line(3, "modify_ack", id("q1", "buy", 4), "ACK MOD Bid 10 MON @ 0.022 USDC"),
  ]), { "Quoter:q1|buy|1": "moved", "Quoter:q1|sell|2": "active", "Quoter:q2|buy|1": "active", "Quoter:q1|buy|3": "moved", "Quoter:q1|buy|4": "active" });

  assert.deepEqual(ends([
    line(1, "ack", id("q1", "buy", 1), "ACK SUB Bid 10 MON @ 0.02 USDC"),
    line(1, "ack", id("q1", "buy", 2), "ACK SUB Bid 10 MON @ 0.019 USDC"),
    line(2, "modify_ack", id("q1", "buy", 3), "ACK MOD Bid 10 MON @ 0.021 USDC"),
  ]), { "Quoter:q1|buy|1": "active", "Quoter:q1|buy|2": "active", "Quoter:q1|buy|3": "active" }, "two were resting there: not guessed");

  assert.deepEqual(ends([
    line(1, "ack", id("q1", "buy", 1), "ACK SUB Bid 10 MON @ 0.02 USDC"),
    line(2, "modify_reject", id("q1", "buy", 2), "REJ MOD Bid 10 MON @ 0.021 USDC: no"),
    line(3, "ack", id("q1", "buy", 3), "ACK SUB Bid 10 MON @ 0.02 USDC"),
    line(4, "modify_ack", id("q1", "buy", 4), "ACK MOD Bid 10 MON @ 0.021 USDC"),
  ]), { "Quoter:q1|buy|1": "active", "Quoter:q1|buy|3": "moved", "Quoter:q1|buy|4": "active" }, "a refused change does not confuse the next");
});

test("a line that says which order it replaced is followed however many there are", () => {
  const { spans } = read([
    line(1, "ack", "a", "ACK SUB Bid 10 MON @ 0.02 USDC"),
    line(1, "ack", "b", "ACK SUB Bid 10 MON @ 0.019 USDC"),
    line(2, "modify_ack", "c", "ACK MOD Bid 10 MON @ 0.021 USDC", "a"),
    line(3, "modify_reject", "d", "REJ MOD Bid 10 MON @ 0.022 USDC: no", "c"),
    line(4, "modify_ack", "e", "ACK MOD Bid 10 MON @ 0.018 USDC", "b"),
    line(5, "expired", "c", "EXP Bid 10 MON @ 0.021 USDC"),
  ]);
  assert.deepEqual(spans.map(s => [s.id, s.end, s.outcome]), [
    ["a", 2000, "moved"], ["b", 4000, "moved"], ["c", 5000, "canceled"], ["e", null, "active"],
  ]);
});

test("a log that starts too late to have every fill leaves the recorded one", () => {
  const order = { internal_order_id: "a", side: "buy", instrument: M, price: 0.02, quantity: 10, remaining_quantity: 4,
    filled_quantity: 6, created_timestamp: 1e9, updated_timestamp: 90e9 } as Order;
  const history = new MarketHistory();
  history.record(100_000, new Map(), [{ strategy: { strategy_id: "s1", active_orders: [order] } as Strategy, online: true }], (_s, ns) => Number(ns) / 1e6);
  history.addPast("s1", read([line(90, "fill", "a", "FILL Bid 2 MON @ 0.02 USDC")]));
  assert.deepEqual(history.get(M)!.fills.map(f => [f.t, f.quantity]), [[90_000, 6]]);
});
