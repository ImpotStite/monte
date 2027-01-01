import { test } from "node:test";
import assert from "node:assert/strict";
import { readLine, sameRun, withoutRepeatedFeeds } from "../src/lib/logLine.ts";
import { orderEvent } from "../src/lib/orderLog.ts";
import { groupProblems } from "../src/lib/problems.ts";
import { countsAsError, modeChangeOf } from "../src/lib/health.ts";
import type { LogLine } from "../src/lib/types.ts";

const M = "KURU2.MONUSDC";
const base = { id: 1, timestamp_ns: 5e9, instrument: M, internal_order_id: "a" };
/** The same lines, from a backend that writes their text and from one that leaves it blank for an order and sends its fields. */
const PAIRS: [LogLine, LogLine][] = [
  [{ ...base, level: "info", kind: "ack", side: "buy", text: "ACK SUB Bid 120 MON @ 0.0341 USDC" },
    { ...base, text: "", kind: "ack", side: "buy", quantity: 120, price: 0.0341, message: null }],
  [{ ...base, level: "info", kind: "fill", side: "sell", text: "FILL Ask 12.5 MON @ 0.0345 USDC" },
    { ...base, text: "", kind: "fill", side: "sell", quantity: 12.5, price: 0.0345, message: null }],
  [{ ...base, level: "error", kind: "modify_reject", side: "buy", reject_reason: "post_only_would_cross", text: "REJ MOD Bid 100 MON @ 0.0342 USDC: transaction reverted: PostOnlyError()" },
    { ...base, text: "", kind: "modify_reject", side: "buy", quantity: 100, price: 0.0342, reject_reason: "post_only_would_cross", message: "transaction reverted: PostOnlyError()" }],
  [{ ...base, instrument: null, level: "error", kind: "cancel_reject", internal_order_id: "Strategy:s|Quoter:q1|buy|1", text: "REJ CXL Strategy:s|Quoter:q1|buy|1: unknown order" },
    { ...base, text: "", instrument: null, kind: "cancel_reject", internal_order_id: "Strategy:s|Quoter:q1|buy|1", side: null, quantity: null, price: null, message: "unknown order" }],
  [{ id: 1, timestamp_ns: 5e9, level: "error", kind: "error", text: "ERROR strategy mode Normal -> Stopped: drawdown 413 reached 400" },
    { id: 1, timestamp_ns: 5e9, level: "error", kind: "mode_change", text: "ERROR strategy mode Normal -> Stopped: drawdown 413 reached 400", price: null,
      message: "drawdown 413 reached 400", mode_change: { from: "Normal", to: "Stopped", reason: "drawdown_shutdown" } }],
  [{ id: 1, timestamp_ns: 5e9, level: "warn", kind: "warn", text: "WARN feed KURU2.MONUSDC gapped; holding orders" },
    { id: 1, timestamp_ns: 5e9, kind: "warn", text: "WARN feed KURU2.MONUSDC gapped; holding orders", message: "feed KURU2.MONUSDC gapped; holding orders" }],
];

test("a line reads the same whether its text or its fields were sent", () => {
  for (const [text, fields] of PAIRS) {
    const [a, b] = [readLine(text), readLine(fields)];
    assert.equal(b.text, a.text);
    assert.equal(b.level, a.level);
    assert.deepEqual(orderEvent(b), orderEvent(a));
    assert.deepEqual(groupProblems([b]), groupProblems([a]));
    assert.equal(countsAsError(b), countsAsError(a));
    assert.deepEqual(modeChangeOf(b), modeChangeOf(a));
  }
  assert.equal(orderEvent(readLine(PAIRS[0][1]))?.quantity, 120);
  assert.equal(groupProblems([readLine(PAIRS[3][1])])[0].title, "unknown order");
});

test("a price keeps its digits, and none that are not its own", () => {
  const text = (price: number) => readLine({ ...base, kind: "ack", side: "buy", quantity: 0.1 + 0.2, price }).text;
  assert.equal(text(0.0000000123), "ACK SUB Bid 0.3 MON @ 0.0000000123 USDC");
  assert.equal(text(96679.3), "ACK SUB Bid 0.3 MON @ 96679.3 USDC");
});

test("a strategy from before the field says in the message which order it replaced", () => {
  const line = readLine({ ...base, text: "", kind: "modify_ack", side: "buy", quantity: 100, price: 0.0342, message: "replaces Strategy:s|Quoter:q1|buy|1", replaces_order_id: null });
  assert.equal(line.replaces_order_id, "Strategy:s|Quoter:q1|buy|1");
  assert.equal(line.text, "ACK MOD Bid 100 MON @ 0.0342 USDC");
});

test("the start of a session is marked, and only that", () => {
  assert.equal(readLine({ id: 1, kind: "note", level: "info", text: "new session abc" }).new_session, true);
  assert.equal(readLine({ id: 1, kind: "new_session", text: "new session abc" }).new_session, true);
  assert.equal(readLine({ id: 1, kind: "error", text: "ERROR no new session: refused" }).new_session, false);
  assert.equal(readLine(PAIRS[0][0]).new_session, false);
});

test("lines numbered from 1 again leave out the ones of the run before", () => {
  const at = (id: number, s: number) => ({ id, timestamp_ns: s * 1e9 }) as LogLine;
  const kept = (held: LogLine[], sent: LogLine[]) => sameRun(held, sent).map(line => line.id);
  const held = [at(899, 9), at(900, 10)];
  assert.deepEqual(kept(held, [at(3, 20)]), []);
  assert.deepEqual(kept([at(1, 10)], [at(1, 20)]), [], "the same number");
  assert.deepEqual(kept([at(5, 10)], [at(1, 20), at(2, 21), at(9, 22)]), [], "already past the last one here");
  assert.deepEqual(kept([at(1, 8), at(5, 10), at(9, 22)], [at(3, 20), at(9, 22)]), [9], "some of the new ones already here");
  assert.deepEqual(kept(held, [at(901, 20)]), [899, 900]);
  assert.deepEqual(kept(held, [at(700, 8), at(899, 9), at(900, 10)]), [899, 900], "lines already here, sent again");
  assert.deepEqual(kept([at(900, 10)], [at(898, 10.5)]), [900], "a moment apart");
  assert.deepEqual(kept([], [at(1, 1)]), []);
});

test("a feed's status shows only when it loses its book or gets one", () => {
  const status = (instrument: string, ...problems: string[]): LogLine => ({ kind: "feed_status", level: "info", instrument, feed_status: { valid: problems.length === 0, problems } });
  const cases: [LogLine, boolean][] = [
    [status("A"), true], // its first book
    [status("A", "stale"), false],
    [status("A"), false],
    [status("A", "unseeded"), true],
    [status("B"), true],
    [status("A", "stale", "unseeded"), true],
    [status("A", "stale"), false],
    [status("A"), true],
    [{ kind: "new_session", text: "new session x", new_session: true }, true],
    [status("A"), true],
    [{ kind: "ack", text: "ACK" }, true],
  ];
  const shown = new Set(withoutRepeatedFeeds(cases.map(([line]) => line)));
  assert.deepEqual(cases.map(([line]) => shown.has(line)), cases.map(([, expected]) => expected));
});
