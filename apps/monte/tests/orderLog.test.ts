import { test } from "node:test";
import assert from "node:assert/strict";
import { latest, orderEvent } from "../src/lib/orderLog.ts";
import { readLine } from "../src/lib/logLine.ts";

const line = (id: number, kind: string, text: string, instrument = "V.LITUSDCP") =>
  readLine({ id, timestamp_ns: id * 1e9, level: "info", kind, text, instrument });

test("a confirmed order reads back into its parts", () => {
  assert.deepEqual(orderEvent(line(3, "ack", "ACK SUB Ask 70 LIT @ 2.4767 USDC")), {
    key: "3", action: "Placed", instrument: "V.LITUSDCP", side: "sell", quantity: 70, price: 2.4767, atMs: 3000,
  });
  assert.equal(orderEvent(line(4, "modify_ack", "ACK MOD Bid 6000 MON @ 0.00929 USDC"))?.action, "Moved");
  assert.equal(orderEvent(line(5, "modify_reject", "REJ MOD Bid 6000 MON @ 0.009 USDC: would have crossed"))?.action, "Rejected");
});

test("sent orders and lines without an order are left out", () => {
  // What was sent is confirmed a moment later: listing both would say everything twice.
  assert.equal(orderEvent(line(1, "submit", "SUB Ask 70 LIT @ 2.4767 USDC")), null);
  assert.equal(orderEvent(line(1, "ack", "ACK SUB unknown order")), null);
});

test("fills and orders are listed apart, the latest first", () => {
  const log = [
    line(1, "ack", "ACK SUB Bid 1 LIT @ 2 USDC"), line(2, "fill", "FILL Bid 2 LIT @ 2 USDC"),
    line(3, "cancel_ack", "ACK CXL Bid 3 LIT @ 2 USDC"), line(4, "fill", "FILL Ask 4 LIT @ 2 USDC"), line(5, "info", "session started"),
  ];
  assert.deepEqual(latest(log, "fills", 9).map(e => e.quantity), [4, 2]);
  assert.deepEqual(latest(log, "orders", 9).map(e => e.quantity), [3, 1]);
  assert.deepEqual(latest(log, "fills", 1).map(e => e.quantity), [4]);
});
