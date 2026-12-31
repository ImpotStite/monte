import { test } from "node:test";
import assert from "node:assert/strict";


const { draftProblem, isManual, postOnlyOnly } = await import("../src/lib/orderChecks.ts");

const book = { instrument: "KURU2.MONUSDC", bids: [{ price: 0.0340, quantity: 10 }], asks: [{ price: 0.0341, quantity: 10 }], mid: 0.03405 } as never;
const strategy = (mode: string, position = 0) => ({ strategy_id: "Strategy:s", mode, positions: [{ instrument: "KURU2.MONUSDC", position }] }) as never;
const draft = (over: object = {}) => ({ side: "buy" as const, price: 0.0340, quantity: 100, postOnly: true, ...over });

test("draftProblem refuses what the strategy would refuse, and says why", () => {
  assert.equal(draftProblem(draft(), "KURU2.MONUSDC", strategy("Normal"), book, 0.0001), null);
  assert.match(draftProblem(draft({ quantity: 0 }), "KURU2.MONUSDC", strategy("Normal"), book, 0.0001)!, /size/);
  assert.match(draftProblem(draft({ price: 0.03405 }), "KURU2.MONUSDC", strategy("Normal"), book, 0.0001)!, /between ticks/);
  assert.match(draftProblem(draft({ price: 0.0341 }), "KURU2.MONUSDC", strategy("Normal"), book, 0.0001)!, /would cross/);
  assert.match(draftProblem(draft({ side: "sell", price: 0.0340 }), "KURU2.MONUSDC", strategy("Normal"), book, 0.0001)!, /would cross/);
  // Not post-only, crossing is the operator's call.
  assert.equal(draftProblem(draft({ price: 0.0341, postOnly: false }), "KURU2.MONUSDC", strategy("Normal"), book, 0.0001), null);
});

test("while reducing, only an order that lowers the position, by no more than it holds", () => {
  assert.match(draftProblem(draft(), "KURU2.MONUSDC", strategy("ReducePosition", 500), book, 0.0001)!, /reducing/);
  assert.equal(draftProblem(draft({ side: "sell", price: 0.0341 }), "KURU2.MONUSDC", strategy("ReducePosition", 500), book, 0.0001), null);
  assert.match(draftProblem(draft({ side: "sell", price: 0.0341, quantity: 600 }), "KURU2.MONUSDC", strategy("ReducePosition", 500), book, 0.0001)!, /reducing/);
});

test("AMM venues only take post-only orders; manual orders are told apart by actor", () => {
  assert.equal(postOnlyOnly("UNIV3.MONUSDC"), true);
  assert.equal(postOnlyOnly("KURU2.MONUSDC"), false);
  assert.match(draftProblem(draft({ postOnly: false }), "UNIV4.MONUSDC", strategy("Normal"), book, 0.0001)!, /post-only/);
  assert.equal(isManual({ actor_id: "Manual" }), true);
  assert.equal(isManual({ actor_id: "Quoter:q1" }), false);
});

test("an order that may cross stops at a few bps through the touch; typed amounts allow separators", async () => {
  const { parseAmount, MAX_THROUGH_BPS } = await import("../src/lib/orderChecks.ts");
  assert.equal(MAX_THROUGH_BPS, 20);
  // 0.0341 → 0.03417 is ~20.5 bps through the best ask.
  assert.equal(draftProblem(draft({ price: 0.03416, postOnly: false }), "KURU2.MONUSDC", strategy("Normal"), book, 0.00001), null);
  assert.match(draftProblem(draft({ price: 0.0342, postOnly: false }), "KURU2.MONUSDC", strategy("Normal"), book, 0.00001)!, /through the best ask/);
  assert.match(draftProblem(draft({ side: "sell", price: 0.0339, postOnly: false }), "KURU2.MONUSDC", strategy("Normal"), book, 0.00001)!, /through the best bid/);
  assert.equal(parseAmount("5,000"), 5000);
  assert.equal(parseAmount(" 5 000.5 "), 5000.5);
  assert.ok(Number.isNaN(parseAmount("0,0338")));
  assert.ok(Number.isNaN(parseAmount("5,00")));
  assert.equal(parseAmount("1,234,567.25"), 1234567.25);
  assert.equal(parseAmount("0.0338"), 0.0338);
  assert.match(draftProblem(draft({ quantity: NaN }), "KURU2.MONUSDC", strategy("Normal"), book, 0.0001)!, /digits/);
});
