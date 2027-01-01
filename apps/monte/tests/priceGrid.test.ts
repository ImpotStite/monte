import test from "node:test";
import assert from "node:assert/strict";
import { ZOOM_STEPS, autoZoom, buildGrid, guessTick, priceToY, rowOf } from "../src/lib/priceGrid.ts";

const lv = (price: number, quantity: number) => ({ price, quantity });
const book = {
  asks: [lv(100.03, 5), lv(100.05, 2), lv(100.06, 1), lv(100.1, 4)],
  bids: [lv(100.0, 3), lv(99.99, 1), lv(99.95, 7), lv(99.9, 2)],
};
const fine = ZOOM_STEPS[0];

test("rows are contiguous ticks, the spread's empty prices included", () => {
  const grid = buildGrid(book, 0.01, 11, fine);
  const prices = grid.rows.map(row => row.price);
  for (let i = 1; i < prices.length; i++) assert.ok(Math.abs(prices[i - 1] - prices[i] - 0.01) < 1e-9);
  const spread = grid.rows.filter(row => row.side === "spread").map(row => row.price);
  assert.deepEqual(spread, [100.02, 100.01]);
  assert.equal(grid.rows.find(row => row.price === 100.03)?.quantity, 5);
  assert.equal(grid.rows.find(row => row.price === 100.04)?.quantity, 0);
  assert.equal(grid.rows.find(row => row.price === 100.04)?.side, "ask");
});

test("the grid stays put while the touch moves inside it, and recentres near an edge", () => {
  const first = buildGrid(book, 0.01, 20, fine);
  const moved = { asks: [lv(100.04, 1), ...book.asks.slice(1)], bids: [lv(100.01, 1), ...book.bids] };
  const second = buildGrid(moved, 0.01, 20, fine, first.top);
  assert.equal(second.top, first.top);
  const far = { asks: [lv(100.3, 1)], bids: [lv(100.27, 1)] };
  const third = buildGrid(far, 0.01, 20, fine, first.top);
  assert.notEqual(third.top, first.top);
  const touch = third.rows.findIndex(row => row.side === "ask" && row.quantity > 0);
  assert.ok(touch > 4 && touch < 15, `touch row ${touch} should be near the middle`);
});

test("a spread too wide folds into one row between the sides", () => {
  const wide = { asks: [lv(101, 1), lv(101.01, 1)], bids: [lv(99, 1), lv(98.99, 1)] };
  const grid = buildGrid(wide, 0.01, 9, fine);
  assert.equal(grid.folded, true);
  assert.equal(grid.rows.length, 9);
  assert.equal(grid.rows.filter(row => Number.isNaN(row.key)).length, 1);
  assert.equal(grid.rows[3].price, 101);
  assert.equal(grid.rows[5].price, 99);
});

test("grouping sums levels, asks rounding up and bids down", () => {
  assert.equal(rowOf(100.03, 0.01, 5, "ask"), 2001);
  assert.equal(rowOf(100.03, 0.01, 5, "bid"), 2000);
  const grid = buildGrid(book, 0.01, 6, { rowPx: 14, group: 5 });
  const ask = grid.rows.find(row => row.side === "ask" && row.price === 100.05);
  assert.equal(ask?.quantity, 7);
  assert.equal(ask?.levels, 2);
  const bid = grid.rows.find(row => row.side === "bid" && row.price === 99.95);
  assert.equal(bid?.quantity, 8);
});

test("prices past the deepest level sent read as unknown, not empty", () => {
  const grid = buildGrid({ asks: [lv(10.01, 1)], bids: [lv(10, 1)] }, 0.01, 8, fine);
  assert.ok(grid.rows.filter(row => row.beyond).length >= 2);
  assert.equal(grid.rows.find(row => row.price === 10.01)?.beyond, false);
});

test("zoom picks the finest step that shows four levels a side, and does not flap", () => {
  // Bids reach 11 ticks deep by the fourth level: 2 spread + 2 × (11 + 2) rows.
  assert.equal(autoZoom(book, 0.01, 24 * 28), 0);
  assert.equal(autoZoom(book, 0.01, 24 * 27), 1);
  const sparse = { asks: [lv(101, 1), lv(102, 1), lv(103, 1), lv(104, 1)], bids: [lv(99, 1), lv(98, 1), lv(97, 1), lv(96, 1)] };
  // 50 ticks a row needs 21 rows of 14 px; 22 fit.
  const coarse = autoZoom(sparse, 0.01, 14 * 22);
  assert.equal(ZOOM_STEPS[coarse].group, 50);
  // Already at 100 a row: 22 rows is not enough room to spare to go finer.
  assert.equal(autoZoom(sparse, 0.01, 14 * 22, coarse + 1), coarse + 1);
  // With plenty of room it does.
  assert.equal(autoZoom(sparse, 0.01, 14 * 40, coarse + 1) < coarse + 1, true);
});

test("prices map to row centres, between rows proportionally", () => {
  const grid = buildGrid(book, 0.01, 11, fine);
  const y = priceToY(grid);
  const i = grid.rows.findIndex(row => row.price === 100.03);
  assert.equal(y(100.03), i * 24 + 12);
  assert.ok(Math.abs(y(100.025) - (i * 24 + 24)) < 1e-6);
});

test("a market that moved a lot lately gets more price a row, so the grid holds it", () => {
  const calm = autoZoom(book, 0.01, 24 * 28, null, 0);
  const fast = autoZoom(book, 0.01, 24 * 28, null, 0.5);
  assert.equal(calm, 0);
  assert.ok(fast > calm);
  const grid = buildGrid(book, 0.01, Math.floor((24 * 28) / ZOOM_STEPS[fast].rowPx), ZOOM_STEPS[fast]);
  const span = grid.rows[0].price - grid.rows[grid.rows.length - 1].price;
  assert.ok(span >= 0.5, `grid spans ${span}, the touch moved 0.5`);
});

test("a crossed book keeps its bids above the best ask, and marks the rows it crosses", () => {
  // Best ask 10.00 below best bid 10.02: bids at 10.01 and 10.02 sit on ask prices.
  const crossed = { asks: [lv(10.0, 3), lv(10.01, 4), lv(10.03, 1)], bids: [lv(10.02, 5), lv(10.01, 6), lv(9.99, 2)] };
  const grid = buildGrid(crossed, 0.01, 9, fine);
  const at = (price: number) => grid.rows.find(row => Math.abs(row.price - price) < 1e-9);
  assert.equal(at(10.02)?.side, "bid");
  assert.equal(at(10.02)?.quantity, 5);
  assert.equal(at(10.01)?.side, "ask");
  assert.equal(at(10.01)?.quantity, 4);
  assert.equal(at(10.01)?.crossedBid, 6);
  assert.equal(at(10.0)?.crossedBid, 0);
  assert.equal(at(10.03)?.crossedBid, undefined);
  assert.equal(at(9.99)?.side, "bid");
  const bids = grid.rows.reduce((sum, row) => sum + (row.side === "bid" ? row.quantity : 0) + (row.crossedBid ?? 0), 0);
  assert.equal(bids, 13);
});

test("a book with one price gets a tick from how its price is written", () => {
  assert.equal(guessTick({ bids: [lv(2.5, 1)] }), 0.1);
  assert.equal(guessTick({ asks: [{ price: "100", quantity: "1" }] }), 1);
  assert.equal(guessTick({ asks: [{ price: "0.002340", quantity: "1" }] }), 0.00001);
  assert.equal(guessTick({}), null);
});
