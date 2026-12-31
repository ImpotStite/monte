import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const source = readFileSync(new URL("../src/ui/order_log.js", import.meta.url), "utf8");
const OrderLog = vm.runInNewContext(`${source}\nOrderLog`);
const text = (kind, side, price, quantity, over = {}) => OrderLog.text({
  kind, side, price, quantity, text: "", instrument: "KURU1.MONUSDC",
  internal_order_id: "Strategy:test|Quoter:q1|buy|1", message: null, ...over,
});
const REVERT = "transaction reverted: PostOnlyError()";

test("order lines name the action, side, size and price", () => {
  for (const [kind, tag] of [
    ["ack", "ACK SUB"], ["cancel_ack", "ACK CXL"], ["modify_ack", "ACK MOD"],
    ["submit", "SUB"], ["cancel", "CXL"], ["modify", "MOD"], ["fill", "FILL"], ["expired", "EXP"],
  ]) {
    assert.equal(text(kind, "buy", 0.0341, 120), `${tag} Bid 120 MON @ 0.0341 USDC`);
  }
  assert.equal(text("cancel_ack", "sell", 0.0345, 12.5), "ACK CXL Ask 12.5 MON @ 0.0345 USDC");
  assert.equal(text("fill", null, null, null), "FILL ? ? MON @ ? USDC");
  assert.equal(text("fill", "buy", 500, 2, { instrument: "DB.EQUSM.SPY" }), "FILL Bid 2 SPY @ 500");
});

// Bots from before `replaces_order_id` say it in the message.
test("a modify does not repeat the order it replaces", () => {
  assert.equal(text("modify_ack", "buy", 0.0342, 100, { message: "replaces x" }), "ACK MOD Bid 100 MON @ 0.0342 USDC");
});

test("rejects append the reason", () => {
  assert.equal(text("reject", "buy", 0.0341, 120, { message: REVERT }), `REJ SUB Bid 120 MON @ 0.0341 USDC: ${REVERT}`);
  assert.equal(text("modify_reject", "buy", 0.0342, 100, { message: REVERT }), `REJ MOD Bid 100 MON @ 0.0342 USDC: ${REVERT}`);
  assert.equal(text("reject", "buy", 0.0341, 120), "REJ SUB Bid 120 MON @ 0.0341 USDC: no reason");
});

test("an order the bot no longer knows is named by its id", () => {
  assert.equal(
    text("cancel_reject", null, null, null, { instrument: null, message: "order already filled" }),
    "REJ CXL Strategy:test|Quoter:q1|buy|1: order already filled",
  );
});

test("other lines keep their own text", () => {
  assert.equal(OrderLog.text({ kind: "error", text: "ERROR nonce too low", message: "nonce too low" }), "ERROR nonce too low");
  assert.equal(OrderLog.text({ text: "a line without a kind" }), "a line without a kind");
});

test("a very low price keeps its digits", () => {
  for (const [value, shown] of [
    [0.0000039201, "0.0000039201"], [0.00012345, "0.00012345"], [1500.25, "1500.25"],
    [1500, "1500"], [-0, "0"], [NaN, "?"],
  ]) assert.equal(OrderLog.formatNumber(value), shown);
});

test("symbols split into base and quote", () => {
  for (const [instrument, base, quote] of [
    ["KURU1.MONUSDC", "MON", "USDC"], ["KURU1.AUSDUSDC", "AUSD", "USDC"],
    ["KURU1.XAUT0USDC", "XAUT0", "USDC"], ["HYPERLIQUID.BTCUSDCP", "BTC", "USDC"],
    ["BINANCE.ETHUSDTP", "ETH", "USDT"], ["COINBASE.BTCUSD", "BTC", "USD"],
    ["QFEX.NVDAUSDP", "NVDA", "USD"], ["COINBASE.ADAUSD", "ADA", "USD"],
    ["KURU2.MONAUSD", "MON", "AUSD"], ["DB.EQUSM.SPY", "SPY", ""],
  ]) assert.deepEqual(Array.from(OrderLog.splitSymbol(instrument)), [base, quote]);
});
