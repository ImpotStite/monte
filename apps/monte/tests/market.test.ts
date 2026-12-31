import test from "node:test";
import assert from "node:assert/strict";
import { parseMarket, quoteOf, sumByCurrency, venueName } from "../src/lib/market.ts";
import { money } from "../src/lib/format.ts";

test("spot and perpetual instruments split into venue, base and quote", () => {
  assert.deepEqual(
    { ...parseMarket("KURU2.MONUSDC") },
    { instrument: "KURU2.MONUSDC", venue: "KURU2", symbol: "MONUSDC", base: "MON", quote: "USDC", perp: false, pair: "MON/USDC" },
  );
  const perp = parseMarket("OKX.BTCUSDTP");
  assert.equal(perp.pair, "BTC/USDT");
  assert.equal(perp.perp, true);
  assert.equal(parseMarket("COINBASE.BTCUSD").quote, "USD");
  assert.equal(parseMarket("HYPERLIQUID.MONUSDCP").base, "MON");
});

test("AUSD is a quote only where it is one", () => {
  assert.equal(parseMarket("KURU2.MONAUSD").pair, "MON/AUSD");
  assert.equal(parseMarket("QFEX.NVDAUSDP").pair, "NVDA/USD");
  assert.equal(parseMarket("KURU1.AUSDUSDC").pair, "AUSD/USDC");
});

test("stocks in USDG and coins in won have their quote", () => {
  assert.deepEqual([parseMarket("ARCUS.AAPLUSDGP").pair, parseMarket("ARCUS.AAPLUSDGP").perp], ["AAPL/USDG", true]);
  assert.equal(parseMarket("UPBIT.MONKRW").pair, "MON/KRW");
});

test("a pool is named by its pair, without its chain and its fee", () => {
  const pool = parseMarket("UNIV3.8453.ETHUSDC_500");
  assert.deepEqual([pool.pair, pool.quote, pool.perp, venueName(pool.venue)], ["ETH/USDC", "USDC", false, "Uniswap v3"]);
  // Not a pair: a dated token keeps its whole name.
  assert.equal(parseMarket("PENDLE.143.PT_SUSDE_28JAN2027_9BF15C").pair, "143.PT_SUSDE_28JAN2027_9BF15C");
});

test("unknown symbols are kept whole", () => {
  const market = parseMarket("FOO");
  assert.equal(market.venue, "");
  assert.equal(market.pair, "FOO");
  assert.equal(market.perp, false);
});

test("venue names read well", () => {
  assert.equal(venueName("KURU2"), "Kuru");
  assert.equal(venueName("HYPERLIQUID"), "Hyperliquid");
  assert.equal(venueName("NEWVENUE3"), "Newvenue");
});

test("a strategy's currency is the quote of the first market that names one", () => {
  assert.equal(quoteOf(["HYPERLIQUID.BTCUSDCP", "COINBASE.BTCUSD"]), "USDC");
  assert.equal(quoteOf(["WEIRD", "COINBASE.BTCUSD"]), "USD");
  assert.equal(quoteOf([]), "");
});

test("totals are kept apart per currency", () => {
  const totals = sumByCurrency([
    { currency: "USDC", amount: 10 }, { currency: "USD", amount: 5 }, { currency: "USDC", amount: -3 }, { currency: "USD", amount: null },
  ]);
  assert.deepEqual(Array.from(totals), [["USDC", 7], ["USD", 5]]);
  assert.equal(money(1_250_000, "USDC"), "1.3M USDC");
  assert.equal(money(812, ""), "812");
  assert.equal(money(null, "USDC"), "—");
});
