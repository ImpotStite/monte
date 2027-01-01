import test from "node:test";
import assert from "node:assert/strict";
import { legacyHash } from "../src/app/legacyUrl.ts";

test("a strategy's chart or log opens its page on that tab", () => {
  assert.equal(legacyHash("?chart=demo-quoter-1"), "#/strategy/Strategy%3Ademo-quoter-1?tab=performance");
  assert.equal(legacyHash("?log=Strategy:demo-quoter-1"), "#/strategy/Strategy%3Ademo-quoter-1?tab=log");
});

test("open ladders open the instruments page with the same view", () => {
  assert.equal(
    legacyHash("?markets=KURU2.MONUSDC,COINBASE.MONUSD&market=OKX.BTCUSDTP&view=grid&window=15m&levels=20&orders=0&expanded=KURU2.MONUSDC"),
    "#/markets?markets=KURU2.MONUSDC,COINBASE.MONUSD,OKX.BTCUSDTP&view=price&window=15m&orders=0&levels=20&expanded=KURU2.MONUSDC",
  );
  assert.equal(legacyHash("?markets=KURU2.MONUSDC&view=ladders&window=2h"), "#/markets?markets=KURU2.MONUSDC");
});

test("the strategy table keeps its view and instrument filter", () => {
  assert.equal(legacyHash("?strats=all&instrument=OKX.BTCUSDTP&instrument=KURU2.MONUSDC"), "#/overview?show=all&market=OKX.BTCUSDTP,KURU2.MONUSDC");
  assert.equal(legacyHash("?instrument="), "#/overview?market=");
});

test("a query that names nothing the console knows is left alone", () => {
  assert.equal(legacyHash(""), null);
  assert.equal(legacyHash("?strats=bogus&foo=1"), null);
});
