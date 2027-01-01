import { test } from "node:test";
import assert from "node:assert/strict";
import { addressLink, chainOf, txLink } from "../src/lib/chains.ts";

const HASH = `0x${"a1".repeat(32)}`;
const ADDRESS = `0x${"b2".repeat(20)}`;

test("a transaction opens in the explorer of its market's chain", () => {
  assert.equal(txLink("KURU2.MONUSDC", HASH), `https://monadvision.com/tx/${HASH}`);
  assert.equal(txLink("UNIV4.143.MONUSDC_500", HASH), `https://monadvision.com/tx/${HASH}`);
  assert.equal(txLink("UNIV3.8453.ETHUSDC_500", HASH), `https://basescan.org/tx/${HASH}`);
  assert.equal(chainOf("UNIV3.8453.ETHUSDC_500")?.gas, "ETH");
});

test("no link rather than a wrong one", () => {
  assert.equal(txLink("HYPERLIQUID.MONUSDCP", HASH), null);
  assert.equal(txLink("UNIV3.99901.HYPEUSDC_500", HASH), null, "a chain with no explorer");
  assert.equal(txLink(null, HASH), null);
  assert.equal(txLink("KURU2.MONUSDC", "0xabc"), null);
  assert.equal(addressLink("KURU2.MONUSDC", ADDRESS), `https://monadscan.com/address/${ADDRESS}`);
  assert.equal(addressLink("KURU2.MONUSDC", "account 7"), null);
});
