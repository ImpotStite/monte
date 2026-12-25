import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const source = readFileSync(new URL("../src/ui/viewer.js", import.meta.url), "utf8");
const NOW = 1_800_000_000_000;

function page() {
  const context = vm.createContext({ currentViewerUnixMs: () => NOW, formatMaybeNumber: String });
  for (const [start, end] of [
    ["const LOG_LINE_LIMIT", "const books ="],
    ["function renderWallet(wallet)", "function renderStrategyDetailRow("],
    ["function renderLogTx(", "function formatLogTime("],
    ["function escapeHtml(", "let events;"],
  ]) {
    vm.runInContext(source.slice(source.indexOf(start), source.indexOf(end)), context);
  }
  return context;
}

function renderWallet(address, fields = {}) {
  return page().renderWallet({
    address,
    balances: [{ asset: "USDC", amount: "125.5", kind: "deposited collateral" }],
    updated_unix_ms: NOW,
    ...fields,
  });
}

test("an on-chain wallet shows its balances and links to Monadscan", () => {
  const address = "0x" + "ab".repeat(20);
  const html = renderWallet(address, { instrument: "KURU2.MONUSDC" });
  assert.match(html, /125\.5/);
  assert.ok(html.includes(`href="https://monadscan.com/address/${address}"`));
});

test("gas token and links follow the instrument's chain", () => {
  const address = "0x" + "ab".repeat(20);
  const hash = "0x" + "cd".repeat(32);
  for (const [instrument, gas, wallet, tx] of [
    ["KURU2.MONUSDC", "MON", "https://monadscan.com/address/", "https://monadvision.com/tx/"],
    ["UNIV3.143.MONUSDC_500", "MON", "https://monadscan.com/address/", "https://monadvision.com/tx/"],
    ["UNIV3.8453.ETHUSDC_500", "ETH", "https://basescan.org/address/", "https://basescan.org/tx/"],
    ["UNIV4.999.HYPEUSDC_3000", "HYPE", "https://hyperevmscan.io/address/", "https://hyperevmscan.io/tx/"],
    ["POLYMARKET.FED_YES_12345678", "POL", "https://polygonscan.com/address/", "https://polygonscan.com/tx/"],
  ]) {
    const html = renderWallet(address, { instrument, native_balance: "0.25" });
    assert.ok(html.includes(`${gas} balance (gas)`), instrument);
    assert.ok(html.includes(`href="${wallet}${address}"`), instrument);
    assert.ok(page().renderLogTx(hash, instrument).includes(`href="${tx}${hash}"`), instrument);
  }
});

test("a chain without a known explorer gets no link", () => {
  for (const instrument of ["UNIV4.99901.HYPEUSDC_3000", "ATLAS.BTCUSDTP"]) {
    assert.doesNotMatch(renderWallet("0x" + "ab".repeat(20), { instrument }), /href/);
    assert.doesNotMatch(page().renderLogTx("0x" + "cd".repeat(32), instrument), /href/);
  }
});

test("an account without an on-chain address shows its balances too", () => {
  for (const label of ["12345", "bybit:abcd...", "binance:linear:1a2b3c4d"]) {
    const html = renderWallet(label);
    assert.match(html, /125\.5/, label);
    assert.ok(html.includes(label), label);
    assert.doesNotMatch(html, /monadscan/, label);
  }
});

test("an account label is escaped", () => {
  const html = renderWallet("<img src=x>");
  assert.ok(html.includes("&lt;img src=x&gt;"));
  assert.ok(!html.includes("<img"));
});

test("a strategy without an account says so", () => {
  assert.match(renderWallet(""), /Wallet information unavailable/);
});
