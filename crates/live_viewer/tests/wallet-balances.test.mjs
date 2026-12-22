import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const source = readFileSync(new URL("../src/ui/viewer.js", import.meta.url), "utf8");
const NOW = 1_800_000_000_000;

function renderWallet(address) {
  const context = vm.createContext({ currentViewerUnixMs: () => NOW, formatMaybeNumber: String });
  for (const [start, end] of [
    ["function renderWallet(wallet)", "function renderStrategyDetailRow("],
    ["function escapeHtml(", "let events;"],
  ]) {
    vm.runInContext(source.slice(source.indexOf(start), source.indexOf(end)), context);
  }
  return context.renderWallet({
    address,
    balances: [{ asset: "USDC", amount: "125.5", kind: "deposited collateral" }],
    updated_unix_ms: NOW,
  });
}

test("an on-chain wallet shows its balances and links to Monadscan", () => {
  const address = "0x" + "ab".repeat(20);
  const html = renderWallet(address);
  assert.match(html, /125\.5/);
  assert.ok(html.includes(`href="https://monadscan.com/address/${address}"`));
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
