import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const source = readFileSync(new URL("../src/ui/viewer.js", import.meta.url), "utf8");
function page() {
  const actor = { actor_id: "bid", instrument: "TEST.USD", valuation: "signal", fair_value_number: 101, fair_value_is_valid: true };
  const strategy = { strategy_id: "one", session_id: "session", actors: [actor], online: true };
  const context = vm.createContext({
    strategies: new Map([["one", strategy]]), books: new Map([["TEST.USD", {mid: 100, valid: true}]]),
    fairValueMidpointEmas: new Map(), FAIR_VALUE_MIDPOINT_HALF_LIFE_MS: 10000,
    strategyTelemetryStatus: s => ({label: s.online ? "Online" : "Stale"}),
    escapeHtml: String,
  });
  for (const [start, end] of [
    ["function canonicalInstrument(", "function applySnapshot("],
    ["function finiteOrNull(", "function sortAttributes("],
    ["function fairValueMidpointKey(", "function shouldApplyStrategyStatus("],
  ]) vm.runInContext(source.slice(source.indexOf(start), source.indexOf(end)), context);
  return {context, actor, strategy};
}
const ema = context => [...context.fairValueMidpointEmas.values()][0]?.value;

test("EMA uses elapsed time and rendering does not advance it", () => {
  const {context, actor, strategy} = page();
  context.updateFairValueMidpointEmas(0);
  assert.equal(ema(context), 100);
  actor.fair_value_number = 99;
  context.updateFairValueMidpointEmas(10000);
  assert.ok(Math.abs(ema(context)) < 1e-10);
  context.updateFairValueMidpointEmas(20000);
  assert.ok(Math.abs(ema(context) + 50) < 1e-10);
  assert.match(context.renderFairValueMidpointEma(strategy), /-50.00/);
  context.renderFairValueMidpointEma(strategy);
  assert.ok(Math.abs(ema(context) + 50) < 1e-10);
});

test("invalid data and new sessions reset the EMA", () => {
  const {context, actor, strategy} = page();
  context.updateFairValueMidpointEmas(0);
  context.books.get("TEST.USD").mid = 0;
  context.updateFairValueMidpointEmas(1000);
  assert.equal(ema(context), undefined);
  assert.match(context.renderFairValueMidpointEma(strategy), /—/);
  context.books.get("TEST.USD").mid = 100;
  actor.fair_value_number = 102;
  context.updateFairValueMidpointEmas(2000);
  assert.equal(ema(context), 200);
  strategy.session_id = "new";
  actor.fair_value_number = 99;
  context.updateFairValueMidpointEmas(3000);
  assert.equal(ema(context), -100);
  assert.equal(context.fairValueMidpointEmas.size, 1);
  strategy.online = false;
  context.updateFairValueMidpointEmas(4000);
  assert.equal(context.fairValueMidpointEmas.size, 0);
});

test("equal actors share a display; different actor histories stay distinct", () => {
  const {context, actor, strategy} = page();
  strategy.actors.push({...actor, actor_id: "ask"});
  context.updateFairValueMidpointEmas(0);
  assert.equal((context.renderFairValueMidpointEma(strategy).match(/<div/g) || []).length, 1);
  strategy.actors[1].fair_value_number = 103;
  context.updateFairValueMidpointEmas(10000);
  assert.equal((context.renderFairValueMidpointEma(strategy).match(/<div/g) || []).length, 2);
});

test("the ladder shows the fair value of the one strategy still running", () => {
  const {context, strategy} = page();
  for (const [start, end] of [
    ["function strategyInstruments(", "function strategyLaddersVisible("],
    ["function renderLadderFairValue(", "function renderOrderTotals("],
    ["function formatPrice(", "function initialMaxLevels("],
  ]) vm.runInContext(source.slice(source.indexOf(start), source.indexOf(end)), context);
  context.strategyTelemetryStatus = s => ({label: s.online ? "Online" : "Offline"});
  const stopped = {...strategy, strategy_id: "two", online: false};
  context.strategies.set("two", stopped);
  assert.match(context.renderLadderFairValue("TEST.USD"), /101/);
  stopped.online = true;
  assert.equal(context.renderLadderFairValue("TEST.USD"), "");
});
