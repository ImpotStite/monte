import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const source = readFileSync(new URL("../src/ui/viewer.js", import.meta.url), "utf8");

/// The strategy panel's input and click handlers, for one strategy whose drawdown limits are 50 and 100.
function panel() {
  const handlers = {};
  const context = vm.createContext({
    els: { strategyPanel: { addEventListener: (type, handler) => { handlers[type] = handler; } } },
    strategies: new Map([["Strategy:s", { strategy_id: "Strategy:s", drawdown_reduce: 50, drawdown_shutdown: 100 }]]),
    strategyControlDrafts: new Map(),
    sent: [],
    alerts: [],
    markStrategyPanelInteraction() {},
  });
  context.window = { alert: message => context.alerts.push(message) };
  context.sendStrategyControl = (_strategyId, payload) => context.sent.push(payload);
  for (const [start, end] of [
    ['els.strategyPanel.addEventListener("input"', 'els.strategyPanel.addEventListener("change"'],
    ['els.strategyPanel.addEventListener("click"', 'els.strategyPanel.addEventListener("focusout"'],
    ["function updateStrategyDraftField(", "async function sendStrategyControl("],
  ]) {
    vm.runInContext(source.slice(source.indexOf(start), source.indexOf(end)), context);
  }
  const target = (dataset, value) => ({
    value,
    closest: selector => (selector.includes("data-strategy-") ? { dataset } : null),
  });
  return {
    context,
    type: (field, value) => handlers.input({ target: target({ strategyId: "Strategy:s", strategyControl: field }, value) }),
    apply: () => handlers.click({ target: target({ strategyId: "Strategy:s", strategyAction: "set-drawdown" }) }),
  };
}

test("Apply refuses a blank drawdown field instead of sending 0, which turns the limit off", () => {
  const { context, type, apply } = panel();
  // A number input reads "" when it is cleared or holds text it cannot parse, such as "5,000".
  type("drawdown_shutdown", "");
  apply();
  assert.equal(context.sent.length, 0);
  assert.equal(context.alerts.length, 1);

  type("drawdown_shutdown", "0");
  apply();
  assert.equal(JSON.stringify(context.sent), '[{"command":"set_drawdown_params","drawdown_reduce":50,"drawdown_shutdown":0}]');
});

test("a failed mode change puts the menu back on the strategy's own mode", async () => {
  const replies = {
    refused: async () => ({ ok: true, text: async () => '{"accepted":false,"message":"refused"}' }),
    unreachable: async () => { throw new Error("network error"); },
  };
  for (const [name, fetch] of Object.entries(replies)) {
    let change;
    const menu = { value: "Stopped", closest: () => ({ dataset: { strategyId: "Strategy:s", strategyControl: "mode" } }) };
    const redraws = [];
    const context = vm.createContext({
      els: { strategyPanel: { addEventListener: (_type, handler) => { change = handler; }, querySelector: () => menu } },
      strategies: new Map([["Strategy:s", { strategy_id: "Strategy:s", mode: "Normal" }]]),
      strategyControlDrafts: new Map(),
      strategyControlBusy: new Set(),
      viewerControlToken: "",
      window: { alert() {} },
      CSS: { escape: id => id },
      markStrategyPanelInteraction() {},
      render() {},
      renderStrategyPanel: ({ force = false } = {}) => redraws.push(force),
      fetch,
    });
    for (const [start, end] of [
      ['els.strategyPanel.addEventListener("change"', 'els.strategyPanel.addEventListener("pointerdown"'],
      ["function updateStrategyDraftField(", "function renderStatus("],
    ]) {
      vm.runInContext(source.slice(source.indexOf(start), source.indexOf(end)), context);
    }
    change({ target: menu });
    assert.equal(context.draftForStrategy("Strategy:s").mode, "Stopped", name);
    await new Promise(setImmediate);
    assert.equal(context.draftForStrategy("Strategy:s").mode, "Normal", name);
    assert.equal(menu.value, "Normal", name);
    // A forced redraw would take the focus from another input.
    assert.ok(!redraws.includes(true), name);
  }
});
