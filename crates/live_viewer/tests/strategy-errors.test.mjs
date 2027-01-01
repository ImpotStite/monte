import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const source = readFileSync(new URL("../src/ui/viewer.js", import.meta.url), "utf8");
function page() {
  const context = vm.createContext({
    strategyErrorCounts: new Map(), logStrategyId: "", logLines: [],
    logRequestToken: 0, LOG_LINE_LIMIT: 2000,
    els: { strategiesPanel: { open: true } },
    renderStrategyPanel() {}, renderLog() {}, syncUrlParams() {},
    loadLogHistory: async () => {}, logLineVisible: () => false,
  });
  for (const [start, end] of [
    ["const FILL_RACE_KINDS =", "const strategyControlDrafts ="],
    ["async function selectLogStrategy(", "async function loadLogHistory("],
    ["function applyStrategyLog(", "function renderLog("],
  ]) {
    vm.runInContext(source.slice(source.indexOf(start), source.indexOf(end)), context);
  }
  return context;
}
const send = (context, strategy_id, levels) => context.applyStrategyLog({
  strategy_id, lines: levels.map(level => ({ level })),
});
const count = (context, id) => context.strategyErrorCounts.get(id) || 0;

test("errors accumulate per strategy and only count error lines", () => {
  const context = page();
  send(context, "a", ["error", "warn", "info", "error"]);
  send(context, "b", ["error"]);
  send(context, "a", ["error"]);
  context.applyStrategyLog({ strategy_id: "a" });
  assert.equal(count(context, "a"), 3);
  assert.equal(count(context, "b"), 1);
  assert.equal(count(page(), "a"), 0, "another page has independent counts");
});

test("opening clears only that strategy; closing resumes counting", async () => {
  const context = page();
  send(context, "a", ["error"]);
  send(context, "b", ["error"]);
  await context.selectLogStrategy("a");
  assert.equal(count(context, "a"), 0);
  assert.equal(count(context, "b"), 1);
  send(context, "a", ["error", "error"]);
  assert.equal(count(context, "a"), 0);
  assert.equal(context.logLines.length, 2, "open log still receives lines");
  await context.selectLogStrategy("b");
  assert.equal(count(context, "b"), 0);
  send(context, "a", ["error"]);
  assert.equal(count(context, "a"), 1);
  await context.selectLogStrategy("b");
  send(context, "b", ["error"]);
  assert.equal(count(context, "b"), 1);
});

test("collapsed strategy panel still counts errors", () => {
  const context = page();
  context.els.strategiesPanel.open = false;
  send(context, "a", ["error"]);
  assert.equal(count(context, "a"), 1);
});

test("fill races and post-only crosses are not counted, other rejects are", () => {
  const counted = (kind, reject_reason) => {
    const context = page();
    context.applyStrategyLog({
      strategy_id: "a", lines: [{ level: "error", kind, reject_reason }],
    });
    return count(context, "a");
  };
  for (const [kind, reason] of [
    ["cancel_reject", "order_already_filled"],
    ["modify_reject", "replaced_order_gone"],
    ["reject", "post_only_would_cross"],
    ["modify_reject", "post_only_would_cross"],
  ]) assert.equal(counted(kind, reason), 0, `${kind} ${reason}`);
  for (const [kind, reason] of [
    ["reject", "rate_limited"],
    ["reject", "order_already_filled"],
    ["cancel_reject", "venue_error"],
    ["error", undefined],
  ]) assert.equal(counted(kind, reason), 1, `${kind} ${reason}`);
});

test("a refused modify's rolled-back cancel counts only if the modify does", () => {
  const counted = (...lines) => {
    const context = page();
    context.applyStrategyLog({
      strategy_id: "a", lines: lines.map(line => ({ level: "error", ...line })),
    });
    return count(context, "a");
  };
  const rollback = internal_order_id => ({
    kind: "cancel_reject", reject_reason: "batch_rolled_back", internal_order_id,
  });
  const modify = (reject_reason, replaces_order_id) => ({
    kind: "modify_reject", reject_reason, internal_order_id: "new", replaces_order_id,
  });
  const cross = modify("post_only_would_cross", "old");
  assert.equal(counted(rollback("old"), cross), 0);
  assert.equal(counted(cross, rollback("old")), 0, "either order");
  assert.equal(counted(rollback("old"), modify("venue_error", "old")), 2);
  assert.equal(counted(rollback("other"), cross), 1, "another order's rollback");
  assert.equal(counted(rollback("old")), 1, "no modify to explain it");
  assert.equal(counted({ ...rollback("old"), reject_reason: "venue_error" }, cross), 1);
  assert.equal(counted(rollback(undefined), modify("post_only_would_cross", undefined)), 1,
    "missing IDs do not match");
});

const rollbackLine = {
  level: "error", kind: "cancel_reject", reject_reason: "batch_rolled_back",
  internal_order_id: "old", timestamp_ns: 100,
};
const crossLine = {
  level: "error", kind: "modify_reject", reject_reason: "post_only_would_cross",
  replaces_order_id: "old", timestamp_ns: 100,
};

test("split modify rejects correct only the matching strategy's rollback, in either order", () => {
  for (const [first, second] of [[rollbackLine, crossLine], [crossLine, rollbackLine]]) {
    const context = page();
    const update = (strategy_id, ...lines) => context.applyStrategyLog({ strategy_id, lines });
    update("a", first);
    update("b", second);
    send(context, "a", ["error"]);
    assert.equal(count(context, "a"), first === rollbackLine ? 2 : 1);
    update("a", second);
    assert.equal(count(context, "a"), 1);
    assert.equal(count(context, "b"), second === rollbackLine ? 1 : 0);
    update("a", rollbackLine);
    assert.equal(count(context, "a"), 2, "a match is consumed once");
  }
});

test("a later modify, a new session, and opening the log cannot undo unrelated errors", async () => {
  const context = page();
  const update = (...lines) => context.applyStrategyLog({ strategy_id: "a", lines });
  update(rollbackLine);
  update({ ...crossLine, timestamp_ns: 200 });
  assert.equal(count(context, "a"), 1);
  update({ kind: "new_session", level: "info" }, crossLine);
  assert.equal(count(context, "a"), 1);
  await context.selectLogStrategy("a");
  await context.selectLogStrategy("a");
  update(rollbackLine);
  assert.equal(count(context, "a"), 1);
});
