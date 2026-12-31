import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

const source = readFileSync(new URL("../src/ui/viewer.js", import.meta.url), "utf8");
const line = (id, text) => ({ id, text, level: "info" });

/// A page with strategy "s" open, talking to a viewer whose stored lines are `server.lines`.
function page(server) {
  const listeners = {};
  const context = vm.createContext({
    logStrategyId: "s", logLines: [], logRequestToken: 0, LOG_LINE_LIMIT: 2000,
    strategyErrorCounts: new Map(), books: new Map(), ladders: new Set(), latestStatus: null,
    els: { strategiesPanel: { open: true }, logBody: {} },
    renderLog() {}, renderStatus() {}, renderStrategyPanel() {}, loadChartHistory() {},
    logLineVisible: () => false, escapeHtml: String,
    fetch: () => server.fetch(),
    EventSource: class {
      addEventListener(name, listener) { listeners[name] = listener; }
      close() {}
    },
  });
  for (const [start, end] of [
    ["async function loadLogHistory(", "/// Pressing Chart on"],
    ["function applyStrategyLog(", "function renderLog("],
    ["let events;", "syncLadderSubscriptions();\nupdatePanelVisibility();"],
  ]) {
    vm.runInContext(source.slice(source.indexOf(start), source.indexOf(end)), context);
  }
  context.syncLadderSubscriptions();
  return {
    async connect() {
      listeners.open();
      await new Promise(resolve => setImmediate(resolve));
    },
    stream: (...lines) => listeners.strategy_log({ data: JSON.stringify({ strategy_id: "s", lines }) }),
    texts: () => Array.from(context.logLines, entry => entry.text),
  };
}
const viewer = lines => {
  const server = {
    lines,
    fetch: async () => ({ ok: true, json: async () => ({ lines: server.lines }) }),
  };
  return server;
};

test("reconnecting to the same viewer adds the lines it missed", async () => {
  const server = viewer([line(1, "a"), line(2, "b")]);
  const tab = page(server);
  await tab.connect();
  server.lines = [...server.lines, line(3, "c")];
  await tab.connect();
  assert.deepEqual(tab.texts(), ["a", "b", "c"]);
});

test("reconnecting to a restarted viewer drops the old viewer's lines", async () => {
  const server = viewer([line(1, "old 1"), line(2, "old 2"), line(3, "old 3")]);
  const tab = page(server);
  await tab.connect();
  server.lines = [line(1, "new 1")];
  await tab.connect();
  assert.deepEqual(tab.texts(), ["new 1"]);
  tab.stream(line(2, "new 2"));
  assert.deepEqual(tab.texts(), ["new 1", "new 2"]);
});

test("a failed history request keeps the lines until one succeeds", async () => {
  const server = viewer([line(1, "a"), line(2, "b")]);
  const tab = page(server);
  await tab.connect();
  const { fetch } = server;
  server.fetch = async () => ({ ok: false, status: 503 });
  await tab.connect();
  assert.deepEqual(tab.texts(), ["a", "b"]);
  server.fetch = fetch;
  server.lines = [line(1, "new 1")];
  await tab.connect();
  assert.deepEqual(tab.texts(), ["new 1"]);
});

test("lines that stream in during the history request follow it once", async () => {
  const server = viewer([line(1, "old 1"), line(2, "old 2")]);
  const tab = page(server);
  await tab.connect();
  let respond;
  server.fetch = () => new Promise(resolve => { respond = resolve; });
  const connected = tab.connect();
  tab.stream(line(1, "new 1"));
  tab.stream(line(2, "new 2"));
  respond({ ok: true, json: async () => ({ lines: [line(1, "new 1")] }) });
  await connected;
  assert.deepEqual(tab.texts(), ["new 1", "new 2"]);
});

test("feed statuses show only when a feed loses its book or gets one", () => {
  const status = (instrument, ...problems) => ({
    kind: "feed_status", level: "info", instrument, feed_status: { valid: problems.length === 0, problems },
  });
  const cases = [
    [status("A"), true], // its first book
    [status("A", "stale"), false],
    [status("A"), false],
    [status("A", "unseeded"), true],
    [status("B"), true],
    [status("A", "stale", "unseeded"), true],
    [status("A", "stale"), false],
    [status("A"), true],
    [{ kind: "new_session", level: "info" }, true],
    [status("A"), true],
    [{ kind: "ack", level: "info" }, true],
  ];
  const context = vm.createContext({
    logLines: cases.map(([entry]) => entry), els: { logErrorsOnly: { checked: false } },
  });
  vm.runInContext(
    source.slice(source.indexOf("function logLineVisible("), source.indexOf("// Order actions take")), context,
  );
  assert.deepEqual(cases.map(([entry]) => context.logLineVisible(entry)), cases.map(([, shown]) => shown));
  context.els.logErrorsOnly.checked = true;
  assert.equal(context.logLineVisible(cases[3][0]), false);
});
