import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { Readable } from "node:stream";
import { test } from "node:test";
import { setImmediate } from "node:timers/promises";
import { parseResponse, parseTurn, resultContext } from "../mock/simulationAgent.mjs";
import { createSimulationJobs } from "../mock/simulationJobs.mjs";
import { askAgent } from "../src/features/simulations/jobs.ts";

const address = "localhost:8790";
const headers = { host: address, origin: "http://" + address, "x-monte-simulation": "1" };
const sources = [{ instrument: "DEMO.MONUSDC", synthetic: true }, { instrument: "X.TEST", synthetic: false }];
const proposal = { instrument: "X.TEST", values: [1, 2] };
const response = { reply: "Compare two widths.", ...proposal };
const draft = { id: "c".repeat(64), available: true };
const request = { messages: ["Compare two widths"] };

function harness(ask, available = true) {
  const calls = [];
  const runner = createSimulationJobs(async (action, _progress, _signal, _env, inputs) => {
    calls.push({ action, inputs });
    if (action === "catalog") return { plans: [], warning: "" };
    if (action === "sources") return sources;
    if (action === "preview") return { ...draft, available };
    return {};
  }, ask);
  async function send(path = "/agent", content = request, extra) {
    const body = content ? Buffer.from(JSON.stringify(content)) : Buffer.alloc(0);
    const req = Object.assign(Readable.from([body]), {
      socket: { remoteAddress: "127.0.0.1" }, method: path ? "POST" : "GET",
      headers: { ...headers, "content-type": "application/json", "content-length": String(body.length), ...extra },
    });
    let code, data;
    const res = Object.assign(new EventEmitter(), {
      writeHead(status) { code = status; },
      end(text) { data = JSON.parse(text); this.emit("close"); },
    });
    await runner.handle(req, res, "/simulations/jobs" + path);
    return { code, data };
  }
  return { send, calls, runner };
}

test("agent is opt-in and accepts only bounded same-origin conversations", async () => {
  assert.equal((await harness(null).send()).code, 404);
  const { send, calls } = harness(async () => response);
  for (const extra of [{ origin: undefined }, { origin: "https://example.invalid" },
    { "x-monte-simulation": undefined }, { "content-type": "text/plain" }, { "content-length": "65537" }]) {
    assert.ok((await send("/agent", request, extra)).code >= 400);
  }
  for (const messages of [[], [" "], ["a", "b"], [12], ["x".repeat(1601)], Array(11).fill("a")]) {
    assert.equal((await send("/agent", { messages })).code, 400);
  }
  assert.equal((await send("/agent", { ...request, jobId: "unknown" })).code, 409);
  assert.equal(calls.length, 0);
});

test("questions, structured plans and launches are separate operations", async () => {
  const { send, calls } = harness(async context => {
    assert.deepEqual(context.turns, [{ role: "user", text: request.messages[0] }]);
    return { ...response, path: "../not-an-input", command: "start" };
  });
  const { data } = await send();
  assert.deepEqual(calls, [{ action: "sources", inputs: undefined }, { action: "preview", inputs: proposal }]);
  assert.equal(data.plan.id, draft.id);
  assert.deepEqual((await send("", null)).data.jobs, []);
  const path = "/" + data.ticket + "/start/" + data.plan.id;
  assert.equal((await send(path, null)).code, 202);
  assert.equal((await send(path, null)).code, 409);
  assert.deepEqual(calls.at(-1), { action: draft.id, inputs: proposal });
  const disabled = harness(async () => response, false);
  const preview = (await disabled.send()).data;
  assert.equal((await disabled.send("/" + preview.ticket + "/start/" + draft.id, null)).code, 409);
  assert.ok(!disabled.calls.some(c => c.action === draft.id));
});

test("unsupported proposals never reach the worker and CLI errors remain private", async () => {
  for (const invalid of [{ instrument: "UNKNOWN" }, { values: [1, 1] }, { values: [0, 5] },
    { values: [1, 2, 3, 4, 5] }, { values: [1.0001, 2] }, { values: [1, "2"] }, { reply: " " }]) {
    assert.throws(() => parseResponse({ ...response, ...invalid }, sources));
  }
  const { send } = harness(async () => { throw new Error("private prompt and paths"); });
  const { code, data } = await send();
  assert.equal(code, 503);
  assert.doesNotMatch(data.error, /private/);
});

test("closing the mock stops the pending request without producing a draft", async () => {
  const { send, calls, runner } = harness((_, signal) => new Promise(resolve => {
    signal.addEventListener("abort", () => resolve(response), { once: true });
  }));
  const pending = send();
  await setImmediate();
  assert.equal((await send()).code, 409);
  runner.close();
  assert.equal((await pending).code, 503);
  assert.deepEqual(calls.map(c => c.action), ["sources"]);
});

test("analysis uses aggregate figures without paths, labels or notes", () => {
  const stats = { num_fills: 1, num_submit_rejects: 2, num_submit_attempts: 4 };
  const summary = { pnl: 3, pnl_after_gas: 2, instr_stats: { X: stats, Y: stats } };
  const job = {
    plan: { demo: false, cases: ["private"], baseline: "private", hypothesis: "private", start: "1", end: "2" },
    report: { "summary.json": JSON.stringify(summary), "research.json": "private" },
  };
  const result = resultContext(job);
  assert.deepEqual(result.cases, [{ case: 1, baseline: true, pnl: 2, fills: 2, rejects: 4, attempts: 8 }]);
  assert.doesNotMatch(JSON.stringify(result), /private/);
});

test("follow-ups use a bounded history and plain answers have no launch ticket", async t => {
  const messages = Array.from({ length: 11 }, (_, i) => String(i));
  t.mock.method(globalThis, "fetch", async (url, init) => {
    assert.equal(url, "/simulations/jobs/agent");
    assert.equal(init.method, "POST");
    assert.equal(init.mode, "same-origin");
    assert.equal(init.redirect, "error");
    const { turns, jobId } = parseTurn(init.body);
    assert.deepEqual(turns.map(t => t.text), messages.slice(-9));
    assert.equal(turns[1].role, "assistant");
    assert.equal(jobId, "sample");
    return Response.json(parseResponse({ reply: "Which market?", instrument: "", values: [] }, sources));
  });
  assert.deepEqual(await askAgent(messages, new AbortController().signal, "sample"), { reply: "Which market?" });
});
