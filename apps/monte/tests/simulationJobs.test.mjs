import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { setImmediate } from "node:timers/promises";
import { createSimulationJobs } from "../mock/simulationJobs.mjs";
import { comparisonIds, fetchRunner, readReport, running } from "../src/features/simulations/jobs.ts";

const address = "localhost:8790";
const headers = { host: address, origin: "http://" + address, "x-monte-simulation": "1" };
const spec = JSON.stringify({ start_ns: 1, end_ns: 2, instruments: ["X.AUSDC"] });
const hash = text => createHash("sha256").update(text).digest("hex");
const plan = {
  specHash: hash(spec),
  title: "Test", hypothesis: "Check fills", demo: false, available: true, phase: "training", dataset: null,
  cases: ["Test"], baseline: null, start: "1", end: "2", instruments: ["X.AUSDC"], id: "a".repeat(64),
};

function harness(scan = () => ({ plans: [plan], warning: "" })) {
  const calls = [];
  const runner = createSimulationJobs(async (id, progress, signal) => {
    if (id === "catalog") return scan();
    return new Promise((resolve, reject) => {
      calls.push({ resolve, reject, progress, signal });
      signal.addEventListener("abort", () => reject(new Error("Cancelled")));
    });
  });
  async function send(suffix = "", method = "GET", overrides = {}) {
    const req = { socket: { remoteAddress: "127.0.0.1" }, headers: { ...headers, ...overrides }, method, resume() {} };
    let code, data;
    await runner.handle(req, {
      writeHead(status) { code = status; },
      end(body) { data = JSON.parse(body); },
    }, "/simulations/jobs" + suffix);
    return { code, data };
  }
  return { send, calls, runner };
}

test("reopening the picker discovers new plans but cannot start a preview", async () => {
  const preview = { ...plan, id: "b".repeat(64), available: false };
  let scans = 0;
  const { send, calls } = harness(() => ({ plans: ++scans === 1 ? [plan] : [plan, preview], warning: "" }));
  const { ticket } = (await send()).data;
  assert.equal((await send()).data.plans.length, 1);
  const picker = (await send("/plans")).data;
  assert.deepEqual(picker.plans, [plan, preview]);
  assert.equal(picker.ticket, ticket);
  assert.equal((await send(`/${ticket}/start/${preview.id}`, "POST")).code, 409);
  assert.equal(calls.length, 0);
  assert.equal((await send(`/${ticket}/start/${plan.id}`, "POST")).code, 202);
  assert.equal(scans, 2);
  calls[0].resolve({});
});

test("launch is restricted to local console requests for known plans", async () => {
  const { send, calls } = harness();
  const { data } = await send();
  const path = `/${data.ticket}/start/${plan.id}`;
  for (const invalid of [{ origin: undefined }, { origin: "http://example.invalid" },
    { host: "example.invalid", origin: "http://example.invalid" }, { "x-monte-simulation": undefined }]) {
    assert.equal((await send(path, "POST", invalid)).code, 403);
  }
  assert.equal((await send(path, "POST", { "content-length": "32" })).code, 400);
  assert.equal((await send(path, "GET")).code, 404);
  assert.equal((await send(`/${data.ticket}/start/other`, "POST")).code, 404);
  assert.equal(calls.length, 0);
});

test("one launch per ticket, even on a lost response, and no partial report on cancellation", async () => {
  const { send, calls } = harness();
  const { ticket } = (await send()).data;
  const path = `/${ticket}/start/${plan.id}`;
  const starts = await Promise.all([send(path, "POST"), send(path, "POST")]);
  assert.deepEqual(starts.map(s => s.code), [202, 409]);
  assert.equal(calls.length, 1);
  calls[0].progress("running", 6);
  const page = (await send()).data;
  assert.equal(page.jobs[0].fills, 6);
  assert.ok(running(page.jobs[0]));
  assert.equal((await send(`/${page.ticket}/start/${plan.id}`, "POST")).code, 409);
  assert.equal((await send(`/${ticket}/results`)).code, 409);
  assert.equal((await send(`/${ticket}/cancel`, "POST")).code, 202);
  assert.ok(calls[0].signal.aborted);
  await setImmediate();
  assert.equal((await send()).data.jobs[0].status, "cancelled");
  assert.equal((await send(path, "POST")).code, 409);
  assert.equal((await send(`/${ticket}/results`)).code, 409);
});

test("history is bounded, separates reports and cannot cancel the wrong run", async () => {
  const { send, calls, runner } = harness();
  const tickets = [];
  for (let i = 0; i < 6; i++) {
    const { ticket } = (await send()).data;
    tickets.push(ticket);
    await send(`/${ticket}/start/${plan.id}`, "POST");
    if (i > 0) assert.equal((await send(`/${tickets[i - 1]}/cancel`, "POST")).code, 409);
    if (i === 4) calls[i].reject(new Error("Test error"));
    else calls[i].resolve({ test: i });
    await setImmediate();
  }
  const { jobs } = (await send()).data;
  assert.equal(jobs.length, 5);
  assert.equal(jobs[1].status, "failed");
  assert.equal(jobs[1].error, "Test error");
  assert.equal(jobs[0].report, undefined);
  assert.deepEqual((await send(`/${jobs[0].id}/results`)).data, { test: 5 });
  assert.equal((await send(`/${tickets[0]}/results`)).code, 404);
  await send(`/${(await send()).data.ticket}/start/${plan.id}`, "POST");
  runner.close();
  assert.ok(calls.at(-1).signal.aborted);
});

test("client verifies report bytes and matches the job before import", async t => {
  const { send, calls } = harness();
  t.mock.method(globalThis, "fetch", async (url, init) => {
    assert.equal(init.mode, "same-origin");
    assert.equal(init.redirect, "error");
    assert.deepEqual(init.headers, { "X-Monte-Simulation": "1" });
    const { code, data } = await send(url.slice("/simulations/jobs".length), init.method);
    return Response.json(data, { status: code });
  });
  const signal = new AbortController().signal;
  const { ticket } = await fetchRunner(signal);
  const pending = await fetchRunner(signal, `/${ticket}/start/${plan.id}`);
  await assert.rejects(readReport(pending.jobs[0], signal), /completed/);
  const summary = JSON.stringify({ pnl: 1, instr_stats: { "X.AUSDC": {
    num_fills: 1, volume: 2, pass_volume: 2, num_submit_attempts: 1, num_submit_rejects: 0,
  } } });
  const report = {
    "simulation.json": spec, "summary.json": summary,
    "research.json": JSON.stringify({ title: plan.title, hypothesis: plan.hypothesis, phase: plan.phase,
      recorded_at: "2026-01-01T00:00:00Z", spec_sha256: hash(spec), summary_sha256: hash(summary) }),
  };
  calls[0].resolve(report);
  await setImmediate();
  const job = (await fetchRunner(signal)).jobs[0];
  const run = await readReport(job, signal);
  assert.equal(run.cases[0].summary.pnl, 1);
  await assert.rejects(readReport({ ...job, plan: { ...plan, title: "Different" } }, signal), /match/);
  await assert.rejects(readReport({ ...job, plan: { ...plan, specHash: hash("other settings") } }, signal), /match/);
  report["summary.json"] += " ";
  await assert.rejects(readReport(job, signal), /differs/);
});

test("the suggested baseline remains selected when a batch exceeds four cases", () => {
  const cases = Array.from({ length: 6 }, (_, index) => ({ id: String(index), replay: { baseline: index === 5 } }));
  assert.deepEqual(comparisonIds({ cases }), ["0", "1", "2", "5"]);
});

test("a run shows what the simulator warned about, up to a limit", async () => {
  const { send, calls } = harness();
  const { ticket } = (await send()).data;
  await send(`/${ticket}/start/${plan.id}`, "POST");
  calls[0].progress("running");
  assert.equal((await send()).data.jobs[0].warnings, undefined);
  for (let i = 0; i < 20; i++) calls[0].progress("running", undefined, `assumed tick ${i}`);
  const { warnings } = (await send()).data.jobs[0];
  assert.equal(warnings.length, 16);
  assert.equal(warnings[0], "assumed tick 0");
  calls[0].resolve({});
});
