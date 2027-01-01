import { test } from "node:test";
import assert from "node:assert/strict";

// The module reads the page's host at load, for its label.
(globalThis as { window?: unknown }).window ??= { location: { host: "test" } };
const { checkStrategyCount, controlRefusal, parseControlBody, retryDelay } = await import("../src/lib/api.ts");

test("a one-off strategy check distinguishes zero from unreadable snapshots", async t => {
  const status = { connection: "connected" };
  let response = Response.json({ status, strategies: [] });
  const request = t.mock.method(globalThis, "fetch", async () => response);
  assert.equal(await checkStrategyCount(), 0);
  const [path, options] = request.mock.calls[0].arguments;
  assert.equal(path, "/state.json");
  assert.ok(options);
  assert.equal(options.cache, "no-store");
  assert.equal(options.method ?? "GET", "GET");
  response = Response.json({ status, strategies: [{ strategy_id: "example" }] });
  assert.equal(await checkStrategyCount(), 1);
  for (response of [Response.json({}), Response.json({ status, strategies: [null] }),
    new Response("invalid"), Response.json({ status, strategies: [] }, { status: 503 })]) {
    assert.equal(await checkStrategyCount(), null);
  }
});

test("parseControlBody reads a JSON object as it is", () => {
  assert.deepEqual(parseControlBody('{"accepted":true,"message":"ok"}'), { accepted: true, message: "ok" });
});

test("parseControlBody takes anything else as the message", () => {
  assert.deepEqual(parseControlBody("  refused: read only \n"), { message: "refused: read only" });
  assert.deepEqual(parseControlBody("[1,2]"), { message: "[1,2]" });
  assert.deepEqual(parseControlBody("null"), { message: "null" });
  assert.deepEqual(parseControlBody("   "), {});
});

test("retryDelay grows, then holds at its longest wait", () => {
  const waits = Array.from({ length: 12 }, (_, i) => retryDelay(i));
  for (let i = 1; i < waits.length; i += 1) assert.ok(waits[i] >= waits[i - 1]);
  assert.equal(retryDelay(1000), waits[waits.length - 1]);
});

test("controlRefusal tells a missing control token from a read-only backend", () => {
  assert.equal(controlRefusal(403, "strategy control requires a valid X-Control-Token header"), "token");
  assert.equal(controlRefusal(403, "strategy control is disabled: the viewer runs with --read-only"), "read-only");
  // An older backend, or a refusal with no message, is read-only as before.
  assert.equal(controlRefusal(403, "HTTP 403"), null);
  // Not a refusal of every control: a bad request, or no strategy answering.
  assert.equal(controlRefusal(502, "strategy control request is missing strategy_id"), null);
  assert.equal(controlRefusal(200, ""), null);
});
