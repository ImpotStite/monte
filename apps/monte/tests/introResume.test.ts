import { test } from "node:test";
import assert from "node:assert/strict";
import { initialIntro, rememberIntro } from "../src/features/onboarding/intro.ts";

test("a generation change before the save response keeps Connect open across reloads", async t => {
  const saved = new Map<string, string>();
  const storage = Object.getOwnPropertyDescriptor(globalThis, "sessionStorage");
  Object.defineProperty(globalThis, "sessionStorage", { configurable: true, value: {
    getItem: (key: string) => saved.get(key) ?? null,
    setItem: (key: string, value: string) => saved.set(key, value),
    removeItem: (key: string) => saved.delete(key),
  } });
  const start = () => initialIntro({ page: "overview" }, true, false);
  const reloads: ReturnType<typeof start>[] = [];
  Object.assign(globalThis, {
    document: { querySelector: () => ({ content: "0:test" }) },
    window: { location: { search: "" }, clearTimeout, setTimeout },
    location: { reload: () => reloads.push(start()) },
  });
  t.after(() => {
    for (const key of ["document", "window", "location", "sessionStorage"]) Reflect.deleteProperty(globalThis, key);
    if (storage) Object.defineProperty(globalThis, "sessionStorage", storage);
  });
  t.mock.method(globalThis, "fetch", async () => Response.json({ generation: 1 }));
  const { watchConnection } = await import("../src/features/connection/desktop.ts");
  rememberIntro(0);
  assert.equal(start(), 0);
  rememberIntro(1);
  const stop = watchConnection(() => assert.fail("The old document must reload first"));
  await new Promise<void>(resolve => setImmediate(resolve));
  stop?.();
  assert.deepEqual(reloads, [1]);
  assert.equal(start(), 1);
  assert.equal(initialIntro({ page: "settings" }, true, false), 1);
  assert.equal(initialIntro({ page: "settings" }, false, false), 1);
  assert.equal(initialIntro({ page: "watch" }, true, true), null);
  assert.equal(initialIntro({ page: "drawer" }, true, false), null);

  // Later steps also need a fresh connection check after a reload.
  rememberIntro(3);
  assert.equal(start(), 1);
  rememberIntro(null);
  assert.equal(start(), "checking");
  assert.equal(initialIntro({ page: "settings", tab: "connection" }, true, false), null);
});
