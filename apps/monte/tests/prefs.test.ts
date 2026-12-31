import { test } from "node:test";
import assert from "node:assert/strict";
import { DEFAULT_PREFS, LEVELS, loadPrefs, validPrefs, type Prefs } from "../src/lib/prefs.ts";

const prefs = (over: Record<string, unknown>) => validPrefs({ ...DEFAULT_PREFS, ...over } as Prefs);

test("validPrefs keeps what it understands", () => {
  assert.deepEqual(validPrefs({ ...DEFAULT_PREFS }), { ...DEFAULT_PREFS, notify: DEFAULT_PREFS.notify === true });
});

test("validPrefs puts back unknown choices", () => {
  const out = prefs({ strategyTab: "gone", tableView: "nope", strategyView: "x", marketView: "y", marketWindow: 7 });
  assert.equal(out.strategyTab, DEFAULT_PREFS.strategyTab);
  assert.equal(out.tableView, DEFAULT_PREFS.tableView);
  assert.equal(out.strategyView, DEFAULT_PREFS.strategyView);
  assert.equal(out.marketView, DEFAULT_PREFS.marketView);
  assert.equal(out.marketWindow, DEFAULT_PREFS.marketWindow);
});

test("validPrefs clamps numbers and drops malformed lists", () => {
  const out = prefs({
    levels: 9999, bookLevels: "abc",
    instrumentViews: { active: "A", items: [{ name: "A", panels: [{ instrument: "a" }, null, { instrument: 3 }] }] },
    layouts: { ok: ["x", "y"], bad: [1], worse: "z" },
    expanded: "no",
  });
  assert.equal(out.levels, LEVELS.max);
  assert.equal(out.bookLevels, DEFAULT_PREFS.bookLevels);
  assert.deepEqual(out.instrumentViews.items[0].panels, [{ instrument: "a" }]);
  assert.deepEqual(out.layouts, { ok: ["x", "y"] });
  assert.deepEqual(out.expanded, []);
});

test("validPrefs reads booleans strictly where off is the default, loosely where on is", () => {
  const out = prefs({ notify: "yes", characterKeys: undefined, marketOrders: null });
  assert.equal(out.notify, false);
  assert.equal(out.characterKeys, true);
  assert.equal(out.marketOrders, true);
});

test("a light OS only affects the initial theme when System was chosen", () => {
  const storage = Object.getOwnPropertyDescriptor(globalThis, "localStorage");
  const browser = Object.getOwnPropertyDescriptor(globalThis, "window");
  let saved: string | null = null;
  try {
    Object.defineProperty(globalThis, "window", { configurable: true, value: { matchMedia: () => ({ matches: true }) } });
    Object.defineProperty(globalThis, "localStorage", { configurable: true, value: { getItem: () => saved } });
    const theme = () => {
      const { themeMode, theme } = loadPrefs();
      return [themeMode, theme];
    };
    assert.deepEqual(theme(), ["dark", "dark"]);
    saved = JSON.stringify({ themeMode: "invalid", theme: "light" });
    assert.deepEqual(theme(), ["dark", "dark"]);
    saved = JSON.stringify({ themeMode: "dark", theme: "light" });
    assert.deepEqual(theme(), ["dark", "dark"]);
    saved = JSON.stringify({ theme: "light" });
    assert.deepEqual(theme(), ["light", "light"]);
    saved = JSON.stringify({ themeMode: "system", theme: "dark" });
    assert.deepEqual(theme(), ["system", "light"]);
  } finally {
    if (storage) Object.defineProperty(globalThis, "localStorage", storage);
    else Reflect.deleteProperty(globalThis, "localStorage");
    if (browser) Object.defineProperty(globalThis, "window", browser);
    else Reflect.deleteProperty(globalThis, "window");
  }
});
