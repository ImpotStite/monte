import { test } from "node:test";
import assert from "node:assert/strict";
import type { DesktopStatus } from "../src/features/connection/desktop.ts";
import { desktopIntro, initialIntro, listenForSetup, showIntro } from "../src/features/onboarding/intro.ts";
import { openConnectionSettings } from "../src/app/connection.ts";
import { parseRoute, routeHref } from "../src/app/router.ts";
import { DEFAULT_PREFS, validPrefs } from "../src/lib/prefs.ts";

function desktop(phase: string): DesktopStatus {
  return {
    generation: 0,
    direct: phase === "direct",
    status: { phase, host: "", detail: "" },
    settings: { sshHost: "", remotePort: 0 },
  };
}

test("finishing the mock leaves the first SSH welcome pending, even with a saved connection", () => {
  const prefs = { ...DEFAULT_PREFS, introDone: true };
  assert.deepEqual(desktopIntro(desktop("direct"), prefs), { key: "introDone", step: null });
  for (const phase of ["unset", "connecting", "up", "down"]) {
    assert.deepEqual(desktopIntro(desktop(phase), prefs), { key: "tunnelIntroDone", step: 0 });
  }
});

test("finishing SSH does not skip the mock, and an unset connection reopens setup", () => {
  const prefs = { ...DEFAULT_PREFS, tunnelIntroDone: true };
  assert.deepEqual(desktopIntro(desktop("direct"), prefs), { key: "introDone", step: 0 });
  assert.equal(desktopIntro(desktop("up"), prefs).step, null);
  assert.equal(desktopIntro(desktop("unset"), prefs).step, 1);
});

test("the main desktop window waits for the first successful status check before showing the console", () => {
  assert.equal(initialIntro({ page: "overview" }, true, false), "checking");
  assert.equal(initialIntro({ page: "strategy", id: "demo" }, true, false), "checking");
  assert.equal(initialIntro({ page: "settings", tab: "connection" }, true, false), null);
  assert.equal(initialIntro({ page: "overview" }, false, false), null);
  assert.equal(initialIntro({ page: "overview" }, true, true), null);
  assert.equal(initialIntro({ page: "watch" }, true, false), null);
  assert.equal(initialIntro({ page: "drawer" }, true, false), null);
});

test("legacy preferences do not mark the SSH welcome as seen", () => {
  const legacy = { ...DEFAULT_PREFS, introDone: true };
  Reflect.deleteProperty(legacy, "tunnelIntroDone");
  assert.equal(validPrefs(legacy).tunnelIntroDone, false);
});

test("the native menu opens Connection from another settings tab and General can still replay the tour", () => {
  const local = Object.assign(new EventTarget(), { location: { hash: "#/settings/appearance" } });
  Object.assign(globalThis, { window: local });
  let introductions = 0;
  const stop = listenForSetup(target => {
    if (target === "connection") openConnectionSettings();
    else introductions++;
  });
  try {
    local.dispatchEvent(new CustomEvent("monte:intro", { detail: 1 }));
    assert.equal(introductions, 0);
    assert.equal(local.location.hash, "#/settings/connection");
    const route = parseRoute(local.location.hash);
    assert.deepEqual(route, { page: "settings", tab: "connection" });
    assert.equal(routeHref(route), local.location.hash);
    showIntro();
    assert.equal(introductions, 1);
  } finally {
    stop();
    Reflect.deleteProperty(globalThis, "window");
  }
});

test("general and unrecognized settings tabs keep the default settings route", () => {
  assert.equal(routeHref({ page: "settings", tab: "general" }), "#/settings");
  assert.deepEqual(parseRoute("#/settings/unknown"), { page: "settings" });
});
