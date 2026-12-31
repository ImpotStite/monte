import { test } from "node:test";
import assert from "node:assert/strict";
import { openSection } from "../src/features/strategy/openSection.ts";

test("Controls scrolls only the page, keeping the wrapped header and the tabs visible", () => {
  const frames: FrameRequestCallback[] = [];
  const scrolls: ScrollToOptions[] = [];
  const focus: string[] = [];
  const target = (name: string) => ({
    focus(options: FocusOptions) {
      assert.equal(options.preventScroll, true);
      focus.push(name);
    },
  });
  const page = {
    scrollTop: 140,
    getBoundingClientRect: () => ({ top: 77, bottom: 711 }),
    querySelector: (selector: string) => selector === ".ds-page-header" ? { offsetHeight: 134 } : null,
    scrollTo: (options: ScrollToOptions) => scrolls.push(options),
  };
  const tabs = { getBoundingClientRect: () => ({ top: 600 }) };
  const mode = { ...target("mode"), getBoundingClientRect: () => ({ bottom: 1300 }) };
  const panel = {
    ...target("panel"),
    isConnected: true,
    closest: (selector: string) => selector === ".frame__page" ? page : selector === ".strategy__sections" ? tabs : null,
    querySelector: (selector: string) => selector === ".mode-options" ? { querySelector: () => mode } : null,
  };
  // Each test file has its own process. Flush the store and the pending jump together.
  Object.assign(globalThis, {
    document: { getElementById: (id: string) => id === "strategy-section" ? panel : null },
    window: { matchMedia: () => ({ matches: true }) },
    matchMedia: () => ({ matches: true }),
    requestAnimationFrame: (fn: FrameRequestCallback) => frames.push(fn),
  });
  const flush = () => { while (frames.length) frames.shift()!(0); };
  openSection("controls");
  flush();
  assert.deepEqual(scrolls, [{ top: 529, behavior: "instant" }]);
  assert.deepEqual(focus, ["panel"]);

  // A reordered mode card is below the fold. The shortcut follows it.
  openSection("controls", { focusMode: true });
  flush();
  assert.equal(scrolls[1].top, 729);
  assert.deepEqual(focus, ["panel", "mode"]);

  openSection("orders");
  panel.isConnected = false;
  flush();
  assert.equal(scrolls.length, 2);
  assert.equal(focus.length, 2);
});
