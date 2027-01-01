import { test } from "node:test";
import assert from "node:assert/strict";
import { PALETTES, contrast, hexToOklch, huesClash, oklchToHex, resolvePalette, themeVars, type Mode } from "../src/lib/appearance.ts";

// The text inks the tokens use on any ground (tokens.css): text and muted.
const INK: Record<Mode, { text: string; muted: string }> = {
  dark: { text: "#f4f4f5", muted: oklchToHex({ l: 0.72, c: 0, h: 0 }) },
  light: { text: "#18181b", muted: "#52525b" },
};

test("hex and OKLCH convert both ways", () => {
  for (const hex of ["#000000", "#ffffff", "#8b93f8", "#2a2350", "#e0712c"]) {
    assert.equal(oklchToHex(hexToOklch(hex)), hex);
  }
});

test("every palette keeps text readable on its frame and surfaces, in both modes", () => {
  for (const palette of PALETTES) {
    for (const mode of ["dark", "light"] as Mode[]) {
      const { ground } = resolvePalette(palette.id, mode);
      for (const name of ["chrome", "bg", "surface", "raised", "sunken"] as const) {
        const text = contrast(hexToOklch(INK[mode].text), ground[name]);
        const muted = contrast(hexToOklch(INK[mode].muted), ground[name]);
        assert.ok(text >= 7, `${palette.id} ${mode} ${name}: text ${text.toFixed(2)}`);
        assert.ok(muted >= 4.5, `${palette.id} ${mode} ${name}: muted ${muted.toFixed(2)}`);
      }
      const accent = contrast(ground.accent, ground.bg);
      assert.ok(accent >= 3, `${palette.id} ${mode}: accent ${accent.toFixed(2)}`);
    }
  }
});

test("a custom pick that would not read is moved until it does, and says so", () => {
  for (const mode of ["dark", "light"] as Mode[]) {
    for (const chrome of ["#ffffff", "#000000", "#ff00ff", "#3a5f2b", "#f0e6c8"]) {
      for (const accent of ["#000000", "#ffffff", "#7f7fff", "#00d0ff"]) {
        const r = resolvePalette("custom", mode, { chrome, accent });
        const muted = contrast(hexToOklch(INK[mode].muted), r.ground.chrome);
        assert.ok(muted >= 4.5, `${mode} chrome ${chrome}: muted ${muted.toFixed(2)}`);
        assert.ok(contrast(r.ground.accent, r.ground.bg) >= 3, `${mode} accent ${accent} on ${chrome}`);
      }
    }
  }
  assert.equal(resolvePalette("custom", "dark", { chrome: "#ffffff", accent: "#7f7fff" }).adjusted.chrome, true);
  assert.equal(resolvePalette("custom", "dark", { chrome: "#2a2350", accent: "#8b93f8" }).adjusted.chrome, false);
  assert.equal(resolvePalette("custom", "light", { chrome: "#e6e1f7", accent: "#5b54c9" }).adjusted.chrome, false);
});

test("accents that look like an alert or a side of the book are flagged", () => {
  assert.equal(huesClash(hexToOklch("#e5484d").h, hexToOklch("#e5484d").c), true);
  assert.equal(huesClash(hexToOklch("#30a46c").h, hexToOklch("#30a46c").c), true);
  assert.equal(huesClash(hexToOklch("#8b93f8").h, hexToOklch("#8b93f8").c), false);
  assert.equal(huesClash(hexToOklch("#888888").h, hexToOklch("#888888").c), false);
});

test("monte's own palette changes nothing; market colours are their own choice", () => {
  assert.deepEqual(themeVars("monte", "dark"), {});
  const vars = themeVars("plum", "dark", { market: "green-red" });
  assert.ok(vars["--color-bid"] && vars["--color-ask"] && vars["--color-chrome"]);
  assert.equal(vars["--color-critical"], undefined, "a palette never touches alert colours");
});
