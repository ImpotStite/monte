import { test } from "node:test";
import assert from "node:assert/strict";
import { isCharacterShortcut, keyOf } from "../src/app/keys.ts";

const press = (key: string, extra: Partial<KeyboardEvent> = {}) =>
  keyOf({ key, code: "", metaKey: false, ctrlKey: false, altKey: false, shiftKey: false, ...extra } as KeyboardEvent);

test("letters are lower case, with shift spelled out", () => {
  assert.equal(press("j"), "j");
  assert.equal(press("N", { shiftKey: true }), "shift+n");
  assert.equal(press("k", { metaKey: true }), "mod+k");
  assert.equal(press("k", { ctrlKey: true }), "mod+k");
});

test("a modifier alone is not a key", () => {
  assert.equal(press("Shift", { shiftKey: true }), null);
  assert.equal(press("Meta", { metaKey: true }), null);
});

test("symbols match what they type, whatever it took to type them", () => {
  assert.equal(press("?", { shiftKey: true }), "?");
  assert.equal(press("[", { altKey: true }), "[");
  assert.equal(press("]", { altKey: true }), "]");
  assert.equal(press("+"), "+");
});

test("the desktop connection shortcut keeps Shift on the comma key", () => {
  const chord = { shiftKey: true, metaKey: true, code: "Comma" };
  assert.equal(press("<", chord), "mod+shift+,");
  assert.equal(press(",", chord), "mod+shift+,");
  assert.equal(press(",", { code: "Comma", metaKey: true }), "mod+,");
  assert.equal(press("<", { code: "Comma", shiftKey: true }), "<");
});

test("alt with arrows and letters is kept", () => {
  assert.equal(press("ArrowLeft", { altKey: true }), "alt+ArrowLeft");
  assert.equal(press("¬", { altKey: true, code: "KeyL" }), "alt+l");
  assert.equal(press("F6", { shiftKey: true }), "shift+F6");
});

test("character shortcuts are the ones voice input can trigger", () => {
  assert.equal(isCharacterShortcut("j"), true);
  assert.equal(isCharacterShortcut("g o"), true);
  assert.equal(isCharacterShortcut("shift+n"), true);
  assert.equal(isCharacterShortcut("mod+k"), false);
  assert.equal(isCharacterShortcut("ArrowDown"), false);
  assert.equal(isCharacterShortcut("Escape"), false);
});
