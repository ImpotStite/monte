import { test } from "node:test";
import assert from "node:assert/strict";
import {
  activePanels, deleteView, editPanels, nameError, nameView, openLinkedView, readViews, selectView, showViewTip,
} from "../src/lib/instrumentViews.ts";
import { loadPrefs, validPrefs } from "../src/lib/prefs.ts";

const panels = (...names: string[]) => names.map(instrument => ({ instrument }));
const main = readViews(null, panels("B", "A"));

test("the first visit teaches views only in the main window with no custom views", () => {
  assert.equal(showViewTip(readViews(null), false, false), true);
  assert.equal(showViewTip(main, false, false), true);
  assert.equal(showViewTip(main, false, true), false);
  assert.equal(showViewTip(main, true, false), false);
  assert.equal(showViewTip(nameView(main, "rename", "Desk"), false, false), false);
  const two = nameView(main, "new", "Second");
  assert.equal(showViewTip(selectView(two, "Main"), false, false), false);
  assert.equal(showViewTip(deleteView(two), true, false), false);
});

test("the old ordered workspace becomes Main and the last active view survives a restart", t => {
  const storage = Object.getOwnPropertyDescriptor(globalThis, "localStorage");
  let saved = JSON.stringify({ workspace: panels("B", "A"), levels: 17 });
  Object.defineProperty(globalThis, "localStorage", { configurable: true, value: { getItem: () => saved } });
  t.after(() => {
    if (storage) Object.defineProperty(globalThis, "localStorage", storage);
    else Reflect.deleteProperty(globalThis, "localStorage");
  });
  const first = validPrefs(loadPrefs());
  assert.deepEqual(first.instrumentViews, main);
  assert.equal(first.instrumentViewTipSeen, false);
  const next = editPanels(nameView(first.instrumentViews, "new", "Second"), panels("C", "A"));
  saved = JSON.stringify({ ...first, instrumentViews: next, instrumentViewTipSeen: true });
  const reopened = validPrefs(loadPrefs());
  assert.deepEqual(reopened.instrumentViews, next);
  assert.equal(reopened.instrumentViewTipSeen, true);
  assert.equal(reopened.levels, 17);
  assert.equal("workspace" in reopened, false);
});

test("duplicating, reordering and clearing affect only the selected view", () => {
  const copy = nameView(main, "duplicate", " Copy ");
  assert.equal(copy.active, "Copy");
  assert.deepEqual(activePanels(copy), panels("B", "A"));
  assert.equal(openLinkedView(copy, ["B", "A"]), copy);
  const reordered = editPanels(copy, panels("A", "B"));
  assert.deepEqual(activePanels(selectView(reordered, "Main")), panels("B", "A"));
  const cleared = editPanels(reordered, []);
  assert.deepEqual(activePanels(cleared), []);
  assert.deepEqual(activePanels(selectView(cleared, "Main")), panels("B", "A"));
  assert.deepEqual(activePanels(nameView(main, "new", "Blank")), []);
});

test("names are unique ignoring case and deletion always leaves a selectable view", () => {
  const two = nameView(main, "new", "Other");
  for (const bad of ["  ", " mAin ", "a".repeat(41)]) {
    assert.ok(nameError(two, "rename", bad));
    assert.equal(nameView(two, "new", bad), two);
  }
  assert.equal(selectView(two, "Unknown"), two);
  const renamed = nameView(two, "rename", "OTHER");
  assert.equal(renamed.active, "OTHER");
  assert.deepEqual(deleteView(renamed), main);
  assert.equal(deleteView(main), main);
});

test("shared lists select the matching order or open a separate view without overwriting local work", () => {
  const next = openLinkedView(main, ["A", "B"]);
  assert.equal(next.active, "Shared");
  assert.deepEqual(activePanels(next), panels("A", "B"));
  const more = openLinkedView(next, ["C"]);
  assert.equal(more.active, "Shared 2");
  const back = openLinkedView(more, ["B", "A"]);
  assert.equal(back.active, "Main");
  assert.equal(back.items.length, 3);
  assert.deepEqual(activePanels(back), panels("B", "A"));
});

test("damaged preferences drop invalid or duplicate entries and recover a valid selection", () => {
  assert.deepEqual(readViews({ active: "missing", items: [
    null, {}, { name: " " }, { name: "Main", panels: [...panels("B", "B", "A"), null, {}] },
    { name: "MAIN", panels: [] },
  ] }), main);
  assert.deepEqual(readViews({ items: [] }, panels("B", "A")), main);
});
