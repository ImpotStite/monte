import test from "node:test";
import assert from "node:assert/strict";
import * as m from "../src/lib/drawerMotion.ts";

const screen: m.Rect = { x: 0, y: 25, w: 1440, h: 850 };
const size = m.tabSize("right");

function drag(from: m.Rect, edge: m.Edge, path: m.Point[]) {
  let state = m.startDrag(from, path[0], edge, 0);
  let out = { drag: state, rect: from, edge: edge as m.Edge | null };
  path.forEach((p, i) => {
    out = m.dragTo(state, p, screen, out.edge ? m.tabSize(out.edge) : size, (i + 1) * 16);
    state = out.drag;
  });
  return out;
}

test("the tab sits flush on its edge and inside the usable screen", () => {
  const right = m.tabRect(screen, "right", 400);
  assert.equal(right.x + right.w, screen.x + screen.w);
  assert.equal(right.y + right.h / 2, 400);
  const top = m.tabRect(screen, "top", 5);
  assert.equal(top.y, screen.y);
  assert.equal(top.x, screen.x + m.MARGIN, "pushed in from the corner");
  const panel = m.panelRect(screen, "bottom", 1400);
  assert.equal(panel.y + panel.h, screen.y + screen.h);
  assert.ok(panel.x + panel.w <= screen.x + screen.w - m.MARGIN);
});

test("a stuck tab slides along its edge and only gives a little when pulled", () => {
  const start = m.tabRect(screen, "right", 400);
  const centre = { x: start.x + start.w / 2, y: 400 };
  // Pull 60 points away from the edge and 100 down.
  const out = drag(start, "right", [centre, { x: centre.x - 30, y: 450 }, { x: centre.x - 60, y: 500 }]);
  assert.equal(out.edge, "right");
  assert.equal(m.alongOf(out.rect, "right"), 500, "follows the pointer along the edge");
  const gap = m.edgeGaps(out.rect, screen).right;
  assert.ok(gap > 0 && gap < 12, `shows only part of the pull (${gap})`);
});

test("pulled past the break distance it comes free, and an edge catches it again", () => {
  const start = m.tabRect(screen, "right", 400);
  const centre = { x: start.x + start.w / 2, y: 400 };
  const free = drag(start, "right", [centre, { x: centre.x - 200, y: 400 }]);
  assert.equal(free.edge, null);
  assert.equal(free.rect.x + free.rect.w / 2, centre.x - 200);
  // Near the left edge: caught, flush, and turned to stand on that edge.
  const caught = drag(start, "right", [centre, { x: centre.x - 200, y: 400 }, { x: 30, y: 400 }]);
  assert.equal(caught.edge, "left");
  assert.equal(caught.rect.w, m.TAB.short);
});

test("slid into a corner it moves round onto the next edge", () => {
  const start = m.tabRect(screen, "right", 400);
  const centre = { x: start.x + start.w / 2, y: 400 };
  const out = drag(start, "right", [centre, { x: centre.x, y: 700 }, { x: centre.x - 10, y: screen.y + screen.h - 4 }]);
  assert.equal(out.edge, "bottom");
  assert.equal(out.rect.y + out.rect.h, screen.y + screen.h);
});

test("in a corner it turns once and does not flick back", () => {
  const start = m.tabRect(screen, "left", 500);
  const centre = { x: start.x + start.w / 2, y: 500 };
  const edges: (m.Edge | null)[] = [];
  let state = m.startDrag(start, centre, "left", 0);
  let size = m.tabSize("left");
  for (let i = 1; i <= 12; i++) {
    const out = m.dragTo(state, { x: centre.x + 2, y: Math.min(500 + i * 40, screen.y + screen.h - 2) }, screen, size, i * 16);
    state = out.drag;
    size = { w: out.rect.w, h: out.rect.h };
    edges.push(out.edge);
  }
  const turns = edges.filter((edge, i) => i > 0 && edge !== edges[i - 1]).length;
  assert.equal(edges.at(-1), "bottom");
  assert.equal(turns, 1, edges.join(","));
});

test("a throw lands on the edge it was heading for", () => {
  const rect = { x: 600, y: 400, w: m.TAB.short, h: m.TAB.long };
  let state = m.startDrag(rect, { x: 615, y: 466 }, "right", 0);
  state = { ...state, stuck: null, trail: [{ t: 0, p: { x: 615, y: 466 } }, { t: 50, p: { x: 515, y: 466 } }] };
  // Moving left fast: lands on the left edge even though it is mid-screen.
  assert.equal(m.landing(state, { ...rect, x: 500 }, screen).edge, "left");
  const still = { ...state, trail: [{ t: 0, p: { x: 1300, y: 466 } }, { t: 50, p: { x: 1300, y: 466 } }] };
  assert.equal(m.landing(still, { ...rect, x: 1300 }, screen).edge, "right");
});

test("the spring settles on its target and never passes the edge", () => {
  const target = m.tabRect(screen, "right", 400);
  let state: m.Spring = { value: { ...target, x: target.x - 120 }, speed: { x: 4000, y: 0, w: 0, h: 0 } };
  let done = false;
  let steps = 0;
  let furthest = -Infinity;
  while (!done && steps < 200) {
    ({ state, done } = m.springStep(state, target, screen, "right", 16));
    furthest = Math.max(furthest, state.value.x + state.value.w);
    steps++;
  }
  assert.ok(done, "settles");
  assert.ok(steps < 60, `within a second (${steps} frames)`);
  assert.deepEqual(state.value, target);
  assert.ok(furthest <= screen.x + screen.w + 1e-9, "stops against the edge instead of passing it");
});

test("the screen under the pointer is the one used", () => {
  const second: m.Rect = { x: 1440, y: 0, w: 1920, h: 1080 };
  assert.equal(m.screenAt([screen, second], { x: 2000, y: 500 }), second);
  assert.equal(m.screenAt([screen, second], { x: -50, y: 300 }), screen);
});

test("turning a corner the tab morphs a little each frame, never jumps", () => {
  const start = m.tabRect(screen, "left", 600);
  const centre = { x: start.x + start.w / 2, y: 600 };
  let drag = m.startDrag(start, centre, "left", 0);
  let edge: m.Edge = "left";
  let morph: m.Morph = { t: m.shapeOf(edge), v: 0 };
  let previous: m.Rect | null = null;
  let worst = 0;
  // 60 frames a second, the pointer sliding down into the bottom-left corner and along the bottom.
  for (let frame = 1; frame <= 60; frame++) {
    const at = frame <= 20
      ? { x: centre.x, y: Math.min(600 + frame * 14, screen.y + screen.h - 2) }
      : { x: centre.x + (frame - 20) * 10, y: screen.y + screen.h - 2 };
    const out = m.dragTo(drag, at, screen, m.sizeAt(morph.t), frame * 16);
    drag = out.drag;
    if (out.edge) edge = out.edge;
    morph = m.morphStep(morph, m.shapeOf(edge), 16).morph;
    const rect = m.dragTo(drag, at, screen, m.sizeAt(morph.t), frame * 16).rect;
    if (previous) worst = Math.max(worst, Math.abs(rect.w - previous.w), Math.abs(rect.h - previous.h));
    previous = rect;
  }
  assert.equal(edge, "bottom");
  assert.ok(morph.t > 0.99, `shape ${morph.t}`);
  assert.ok(worst < 20, `the size jumped ${worst.toFixed(1)} points in one frame`);
});

test("the shape read back from a size is the shape it was drawn at", () => {
  for (const t of [0, 0.25, 0.5, 0.8, 1]) {
    const size = m.sizeAt(t);
    assert.ok(Math.abs(m.shapeFromSize(size.w, size.h) - t) < 1e-9);
  }
});

test("the open panel is as tall as its content, within the screen", () => {
  assert.equal(m.panelSize(screen, 300).h, 300);
  assert.equal(m.panelSize(screen, 20).h, m.PANEL_MIN_H);
  assert.equal(m.panelSize(screen, 5000).h, m.PANEL.h);
  assert.equal(m.panelSize({ ...screen, h: 400 }, 5000).h, 400 - 2 * m.MARGIN);
});

test("refitting an open panel on a side keeps its top, and stays on the screen", () => {
  const open = m.panelRect(screen, "right", 400, 300);
  const grown = m.refit(screen, "right", open, 500);
  assert.equal(grown.y, open.y);
  assert.equal(grown.h, 500);
  assert.equal(grown.x + grown.w, screen.x + screen.w);
  const low = m.refit(screen, "left", { ...open, y: 700 }, 500);
  assert.ok(low.y + low.h <= screen.y + screen.h - m.MARGIN);
});

test("the island wraps the notch, flush with the top of the screen", () => {
  const notch = { x: 662, y: 0, w: 188, h: 37 };
  const island = m.islandRect(notch);
  assert.equal(island.y, 0);
  assert.equal(island.h, notch.h);
  assert.equal(island.x + island.w / 2, m.notchCentre(notch));
  assert.equal(island.w, notch.w + 2 * (m.EAR + m.FILLET));
});

test("the notch catches a tab near it and lets go only further out", () => {
  const notch = { x: 662, y: 0, w: 188, h: 37 };
  const at = (dx: number) => ({ x: m.notchCentre(notch) + notch.w / 2 + dx, y: 40 });
  assert.equal(m.inNotchPull(notch, at(m.NOTCH_CATCH - 1), false), true);
  assert.equal(m.inNotchPull(notch, at(m.NOTCH_CATCH + 20), false), false);
  // Between catch and release: in, it stays in; out, it stays out.
  assert.equal(m.inNotchPull(notch, at(m.NOTCH_CATCH + 20), true), true);
  assert.equal(m.inNotchPull(notch, at(m.NOTCH_RELEASE + 1), true), false);
});

test("opened from the notch the panel hangs from the top, centred on it", () => {
  const notch = { x: 662, y: 0, w: 188, h: 37 };
  const usable = { x: 0, y: 37, w: 1512, h: 945 };
  const panel = m.notchPanelRect(notch, usable, 400);
  assert.equal(panel.y, 0);
  assert.equal(panel.h, 400);
  assert.ok(Math.abs(panel.x + panel.w / 2 - m.notchCentre(notch)) <= 1);
  assert.equal(m.islandShare(m.islandRect(notch).w, m.islandRect(notch)), 1);
  assert.equal(m.islandShare(m.TAB.long, m.islandRect(notch)), 0);
});
