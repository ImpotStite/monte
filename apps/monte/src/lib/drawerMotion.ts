// How the drawer moves: where it sits on a screen edge, how it sticks to an
// edge while dragged, and the spring that settles it when let go. Pure
// geometry, in screen points with the origin at the top left of the main
// screen (the same space as a pointer's screenX and screenY), so it can be
// tested without a window.

export type Edge = "left" | "right" | "top" | "bottom";
export interface Rect { x: number; y: number; w: number; h: number }
export interface Point { x: number; y: number }

/** The folded tab: long along its edge, thin across it. */
export const TAB = { long: 132, short: 30 } as const;
export const PANEL = { w: 420, h: 680 } as const;
/** Kept between the drawer and the corners of the usable screen. */
export const MARGIN = 8;

/** Within this distance of an edge, a free tab is caught by it. */
export const CATCH = 28;
/** Pulled this far off its edge, a stuck tab comes free. */
export const BREAK = 84;
/** While stuck, how much of the pull away from the edge shows. */
export const RESIST = 0.16;
/** How far ahead a throw is projected when choosing where it lands, in ms. */
export const THROW_MS = 140;
/** Turning a corner, the new edge must be this much nearer the pointer than the old one, so it does not flick back. */
export const CORNER_HYSTERESIS = 8;
/** A throw hands the spring at most this speed (points per second): fast enough to feel thrown, slow enough to be seen landing. */
export const MAX_THROW_SPEED = 2400;

export const vertical = (edge: Edge) => edge === "left" || edge === "right";

function clamp(value: number, min: number, max: number): number {
  return max < min ? (min + max) / 2 : Math.min(max, Math.max(min, value));
}

/** The tab's size on an edge. */
export function tabSize(edge: Edge): { w: number; h: number } {
  return vertical(edge) ? { w: TAB.short, h: TAB.long } : { w: TAB.long, h: TAB.short };
}

/** The shortest the open panel gets: a header and a row or two. */
export const PANEL_MIN_H = 180;

/** The open panel's size: as tall as its content (`fit`), within the screen and PANEL. */
export function panelSize(screen: Rect, fit: number = PANEL.h): { w: number; h: number } {
  const most = Math.min(PANEL.h, screen.h - 2 * MARGIN);
  return { w: Math.min(PANEL.w, screen.w - 2 * MARGIN), h: Math.round(Math.max(Math.min(PANEL_MIN_H, most), Math.min(most, fit))) };
}

/**
 * A box of `size` flush against `edge`, centred on `along` (a y for left and
 * right, an x for top and bottom) and kept inside the screen.
 */
export function onEdge(screen: Rect, edge: Edge, along: number, size: { w: number; h: number }): Rect {
  if (vertical(edge)) {
    const y = clamp(along - size.h / 2, screen.y + MARGIN, screen.y + screen.h - size.h - MARGIN);
    return { x: edge === "left" ? screen.x : screen.x + screen.w - size.w, y, ...size };
  }
  const x = clamp(along - size.w / 2, screen.x + MARGIN, screen.x + screen.w - size.w - MARGIN);
  return { x, y: edge === "top" ? screen.y : screen.y + screen.h - size.h, ...size };
}

export const tabRect = (screen: Rect, edge: Edge, along: number) => onEdge(screen, edge, along, tabSize(edge));
export const panelRect = (screen: Rect, edge: Edge, along: number, fit?: number) => onEdge(screen, edge, along, panelSize(screen, fit));

/**
 * The open panel resized to `fit` with its top held where it is (left and
 * right edges), so a strategy opening its details grows the drawer downward
 * instead of shifting what is being read. Top and bottom edges keep to theirs.
 */
export function refit(screen: Rect, edge: Edge, current: Rect, fit: number): Rect {
  const size = panelSize(screen, fit);
  if (!vertical(edge)) return onEdge(screen, edge, current.x + current.w / 2, size);
  const y = clamp(current.y, screen.y + MARGIN, screen.y + screen.h - size.h - MARGIN);
  return { x: edge === "left" ? screen.x : screen.x + screen.w - size.w, y, ...size };
}

/** The centre of a box, along its edge. */
export function alongOf(rect: Rect, edge: Edge): number {
  return vertical(edge) ? rect.y + rect.h / 2 : rect.x + rect.w / 2;
}

/** How far a box is from each edge of the screen (negative past it). */
export function edgeGaps(rect: Rect, screen: Rect): Record<Edge, number> {
  return {
    left: rect.x - screen.x,
    right: screen.x + screen.w - (rect.x + rect.w),
    top: rect.y - screen.y,
    bottom: screen.y + screen.h - (rect.y + rect.h),
  };
}

export function nearestEdge(rect: Rect, screen: Rect): { edge: Edge; gap: number } {
  const gaps = edgeGaps(rect, screen);
  let best: Edge = "right";
  for (const edge of ["left", "right", "top", "bottom"] as Edge[]) if (gaps[edge] < gaps[best]) best = edge;
  return { edge: best, gap: gaps[best] };
}

/** The screen a point is on, or the nearest one. */
export function screenAt(screens: Rect[], point: Point): Rect {
  let best = screens[0];
  let bestDistance = Infinity;
  for (const screen of screens) {
    const dx = Math.max(screen.x - point.x, 0, point.x - (screen.x + screen.w));
    const dy = Math.max(screen.y - point.y, 0, point.y - (screen.y + screen.h));
    const distance = Math.hypot(dx, dy);
    if (distance < bestDistance) {
      best = screen;
      bestDistance = distance;
    }
  }
  return best;
}

/** Moves a box `inward` points away from its edge, into the screen. */
function inward(rect: Rect, edge: Edge, by: number): Rect {
  switch (edge) {
    case "left": return { ...rect, x: rect.x + by };
    case "right": return { ...rect, x: rect.x - by };
    case "top": return { ...rect, y: rect.y + by };
    default: return { ...rect, y: rect.y - by };
  }
}

// ---------- dragging ----------

export interface Drag {
  /** The edge the tab is stuck to, or null while it is free. */
  stuck: Edge | null;
  /** Pointer minus the tab's centre when it was picked up. */
  grab: Point;
  /** Recent pointer positions, for the speed of a throw. */
  trail: { t: number; p: Point }[];
}

export function startDrag(rect: Rect, pointer: Point, edge: Edge, t: number): Drag {
  return { stuck: edge, grab: { x: pointer.x - (rect.x + rect.w / 2), y: pointer.y - (rect.y + rect.h / 2) }, trail: [{ t, p: pointer }] };
}

/**
 * Where the tab is while dragged. Stuck to an edge, it slides along it and
 * gives only a little when pulled away, until pulled past `BREAK`; free, it
 * follows the pointer until it comes within `CATCH` of an edge. Near a
 * corner it moves to the other edge, so it can be slid round the screen.
 */
export function dragTo(drag: Drag, pointer: Point, screen: Rect, size: { w: number; h: number }, t: number): { drag: Drag; rect: Rect; edge: Edge | null } {
  const trail = [...drag.trail.filter(sample => t - sample.t < 100), { t, p: pointer }];
  // Where the tab would be if it simply followed the pointer.
  const centre = { x: pointer.x - drag.grab.x, y: pointer.y - drag.grab.y };
  let stuck = drag.stuck;
  const freeRect = (s: { w: number; h: number }): Rect => ({ x: centre.x - s.w / 2, y: centre.y - s.h / 2, ...s });

  if (stuck) {
    const gaps = edgeGaps(freeRect(tabSize(stuck)), screen);
    if (gaps[stuck] > BREAK) {
      stuck = null;
    } else {
      // Round a corner: pushed into another edge, nearer to it than to this
      // one by a margin, the tab moves onto it. Judged by the pointer, not by
      // the tab, whose shape changes as it turns and would flick it back.
      const at = edgeGaps({ x: pointer.x, y: pointer.y, w: 0, h: 0 }, screen);
      const current = stuck;
      for (const edge of ["left", "right", "top", "bottom"] as Edge[]) {
        if (edge !== current && at[edge] < CATCH && at[edge] + CORNER_HYSTERESIS < at[current]) stuck = edge;
      }
    }
  } else {
    const near = nearestEdge(freeRect(size), screen);
    if (near.gap < CATCH) stuck = near.edge;
  }

  if (!stuck) return { drag: { ...drag, stuck, trail }, rect: freeRect(size), edge: null };
  const along = vertical(stuck) ? centre.y : centre.x;
  // Flush with the edge at the tab's current shape, which may still be
  // turning from the last edge's: the shape is the caller's, and it morphs.
  const flush = onEdge(screen, stuck, along, size);
  const pull = Math.max(0, edgeGaps(freeRect(tabSize(stuck)), screen)[stuck]);
  return { drag: { ...drag, stuck, trail }, rect: inward(flush, stuck, pull * RESIST), edge: stuck };
}

/** Pointer speed over the last few samples, in points per ms. */
export function velocity(drag: Drag): Point {
  const first = drag.trail[0];
  const last = drag.trail[drag.trail.length - 1];
  const dt = last.t - first.t;
  if (!first || dt < 8) return { x: 0, y: 0 };
  return { x: (last.p.x - first.p.x) / dt, y: (last.p.y - first.p.y) / dt };
}

/**
 * Where a let-go tab comes to rest: on the edge it is stuck to, carried
 * along by its speed; or, thrown free, on the edge nearest where the throw
 * was heading.
 */
export function landing(drag: Drag, rect: Rect, screen: Rect): { edge: Edge; along: number } {
  const speed = velocity(drag);
  const centre = { x: rect.x + rect.w / 2 + speed.x * THROW_MS, y: rect.y + rect.h / 2 + speed.y * THROW_MS };
  const edge = drag.stuck ?? nearestEdge({ x: centre.x, y: centre.y, w: 0, h: 0 }, screen).edge;
  return { edge, along: vertical(edge) ? centre.y : centre.x };
}

// ---------- shape ----------

/**
 * The tab's shape as one number: 0 standing (on a left or right edge), 1
 * lying (on the top or bottom). Everything between is a box on its way from
 * one to the other, so turning a corner is a morph, never a swap.
 */
export const shapeOf = (edge: Edge) => (vertical(edge) ? 0 : 1);

export function sizeAt(shape: number): { w: number; h: number } {
  const t = Math.min(1, Math.max(0, shape));
  return { w: TAB.short + (TAB.long - TAB.short) * t, h: TAB.long + (TAB.short - TAB.long) * t };
}

/** The shape a box of this size has, for laying out its content. */
export function shapeFromSize(w: number, h: number): number {
  const span = TAB.long - TAB.short;
  // Wider than tall is lying; the mean of both readings keeps it smooth when one is clamped.
  const t = ((w - TAB.short) / span + (TAB.long - h) / span) / 2;
  return Math.min(1, Math.max(0, t));
}

export interface Morph { t: number; v: number }
/** Critically damped: the shape turns in about a quarter of a second and never overshoots into a wrong-way box. */
export const MORPH_STIFFNESS = 520;
const MORPH_DAMPING = 2 * Math.sqrt(MORPH_STIFFNESS);

export function morphStep(morph: Morph, target: number, dtMs: number): { morph: Morph; done: boolean } {
  const dt = Math.min(dtMs, 32) / 1000;
  const v = morph.v + (MORPH_STIFFNESS * (target - morph.t) - MORPH_DAMPING * morph.v) * dt;
  const t = morph.t + v * dt;
  const done = Math.abs(target - t) < 0.002 && Math.abs(v) < 0.05;
  return done ? { morph: { t: target, v: 0 }, done } : { morph: { t, v }, done };
}

// ---------- spring ----------

export interface Spring { value: Rect; speed: Rect }
const KEYS = ["x", "y", "w", "h"] as const;
/** Quick and nearly without overshoot: it arrives, it does not wobble. */
export const STIFFNESS = 420;
export const DAMPING = 36;

/**
 * One step of a spring from `state` towards `target`. The screen edge is a
 * wall: the box never passes it, it stops against it, which is what makes
 * it land flat instead of bouncing off the side of the screen.
 */
export function springStep(state: Spring, target: Rect, screen: Rect, edge: Edge, dtMs: number): { state: Spring; done: boolean } {
  const dt = Math.min(dtMs, 32) / 1000;
  const value = { ...state.value };
  const speed = { ...state.speed };
  let done = true;
  for (const key of KEYS) {
    const force = STIFFNESS * (target[key] - value[key]) - DAMPING * speed[key];
    speed[key] += force * dt;
    value[key] += speed[key] * dt;
    if (Math.abs(target[key] - value[key]) > 0.5 || Math.abs(speed[key]) > 8) done = false;
  }
  // The wall: no further out than the edge, and no rebound from it.
  const gaps = edgeGaps(value, screen);
  if (gaps[edge] < 0) {
    if (edge === "left") { value.x = screen.x; speed.x = Math.max(0, speed.x); }
    if (edge === "right") { value.x = screen.x + screen.w - value.w; speed.x = Math.min(0, speed.x); }
    if (edge === "top") { value.y = screen.y; speed.y = Math.max(0, speed.y); }
    if (edge === "bottom") { value.y = screen.y + screen.h - value.h; speed.y = Math.min(0, speed.y); }
  }
  return done ? { state: { value: { ...target }, speed: { x: 0, y: 0, w: 0, h: 0 } }, done } : { state: { value, speed }, done };
}

/** Rounds a box to whole points, as the window takes it. */
export function whole(rect: Rect): Rect {
  return { x: Math.round(rect.x), y: Math.round(rect.y), w: Math.round(rect.w), h: Math.round(rect.h) };
}

// ---------- the notch ----------

/*
 * On a screen with a camera notch, the top edge has one more place for the
 * tab: the notch itself. Slid along the top towards it, the tab is drawn in
 * and grows into an island around the notch, black like it, flush with the
 * top of the screen; slid away, it lets go a little further out than it
 * caught, so it does not flicker at the boundary.
 */

/** Room on each side of the notch for what the island shows. */
export const EAR = 124;
/** The concave fillets where the island meets the top of the screen. */
export const FILLET = 8;
/** How near the notch (beyond its half width) a tab on the top edge is drawn in, and how far it must go to let go. */
export const NOTCH_CATCH = 110;
export const NOTCH_RELEASE = 170;

export const notchCentre = (notch: Rect) => notch.x + notch.w / 2;

/** The island: the notch with an ear on each side, and the fillets beyond them. */
export function islandRect(notch: Rect): Rect {
  return { x: notch.x - EAR - FILLET, y: notch.y, w: notch.w + 2 * (EAR + FILLET), h: notch.h };
}

/** Whether a pointer sliding along the top edge is in the notch's pull (`inside`: already in it). */
export function inNotchPull(notch: Rect, pointer: Point, inside: boolean): boolean {
  return Math.abs(pointer.x - notchCentre(notch)) < notch.w / 2 + (inside ? NOTCH_RELEASE : NOTCH_CATCH);
}

/** Between two boxes: `n` 0 is `a`, 1 is `b`. */
export function mixRect(a: Rect, b: Rect, n: number): Rect {
  const k = Math.min(1, Math.max(0, n));
  return { x: a.x + (b.x - a.x) * k, y: a.y + (b.y - a.y) * k, w: a.w + (b.w - a.w) * k, h: a.h + (b.h - a.h) * k };
}

/** The panel hanging from the notch is a little wider than on an edge: it is the notch opened. */
export const NOTCH_PANEL_W = 480;

/** The open panel hanging from the notch, as wide as the island at least, its top flush with the screen's. */
export function notchPanelRect(notch: Rect, screen: Rect, fit?: number): Rect {
  const size = panelSize({ ...screen, y: notch.y, h: screen.h + (screen.y - notch.y) }, fit);
  const w = Math.max(Math.min(NOTCH_PANEL_W, screen.w - 2 * MARGIN), islandRect(notch).w);
  return { x: Math.round(notchCentre(notch) - w / 2), y: notch.y, w, h: size.h };
}

/** How far into the island a folded window of this width is: 0 a tab, 1 the island. */
export function islandShare(width: number, island: Rect): number {
  const span = island.w - TAB.long;
  return span <= 0 ? 0 : Math.min(1, Math.max(0, (width - TAB.long) / span));
}
