// The drawer's window, driven from its page: it is put back where it was
// left, follows the pointer while its tab is dragged, sticks to screen edges,
// lands with a spring, and opens into a panel and folds back. The geometry
// is in `lib/drawerMotion.ts`; this moves the window one frame at a time.

import { prefersReducedMotion } from "../../ds/index.ts";
import { useCallback, useEffect, useRef, useState, type PointerEvent as ReactPointerEvent } from "react";
import { drawerGeometry, placeDrawer, type Box } from "../../lib/desktop.ts";
import {
  MAX_THROW_SPEED, PANEL, alongOf, panelSize, refit, dragTo, landing, morphStep, shapeOf, sizeAt, panelRect, screenAt, springStep, startDrag, tabRect, velocity, whole,
  inNotchPull, islandRect, mixRect, notchCentre, notchPanelRect,
  type Drag, type Edge, type Morph, type Point, type Rect, type Spring,
} from "../../lib/drawerMotion.ts";

/** The window is moved by the app, not animated in the page: only the person's setting counts. */
const reducedMotion = prefersReducedMotion;

const STORE_KEY = "monte.drawer.v1";
/** A press that moves less than this is a click: it opens or folds the drawer. */
const CLICK_SLOP = 4;

/** Where the folded drawer docks: on an edge, or in the camera notch. */
export type Dock = "edge" | "notch";

interface Saved { edge: Edge; along: number; screen: number; pinned: boolean; dock: Dock }

function loadSaved(): Partial<Saved> {
  try {
    return JSON.parse(localStorage.getItem(STORE_KEY) || "{}") ?? {};
  } catch {
    return {};
  }
}

function save(next: Saved) {
  try {
    localStorage.setItem(STORE_KEY, JSON.stringify(next));
  } catch {
    // Without storage the drawer starts on the right edge next time.
  }
}

const EDGES: Edge[] = ["left", "right", "top", "bottom"];

/**
 * Sends one frame at a time: while a move is on its way, only the newest
 * frame waits behind it. The window never lags behind a queue of old ones.
 */
function createPlacer() {
  let busy = false;
  let waiting: { frame: Box; animate: boolean; show: boolean; shadow?: boolean } | null = null;
  let last = "";
  let shadow: boolean | undefined;
  async function pump() {
    while (waiting) {
      const next = waiting;
      waiting = null;
      busy = true;
      await placeDrawer(next.frame, { animate: next.animate, show: next.show, shadow: next.shadow });
      busy = false;
    }
  }
  return (frame: Box, options: { animate?: boolean; show?: boolean; shadow?: boolean } = {}) => {
    // The shadow is sent only when it changes: it is a property of the window, not of the frame.
    const shadowChanged = options.shadow != null && options.shadow !== shadow;
    if (shadowChanged) shadow = options.shadow;
    const key = JSON.stringify(frame);
    if (key === last && !options.animate && !options.show && !shadowChanged) return;
    last = key;
    waiting = { frame, animate: !!options.animate, show: !!options.show, shadow: shadowChanged ? shadow : waiting?.shadow };
    if (!busy) void pump();
  };
}

export interface DrawerControls {
  ready: boolean;
  edge: Edge;
  expanded: boolean;
  /** Folding: the window is closing over the panel, which is still shown. */
  folding: boolean;
  pinned: boolean;
  dragging: boolean;
  /** The open panel's width and tallest height: its content is laid out within it while the window grows to it. */
  panel: { w: number; h: number };
  /** Open and settled: the panel hangs from the window's top instead of its middle. */
  anchored: boolean;
  /** Docked on an edge or in the notch. */
  dock: Dock;
  /** The island around the notch of the drawer's screen, if it has one: the tab grows into it. */
  island: Rect | null;
  /** That notch's height: what the island and a panel hanging from it keep clear. */
  notchHeight: number;
  /** The panel's content height, measured: the window follows it. */
  fit: (height: number) => void;
  /** Pointer handlers for the folded tab: drag to move, click to open. */
  tab: {
    onPointerDown: (event: ReactPointerEvent<HTMLElement>) => void;
    onPointerMove: (event: ReactPointerEvent<HTMLElement>) => void;
    onPointerUp: (event: ReactPointerEvent<HTMLElement>) => void;
    onPointerCancel: (event: ReactPointerEvent<HTMLElement>) => void;
  };
  open: () => void;
  fold: () => void;
  setPinned: (pinned: boolean) => void;
}

export function useDrawer(): DrawerControls {
  const saved = useRef(loadSaved());
  const [ready, setReady] = useState(false);
  const [edge, setEdge] = useState<Edge>(EDGES.includes(saved.current.edge as Edge) ? saved.current.edge as Edge : "right");
  const [expanded, setExpanded] = useState(false);
  const [pinned, setPinnedState] = useState(saved.current.pinned === true);
  const [dragging, setDragging] = useState(false);
  const [folding, setFolding] = useState(false);
  const [panel, setPanel] = useState<{ w: number; h: number }>({ w: PANEL.w, h: PANEL.h });
  // Open and settled: the panel hangs from the window's top, so growing keeps what is read in place.
  const [anchored, setAnchored] = useState(false);
  const [dock, setDock] = useState<Dock>(saved.current.dock === "notch" ? "notch" : "edge");
  const [notch, setNotch] = useState<Rect | null>(null);

  // What moves the window is kept out of React: it changes every frame.
  const live = useRef({
    screens: [] as Rect[],
    /** The camera notch of each screen, null where there is none. */
    notches: [] as (Rect | null)[],
    screen: null as Rect | null,
    dock: (saved.current.dock === "notch" ? "notch" : "edge") as Dock,
    /** How far into the notch's island the tab is while dragged: 0 a tab, 1 the island, sprung between. */
    island: { t: 0, v: 0 } as Morph,
    edge: edge as Edge,
    along: 0,
    rect: null as Rect | null,
    expanded: false,
    pinned,
    press: null as { pointer: Point; drag: Drag; moved: boolean; id: number; last: { at: Point; time: number } } | null,
    spring: 0,
    /** The tab's shape while dragged: 0 standing, 1 lying, sprung between them. */
    morph: { t: 0, v: 0 } as Morph,
    /** The frame loop that draws the tab while it is dragged. */
    follow: 0,
    /** Where the running spring is headed, and what to do on arrival: either can change on the way. */
    target: null as Rect | null,
    arrive: undefined as (() => void) | undefined,
    /** The open panel's content height, last measured. */
    fit: PANEL.h as number,
    /** The window has finished opening. */
    settled: false,
  });
  const place = useRef(createPlacer()).current;

  const remember = useCallback(() => {
    const state = live.current;
    const screen = Math.max(0, state.screens.indexOf(state.screen as Rect));
    save({ edge: state.edge, along: state.along, screen, pinned: state.pinned, dock: state.dock });
  }, []);

  /** The notch of a screen, if it has one. */
  const notchOf = (screen: Rect | null): Rect | null => {
    const state = live.current;
    return screen ? state.notches[state.screens.indexOf(screen)] ?? null : null;
  };

  /** Where the folded drawer rests: its island in the notch, or its tab on an edge. */
  const restRect = (): Rect => {
    const state = live.current;
    const notch = notchOf(state.screen);
    return state.dock === "notch" && notch ? islandRect(notch) : tabRect(state.screen as Rect, state.edge, state.along);
  };

  const setDocked = (next: Dock) => {
    live.current.dock = next;
    setDock(next);
  };

  const refresh = useCallback(async () => {
    const geometry = await drawerGeometry();
    if (!geometry) return false;
    const state = live.current;
    state.screens = geometry.screens;
    state.notches = geometry.screens.map((_, i) => geometry.notches?.[i] ?? null);
    const centre = state.rect ? { x: state.rect.x + state.rect.w / 2, y: state.rect.y + state.rect.h / 2 } : null;
    state.screen = centre ? screenAt(state.screens, centre) : state.screens[saved.current.screen ?? 0] ?? state.screens[0];
    setNotch(notchOf(state.screen));
    return true;
  }, []);

  // First placement: where it was left, folded, then shown.
  useEffect(() => {
    let cancelled = false;
    void (async () => {
      if (!(await refresh()) || cancelled) return;
      const state = live.current;
      const screen = state.screen as Rect;
      const fallback = edge === "left" || edge === "right" ? screen.y + screen.h / 2 : screen.x + screen.w / 2;
      state.along = Number.isFinite(saved.current.along) ? Number(saved.current.along) : fallback;
      // The first time, it starts in the notch if the screen has one; after that, where it was left.
      const notch = notchOf(screen);
      if (!saved.current.dock && notch) {
        state.edge = "top";
        setEdge("top");
        setDocked("notch");
      }
      if (state.dock === "notch" && !notch) setDocked("edge");
      if (state.dock === "notch" && notch) {
        state.edge = "top";
        setEdge("top");
        state.along = notchCentre(notch);
        state.island = { t: 1, v: 0 };
      }
      state.rect = restRect();
      state.along = alongOf(state.rect, state.edge);
      place(whole(state.rect), { show: true, shadow: state.dock !== "notch" });
      setReady(true);
    })();
    return () => { cancelled = true; };
  }, []);

  const stopFollow = () => {
    if (live.current.follow) cancelAnimationFrame(live.current.follow);
    live.current.follow = 0;
  };

  /**
   * While dragged, the tab is drawn once per frame, not once per pointer
   * event: the pointer only says where it is, and each frame moves the shape
   * a step towards the edge it is on and puts the window there. A corner is
   * turned as one continuous morph, at the screen's own pace.
   */
  const startFollow = () => {
    const state = live.current;
    if (state.follow) return;
    let last = performance.now();
    const frame = (now: number) => {
      const press = state.press;
      if (!press || !press.moved || !state.screen) {
        state.follow = 0;
        return;
      }
      const dt = now - last;
      last = now;
      state.morph = reducedMotion()
        ? { t: shapeOf(state.edge), v: 0 }
        : morphStep(state.morph, shapeOf(state.edge), dt).morph;
      const out = dragTo(press.drag, press.last.at, state.screen, sizeAt(state.morph.t), press.last.time);
      // Slid along the top edge near the notch, it is drawn in and grows
      // into the island; slid away, it lets go and is a tab again.
      const notch = notchOf(state.screen);
      const pulled = !!notch && press.drag.stuck === "top" && inNotchPull(notch, press.last.at, state.island.t > 0.5);
      state.island = reducedMotion()
        ? { t: pulled ? 1 : 0, v: 0 }
        : morphStep(state.island, pulled ? 1 : 0, dt).morph;
      state.rect = notch && state.island.t > 0.001 ? mixRect(out.rect, islandRect(notch), state.island.t) : out.rect;
      place(whole(state.rect), { shadow: state.island.t < 0.5 });
      state.follow = requestAnimationFrame(frame);
    };
    state.follow = requestAnimationFrame(frame);
  };

  const stopSpring = () => {
    if (live.current.spring) cancelAnimationFrame(live.current.spring);
    live.current.spring = 0;
  };

  /**
   * Lets the window settle on `target` with a spring, starting at `speed`
   * (points per second): the tab landing after a drag, and the drawer
   * opening and folding, all on one curve.
   */
  const settle = useCallback((target: Rect, speed: Point, done?: () => void) => {
    const state = live.current;
    const usable = state.screen as Rect;
    // In the notch the top of the screen is the wall, not the menu bar's foot.
    const notch = notchOf(usable);
    const screen = notch && target.y < usable.y ? { ...usable, y: notch.y, h: usable.h + usable.y - notch.y } : usable;
    stopSpring();
    state.target = target;
    state.arrive = done;
    // The island casts no shadow: it is part of the screen's black, like the notch.
    const shadow = () => live.current.expanded || live.current.dock !== "notch";
    if (reducedMotion() || !state.rect) {
      state.rect = target;
      place(whole(target), { shadow: shadow() });
      remember();
      done?.();
      return;
    }
    let spring: Spring = { value: { ...state.rect }, speed: { x: speed.x, y: speed.y, w: 0, h: 0 } };
    let last = performance.now();
    const frame = (now: number) => {
      const step = springStep(spring, state.target as Rect, screen, state.edge, now - last);
      last = now;
      spring = step.state;
      state.rect = spring.value;
      place(whole(spring.value), { shadow: shadow() });
      if (step.done) {
        state.spring = 0;
        remember();
        const arrive = state.arrive;
        state.arrive = undefined;
        arrive?.();
      } else {
        state.spring = requestAnimationFrame(frame);
      }
    };
    state.spring = requestAnimationFrame(frame);
  }, [remember]);

  const open = useCallback(() => {
    const state = live.current;
    if (state.expanded || !state.screen || !state.rect) return;
    void refresh().then(() => {
      const screen = state.screen as Rect;
      state.expanded = true;
      setFolding(false);
      setExpanded(true);
      state.settled = false;
      setAnchored(false);
      const notch = state.dock === "notch" ? notchOf(screen) : null;
      setPanel(notch ? (({ w, h }) => ({ w, h }))(notchPanelRect(notch, screen)) : panelSize(screen));
      // The window grows out of the tab on the same spring the tab lands
      // with, to the content's last measured height; the panel inside is
      // already laid out, held to the screen edge, so it is uncovered
      // rather than stretched.
      // From the notch, it hangs from the top of the screen, as wide as the island at least.
      const target = notch ? notchPanelRect(notch, screen, state.fit) : panelRect(screen, state.edge, state.along, state.fit);
      settle(target, { x: 0, y: 0 }, () => {
        if (!live.current.expanded) return;
        live.current.settled = true;
        setAnchored(true);
      });
    });
  }, [refresh, settle]);

  const fold = useCallback(() => {
    const state = live.current;
    if (!state.expanded || !state.screen) return;
    state.expanded = false;
    // The panel stays, fading, while the window closes over it; the tab
    // takes its place once the window is a tab again.
    setFolding(true);
    state.settled = false;
    settle(restRect(), { x: 0, y: 0 }, () => {
      if (live.current.expanded) return;
      setExpanded(false);
      setFolding(false);
      setAnchored(false);
    });
  }, [settle]);

  /**
   * The panel's content changed height (a strategy opened or closed its
   * details, one appeared): the window follows it on the same spring,
   * retargeted on the way if it is already moving.
   */
  const fit = useCallback((height: number) => {
    const state = live.current;
    state.fit = height;
    if (!state.expanded || !state.screen || !state.target) return;
    const notch = state.dock === "notch" ? notchOf(state.screen) : null;
    const target = notch
      ? notchPanelRect(notch, state.screen, height)
      : state.settled
        ? refit(state.screen, state.edge, state.target, height)
        : panelRect(state.screen, state.edge, state.along, height);
    if (Math.abs(target.h - state.target.h) < 1 && Math.abs(target.y - state.target.y) < 1) return;
    if (state.spring) state.target = target;
    else settle(target, { x: 0, y: 0 });
  }, [settle]);

  const setPinned = useCallback((next: boolean) => {
    live.current.pinned = next;
    setPinnedState(next);
    remember();
  }, [remember]);

  // Open and not pinned, it folds when another app or window takes the focus.
  useEffect(() => {
    const onBlur = () => { if (live.current.expanded && !live.current.pinned) fold(); };
    window.addEventListener("blur", onBlur);
    return () => window.removeEventListener("blur", onBlur);
  }, [fold]);

  const pointer = (event: { screenX: number; screenY: number }): Point => ({ x: event.screenX, y: event.screenY });

  const tab: DrawerControls["tab"] = {
    onPointerDown: event => {
      const state = live.current;
      if (event.button !== 0 || state.expanded || !state.rect) return;
      event.currentTarget.setPointerCapture(event.pointerId);
      stopSpring();
      const at = pointer(event);
      state.morph = { t: shapeOf(state.edge), v: 0 };
      state.island = { t: state.dock === "notch" ? 1 : 0, v: 0 };
      // From the notch, the tab it becomes is held by its middle, under the pointer.
      const from = state.dock === "notch" && state.screen ? tabRect(state.screen, "top", at.x) : state.rect;
      state.press = { pointer: at, drag: startDrag(from, at, state.edge, event.timeStamp), moved: false, id: event.pointerId, last: { at, time: event.timeStamp } };
      // The screens may have changed since (a display plugged in or moved).
      void refresh();
    },
    onPointerMove: event => {
      const state = live.current;
      const press = state.press;
      if (!press || press.id !== event.pointerId || !state.screen) return;
      const at = pointer(event);
      if (!press.moved) {
        if (Math.hypot(at.x - press.pointer.x, at.y - press.pointer.y) < CLICK_SLOP) return;
        press.moved = true;
        setDragging(true);
      }
      state.screen = screenAt(state.screens, at);
      press.last = { at, time: event.timeStamp };
      // Which edge it is on, and the speed for a throw; the frame loop draws it.
      const out = dragTo(press.drag, at, state.screen, sizeAt(state.morph.t), event.timeStamp);
      press.drag = out.drag;
      if (out.edge && out.edge !== state.edge) {
        state.edge = out.edge;
        setEdge(out.edge);
      }
      startFollow();
    },
    onPointerUp: event => {
      const state = live.current;
      const press = state.press;
      if (!press || press.id !== event.pointerId) return;
      state.press = null;
      if (!press.moved) {
        open();
        return;
      }
      setDragging(false);
      stopFollow();
      const screen = state.screen as Rect;
      const notch = notchOf(screen);
      // Let go while drawn into the notch, it settles there as the island.
      if (notch && state.island.t > 0.5) {
        state.edge = "top";
        setEdge("top");
        state.along = notchCentre(notch);
        setDocked("notch");
        setNotch(notch);
        settle(islandRect(notch), { x: 0, y: 0 });
        return;
      }
      setDocked("edge");
      setNotch(notch);
      const land = landing(press.drag, state.rect as Rect, screen);
      state.edge = land.edge;
      setEdge(land.edge);
      const target = tabRect(screen, land.edge, land.along);
      state.along = alongOf(target, land.edge);
      const speed = velocity(press.drag);
      const cap = (v: number) => Math.max(-MAX_THROW_SPEED, Math.min(MAX_THROW_SPEED, v * 1000));
      settle(target, { x: cap(speed.x), y: cap(speed.y) });
    },
    onPointerCancel: () => {
      const state = live.current;
      if (!state.press) return;
      state.press = null;
      setDragging(false);
      stopFollow();
      if (state.screen && state.rect) {
        if (state.dock !== "notch") state.along = alongOf(tabRect(state.screen, state.edge, alongOf(state.rect, state.edge)), state.edge);
        settle(restRect(), { x: 0, y: 0 });
      }
    },
  };

  useEffect(() => () => { stopSpring(); stopFollow(); }, []);

  const island = notch ? islandRect(notch) : null;
  return { ready, edge, expanded, folding, pinned, dragging, panel, anchored, dock, island, notchHeight: notch?.h ?? 0, fit, tab, open, fold, setPinned };
}
