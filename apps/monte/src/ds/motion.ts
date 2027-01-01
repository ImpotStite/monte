// Motion helpers shared by components: whether to animate at all, the
// sliding indicator behind tabs and segmented controls, and layout
// transitions.
//
// Layout transitions: when a change moves things on screen, they travel from
// where they were to where they are, so the eye can follow what happened.
//
// `animateLayout(container)` is called just before a change (expanding a
// card, adding, removing or moving one). It measures the container's
// children, waits for the change to be on the page, measures again and plays
// each child from its old box to its new one before anything is painted:
// moved cards slide, a card that grows or shrinks animates its size, a new
// card fades in and a removed one fades out where it was.
//
// `useAutoHeight()` is for content whose height changes on its own (a list
// that gains a row, a section that opens): the box eases to its new height
// and what sits below follows it instead of jumping.
//
// Everything runs on the Web Animations API and leaves no style behind.
// With reduced motion asked for, nothing animates.

import { useSyncExternalStore, useLayoutEffect, useRef, type RefObject } from "react";

export const EASE = "cubic-bezier(0.32, 0.72, 0, 1)";
export const MOVE_MS = 320;
const ENTER_MS = 240;
const EXIT_MS = 160;
const FLIP_ID = "layout-flip";

/** The person asked for less motion in their system settings. */
export function prefersReducedMotion(): boolean {
  return typeof matchMedia === "function" && matchMedia("(prefers-reduced-motion: reduce)").matches;
}

function subscribeMotion(change: () => void) {
  const media = matchMedia("(prefers-reduced-motion: reduce)");
  media.addEventListener("change", change);
  return () => media.removeEventListener("change", change);
}

export function useReducedMotion() {
  return useSyncExternalStore(subscribeMotion, reducedMotion, () => true);
}

/** Whether to skip an animation: less motion asked for, or nothing to animate with. */
export function reducedMotion(): boolean {
  // No document (tests) or no Web Animations: nothing to animate with.
  if (typeof document === "undefined" || typeof Element.prototype.animate !== "function") return true;
  return prefersReducedMotion();
}

/**
 * Keeps one indicator element under the selected item of a group. The
 * indicator moves with a single transform, so a change made while it is still
 * moving retargets from where it is. It appears without moving on the first
 * render and after a keyboard change, because a keyboard user is already
 * looking at the new item.
 */
export function useIndicator<T extends HTMLElement>(selector: string, key: unknown): RefObject<T | null> {
  const ref = useRef<T | null>(null);
  const keyboard = useRef(false);
  const placed = useRef(false);

  useLayoutEffect(() => {
    const root = ref.current;
    if (!root) return;
    const onKey = () => { keyboard.current = true; };
    const onPointer = () => { keyboard.current = false; };
    root.addEventListener("keydown", onKey);
    root.addEventListener("pointerdown", onPointer);
    return () => {
      root.removeEventListener("keydown", onKey);
      root.removeEventListener("pointerdown", onPointer);
    };
  }, []);

  useLayoutEffect(() => {
    const root = ref.current;
    if (!root) return;
    const place = (animate: boolean) => {
      const active = root.querySelector<HTMLElement>(selector);
      if (!active) {
        root.style.setProperty("--indicator-opacity", "0");
        return;
      }
      root.dataset.indicatorStill = animate ? "false" : "true";
      root.style.setProperty("--indicator-x", `${active.offsetLeft}px`);
      root.style.setProperty("--indicator-w", `${active.offsetWidth}px`);
      root.style.setProperty("--indicator-opacity", "1");
    };
    place(placed.current && !keyboard.current && !reducedMotion());
    placed.current = true;
    // Fonts loading or the container resizing move the items under it.
    if (typeof ResizeObserver !== "function") return;
    let first = true;
    const observer = new ResizeObserver(() => {
      // The first call only reports the size it already has.
      if (first) { first = false; return; }
      place(false);
    });
    observer.observe(root);
    // An item can grow on its own: a count that gains a digit.
    for (const item of root.children) observer.observe(item);
    return () => observer.disconnect();
  }, [selector, key]);

  return ref;
}

interface Snapshot { el: HTMLElement; rect: DOMRect; ghost: HTMLElement | null }

function children(container: Element): HTMLElement[] {
  return [...container.children].filter((el): el is HTMLElement => el instanceof HTMLElement && !el.classList.contains("sr-only") && el.offsetParent !== null);
}

/** A still copy of a card, canvases included, to fade out where it was. */
function ghostOf(el: HTMLElement): HTMLElement {
  const copy = el.cloneNode(true) as HTMLElement;
  const from = el.querySelectorAll("canvas");
  copy.querySelectorAll("canvas").forEach((canvas, i) => {
    const source = from[i];
    if (!source || !source.width || !source.height) return;
    canvas.width = source.width;
    canvas.height = source.height;
    canvas.getContext("2d")?.drawImage(source, 0, 0);
  });
  copy.removeAttribute("id");
  copy.setAttribute("aria-hidden", "true");
  copy.inert = true;
  return copy;
}

function play(container: Element, before: Snapshot[]) {
  const now = new Set(children(container));
  for (const el of now) for (const animation of el.getAnimations()) if (animation.id === FLIP_ID) animation.cancel();

  for (const { el, rect, ghost } of before) {
    if (now.has(el)) continue;
    if (!ghost) continue;
    // Gone: its copy fades out over the spot it left.
    Object.assign(ghost.style, {
      position: "fixed", left: `${rect.left}px`, top: `${rect.top}px`, width: `${rect.width}px`, height: `${rect.height}px`,
      margin: "0", pointerEvents: "none", zIndex: "1",
    });
    document.body.appendChild(ghost);
    const out = ghost.animate([{ opacity: 1, transform: "scale(1)" }, { opacity: 0, transform: "scale(0.97)" }], { duration: EXIT_MS, easing: "ease-in", fill: "forwards" });
    out.onfinish = () => ghost.remove();
    out.oncancel = () => ghost.remove();
  }

  const known = new Map(before.map(item => [item.el, item.rect]));
  for (const el of now) {
    const old = known.get(el);
    const rect = el.getBoundingClientRect();
    if (!old) {
      // New: it settles in where it now is.
      const animation = el.animate([{ opacity: 0, transform: "translateY(8px) scale(0.98)" }, { opacity: 1, transform: "none" }], { duration: ENTER_MS, easing: EASE, delay: 60, fill: "backwards" });
      animation.id = FLIP_ID;
      continue;
    }
    const dx = old.left - rect.left;
    const dy = old.top - rect.top;
    const resized = Math.abs(old.width - rect.width) > 1 || Math.abs(old.height - rect.height) > 1;
    if (Math.abs(dx) < 1 && Math.abs(dy) < 1 && !resized) continue;
    const from: Keyframe = { transform: `translate(${dx}px, ${dy}px)` };
    const to: Keyframe = { transform: "none" };
    if (resized) {
      // The size eases too, with the content clipped to the moving box.
      Object.assign(from, { width: `${old.width}px`, height: `${old.height}px`, overflow: "clip" });
      Object.assign(to, { width: `${rect.width}px`, height: `${rect.height}px`, overflow: "clip" });
    }
    const animation = el.animate([from, to], { duration: MOVE_MS, easing: EASE });
    animation.id = FLIP_ID;
  }
}

const pending = new WeakSet<Element>();

/**
 * Call right before a change that rearranges `containers`' children. The
 * change must reach the page by the next frame (state set in a handler, or
 * the store's redraw, does): the transition is set up before it is painted.
 */
export function animateLayout(containers: Iterable<Element | null | undefined>, { exits = false }: { exits?: boolean } = {}) {
  if (reducedMotion()) return;
  // Several changes in one handler share the first measurement.
  const fresh = [...containers].filter((c): c is Element => !!c && !pending.has(c));
  for (const container of fresh) pending.add(container);
  const snapshots = fresh.map(container => ({
    container,
    // A copy to fade out is only needed when cards can go away.
    before: children(container).map(el => ({ el, rect: el.getBoundingClientRect(), ghost: exits ? ghostOf(el) : null })),
  }));
  if (!snapshots.length) return;
  // The store redraws in an animation frame, so the frame that plays is asked
  // for once this task is over: it then runs after that redraw, with the new
  // layout on the page, and still before it is painted.
  // Inside that frame it waits for React's own work queued by the redraw,
  // which also runs as a microtask, before measuring.
  queueMicrotask(() => requestAnimationFrame(() => queueMicrotask(() => {
    for (const { container, before } of snapshots) {
      pending.delete(container);
      if (container.isConnected) play(container, before);
    }
  })));
}

/** Every arrangement of cards on the page: books, sections, card slots. */
const CARD_CONTAINERS = ".ladder-grid, .strategy__stack, .performance__cards, .card-slots";

/** For a change that can rearrange any cards on the page. */
export function animateCards(options?: { exits?: boolean }) {
  if (reducedMotion()) return;
  animateLayout(document.querySelectorAll(CARD_CONTAINERS), options);
}

/**
 * The box eases to its content's height whenever that changes, so what sits
 * below glides instead of jumping. Put the ref on the box; its content is its
 * only child, which may be swapped for another (a keyed tab, say).
 *
 * While `still` (someone is aiming at what sits below), what is below does not
 * move: a box that grows scrolls the page by as much, and one that shrinks
 * keeps its room until it is let go.
 */
export function useAutoHeight<T extends HTMLElement = HTMLDivElement>(still = false) {
  const ref = useRef<T>(null);
  const held = useRef(still);
  const settle = useRef<() => void>(undefined);
  useLayoutEffect(() => {
    const box = ref.current;
    if (!box || typeof ResizeObserver === "undefined") return;
    let content: Element | null = null;
    let last = box.offsetHeight;
    const fit = () => {
      const next = (content as HTMLElement | null)?.offsetHeight ?? 0;
      if (next === last) return;
      // Its room is already kept: see where `still` begins, below.
      if (held.current && next < last) return;
      const running = box.getAnimations().filter(animation => animation.id === FLIP_ID);
      // From where it is now: mid-way through an earlier change, or the old height.
      const from = running.length ? box.getBoundingClientRect().height : last;
      for (const animation of running) animation.cancel();
      last = next;
      if (held.current) {
        box.style.minHeight = `${next}px`;
        shiftPage(box, next - from);
        return;
      }
      if (reducedMotion() || Math.abs(from - next) < 1) return;
      const animation = box.animate([{ height: `${from}px`, overflow: "clip" }, { height: `${next}px`, overflow: "clip" }], { duration: MOVE_MS, easing: EASE });
      animation.id = FLIP_ID;
    };
    settle.current = fit;
    const resize = new ResizeObserver(fit);
    const attach = () => {
      const child = box.firstElementChild;
      if (child === content) return;
      if (content) resize.unobserve(content);
      content = child;
      if (child) resize.observe(child);
    };
    attach();
    const swaps = new MutationObserver(attach);
    swaps.observe(box, { childList: true });
    return () => { resize.disconnect(); swaps.disconnect(); };
  }, []);
  useLayoutEffect(() => {
    held.current = still;
    const box = ref.current;
    if (!box) return;
    if (!still) {
      box.style.minHeight = "";
      giveBackRoom(box);
      settle.current?.();
      return;
    }
    // Kept from the start: once the content has shrunk, the browser has
    // already pulled the page up to fit.
    box.style.minHeight = `${box.offsetHeight}px`;
    // The browser's own correction would come on top of this one.
    const scroller = scrollerOf(box);
    if (!scroller) return;
    scroller.style.overflowAnchor = "none";
    return () => { scroller.style.overflowAnchor = ""; };
  }, [still]);
  return ref;
}

/**
 * Scrolls by exactly `by` to cancel what a box above has just gained. A page
 * too short to scroll that far gets the room it lacks at its foot.
 */
function shiftPage(box: HTMLElement, by: number) {
  const scroller = scrollerOf(box);
  const page = box.parentElement;
  if (!scroller || !page) return;
  const target = scroller.scrollTop + by;
  scroller.scrollTop = target;
  if (scroller.scrollTop >= target - 1) return;
  // More than enough, then only what this position needs.
  const enough = scroller.clientHeight + by;
  page.style.paddingBottom = `${enough}px`;
  scroller.scrollTop = target;
  const spare = scroller.scrollHeight - scroller.clientHeight - scroller.scrollTop;
  page.style.paddingBottom = `${Math.max(0, enough - spare)}px`;
}

/** Takes that room away, the page settling as it goes. */
function giveBackRoom(box: HTMLElement | null) {
  const page = box?.parentElement;
  const room = page?.style.paddingBottom;
  if (!page || !room) return;
  page.style.paddingBottom = "";
  if (!reducedMotion()) page.animate([{ paddingBottom: room }, { paddingBottom: "0px" }], { duration: MOVE_MS, easing: EASE });
}

/** What scrolls the page an element is on. */
function scrollerOf(el: HTMLElement | null): HTMLElement | null {
  return (el?.closest(".frame__page") as HTMLElement | null) ?? (document.scrollingElement as HTMLElement | null);
}

const holds = new WeakMap<HTMLElement, () => void>();

/**
 * Call before a box's content is swapped for content that may be shorter
 * (a tab for another). A page scrolled down would otherwise jump up as it
 * loses height, and the reader lose their place. The box keeps the height
 * that holds the page still, and gives it back as the reader scrolls up.
 */
export function holdHeight(box: HTMLElement | null) {
  if (!box) return;
  holds.get(box)?.();
  const scroller = scrollerOf(box);
  if (!scroller) return;
  box.style.minHeight = `${box.offsetHeight}px`;
  const release = () => {
    box.style.minHeight = "";
    scroller.removeEventListener("scroll", fit);
    holds.delete(box);
  };
  function fit() {
    const content = (box!.firstElementChild as HTMLElement | null)?.offsetHeight ?? 0;
    const below = scroller!.scrollHeight - scroller!.scrollTop - scroller!.clientHeight;
    const keep = box!.offsetHeight - below;
    if (keep <= content + 1) release();
    else box!.style.minHeight = `${keep}px`;
  }
  holds.set(box, release);
  scroller.addEventListener("scroll", fit, { passive: true });
  requestAnimationFrame(() => requestAnimationFrame(fit));
}
