// Reordering a grid of cards by dragging, or from the keyboard.
//
// The picked-up card follows the pointer; the others slide to where they
// would be if it were dropped now. Nothing is reordered in the state until it
// is dropped, so the layout never jumps under the pointer. Each card is moved
// with a transform only, measured against where the cards were when the drag
// started.
//
// Two ways to land: `insert` (the default) takes the card out and puts it
// back at the drop, the cards in between closing up; `swap` trades places
// with the card dropped on, every other card staying put. Swap suits a
// layout of slots of different sizes, where each card takes the size of the
// slot it lands in.

import { useLayoutEffect, useRef, useState, type KeyboardEvent, type PointerEvent } from "react";
import { reducedMotion } from "./motion.ts";

interface Drag {
  from: number;
  to: number;
  x: number;
  y: number;
  pointerId: number;
  started: boolean;
  touch: boolean;
  homes: DOMRect[];
  items: HTMLElement[];
}

const SETTLE_MS = 250;

export function useReorder<T extends HTMLElement>({ count, onMove, label, swap = false }: {
  count: number;
  /** Commit: move the item at `from` to `to` (or, with `swap`, trade the two). */
  onMove: (from: number, to: number) => void;
  /** Names the item at an index, for announcements. */
  label: (index: number) => string;
  /** The dropped card trades places with the one under it instead of being inserted. */
  swap?: boolean;
}) {
  const container = useRef<T | null>(null);
  const drag = useRef<Drag | null>(null);
  const settling = useRef(false);
  const [grabbed, setGrabbed] = useState<number | null>(null);
  const [message, setMessage] = useState("");
  const keyboardStart = useRef<number | null>(null);
  /** A keyboard move re-inserts the focused card, which blurs it for a moment. */
  const keyboardMoving = useRef(false);

  const items = () => [...(container.current?.querySelectorAll<HTMLElement>(":scope > [data-reorder-item]") ?? [])];

  // After a drop is committed the cards render in their new order: clear the
  // transforms before the browser paints, so nothing moves twice.
  useLayoutEffect(() => {
    if (!settling.current) return;
    settling.current = false;
    for (const el of items()) {
      el.style.transition = "none";
      el.style.transform = "";
      el.style.zIndex = "";
      el.removeAttribute("data-lifted");
      el.removeAttribute("data-dropping");
    }
    requestAnimationFrame(() => { for (const el of items()) el.style.transition = ""; });
  });

  const shift = (d: Drag) => {
    d.items.forEach((el, i) => {
      if (i === d.from) return;
      if (swap) {
        // Only the card under the drop moves, to where the dragged one was.
        const dx = i === d.to ? d.homes[d.from].left - d.homes[i].left : 0;
        const dy = i === d.to ? d.homes[d.from].top - d.homes[i].top : 0;
        el.style.transform = dx || dy ? `translate(${dx}px, ${dy}px)` : "";
        return;
      }
      // Where this item ends up if the dragged one lands at `to`.
      let slot = i;
      if (d.from < d.to && i > d.from && i <= d.to) slot = i - 1;
      if (d.from > d.to && i < d.from && i >= d.to) slot = i + 1;
      const dx = d.homes[slot].left - d.homes[i].left;
      const dy = d.homes[slot].top - d.homes[i].top;
      el.style.transform = dx || dy ? `translate(${dx}px, ${dy}px)` : "";
    });
  };

  const nearest = (d: Drag, x: number, y: number) => {
    let best = d.to;
    let bestDistance = Infinity;
    d.homes.forEach((rect, i) => {
      const distance = Math.hypot(rect.left + rect.width / 2 - x, rect.top + rect.height / 2 - y);
      if (distance < bestDistance) { bestDistance = distance; best = i; }
    });
    return best;
  };

  const end = (commit: boolean) => {
    const d = drag.current;
    drag.current = null;
    delete document.documentElement.dataset.reordering;
    if (!d?.started) return;
    const lifted = d.items[d.from];
    const to = commit ? d.to : d.from;
    if (!commit) for (const el of d.items) el.style.transform = "";
    // Glide into the slot, then commit the new order.
    const dx = d.homes[to].left - d.homes[d.from].left;
    const dy = d.homes[to].top - d.homes[d.from].top;
    lifted.setAttribute("data-dropping", "true");
    lifted.removeAttribute("data-lifted");
    lifted.style.transform = dx || dy ? `translate(${dx}px, ${dy}px)` : "";
    setMessage(commit && to !== d.from ? `${label(d.from)} moved to position ${to + 1} of ${count}` : "Reorder cancelled");
    const finish = () => {
      if (to !== d.from) {
        settling.current = true;
        onMove(d.from, to);
      } else {
        lifted.style.zIndex = "";
        lifted.removeAttribute("data-dropping");
      }
    };
    if (reducedMotion()) finish();
    else window.setTimeout(finish, SETTLE_MS);
  };

  useLayoutEffect(() => {
    const onKey = (event: globalThis.KeyboardEvent) => { if (event.key === "Escape" && drag.current?.started) end(false); };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  });

  /** Spread on the element that picks a card up (its header or grip). */
  const handle = (index: number) => ({
    onPointerDown(event: PointerEvent<HTMLElement>) {
      if (event.button !== 0 || drag.current || settling.current) return;
      // Buttons inside the header keep working, and text marked as selectable
      // (figures worth copying) is selected rather than picked up.
      if ((event.target as Element).closest("button, a, input, select, [data-selectable]") && !(event.target as Element).closest("[data-reorder-grip]")) return;
      const all = items();
      drag.current = {
        from: index, to: index, x: event.clientX, y: event.clientY, pointerId: event.pointerId,
        started: false, touch: event.pointerType !== "mouse", homes: all.map(el => el.getBoundingClientRect()), items: all,
      };
      event.currentTarget.setPointerCapture?.(event.pointerId);
    },
    onPointerMove(event: PointerEvent<HTMLElement>) {
      const d = drag.current;
      if (!d || d.pointerId !== event.pointerId) return;
      const dx = event.clientX - d.x;
      const dy = event.clientY - d.y;
      if (!d.started) {
        if (Math.hypot(dx, dy) < (d.touch ? 10 : 3)) return;
        d.started = true;
        document.documentElement.dataset.reordering = "true";
        d.items[d.from].setAttribute("data-lifted", "true");
        d.items[d.from].style.zIndex = "5";
      }
      d.items[d.from].style.transform = `translate(${dx}px, ${dy}px)`;
      const to = nearest(d, event.clientX - (d.x - (d.homes[d.from].left + d.homes[d.from].width / 2)), event.clientY - (d.y - (d.homes[d.from].top + d.homes[d.from].height / 2)));
      if (to !== d.to) { d.to = to; shift(d); }
    },
    onPointerUp() { end(true); },
    onPointerCancel() { end(false); },
  });

  /** Spread on a focusable grip: Space picks up and drops, arrows move, Escape cancels. */
  const grip = (index: number) => ({
    "data-reorder-grip": true,
    "aria-pressed": grabbed === index,
    "aria-label": `Reorder ${label(index)}, position ${index + 1} of ${count}`,
    onKeyDown(event: KeyboardEvent<HTMLElement>) {
      const key = event.key;
      if (key === " " || key === "Enter") {
        event.preventDefault();
        if (grabbed === index) {
          setGrabbed(null);
          keyboardStart.current = null;
          setMessage(`${label(index)} dropped at position ${index + 1} of ${count}`);
        } else {
          setGrabbed(index);
          keyboardStart.current = index;
          setMessage(`${label(index)} picked up. Arrow keys move it, Space drops it, Escape cancels`);
        }
        return;
      }
      if (grabbed !== index) return;
      if (key === "Escape") {
        event.preventDefault();
        const start = keyboardStart.current;
        // A swap is its own undo; an insert is undone by moving it back.
        if (start != null && start !== index) {
          keyboardMoving.current = true;
          onMove(index, start);
        }
        setGrabbed(null);
        keyboardStart.current = null;
        setMessage("Reorder cancelled");
        refocus(start ?? index);
        return;
      }
      // Left and Right move one place; Up and Down a whole row of the grid.
      const firstTop = items()[0]?.getBoundingClientRect().top;
      const perRow = Math.max(1, items().filter(el => Math.abs(el.getBoundingClientRect().top - (firstTop ?? 0)) < 2).length);
      const step = key === "ArrowLeft" ? -1 : key === "ArrowRight" ? 1 : key === "ArrowUp" ? -perRow : key === "ArrowDown" ? perRow : 0;
      if (!step) return;
      event.preventDefault();
      const to = Math.min(count - 1, Math.max(0, index + step));
      if (to === index) return;
      // From the keyboard the move is immediate.
      keyboardMoving.current = true;
      if (swap) {
        // As with a drop: the card trades places with the one at `to` only.
        // Undo the trade made by the previous arrow first, so the cards it
        // passed over go back where they were.
        const start = keyboardStart.current ?? index;
        if (index !== start) onMove(start, index);
        if (to !== start) onMove(start, to);
      } else {
        onMove(index, to);
      }
      setGrabbed(to);
      setMessage(`${label(index)} moved to position ${to + 1} of ${count}`);
      refocus(to);
    },
    onBlur() {
      if (keyboardMoving.current) return;
      if (grabbed === index) { setGrabbed(null); keyboardStart.current = null; }
    },
  });

  const refocus = (index: number) => {
    requestAnimationFrame(() => {
      items()[index]?.querySelector<HTMLElement>("[data-reorder-grip]")?.focus();
      keyboardMoving.current = false;
    });
  };

  return { container, handle, grip, message };
}
