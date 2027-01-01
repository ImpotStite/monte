import { useRef, useState } from "react";
import { animateLayout } from "../ds/index.ts";
import { keepOrder } from "../lib/heldOrder.ts";

/**
 * Holds a live list's order while the pointer or the keyboard is in it, so a
 * row never leaves from under a click. Let go, the rows glide to where they
 * now belong. A new `scope` (another sort or filter: the reader's own change)
 * takes its order at once.
 */
export function useHeldOrder<Row>(rows: readonly Row[], rowKey: (row: Row) => string, scope: string) {
  const [pointing, setPointing] = useState(false);
  const [focused, setFocused] = useState(false);
  const held = pointing || focused;
  const shown = useRef<{ scope: string; keys: string[] } | null>(null);
  const kept = held && shown.current?.scope === scope ? keepOrder(rows, rowKey, shown.current.keys) : rows;
  shown.current = { scope, keys: kept.map(rowKey) };
  const waiting = kept.some((row, i) => rowKey(row) !== rowKey(rows[i]));
  const release = (box: HTMLElement, list?: string) => { if (waiting && list) animateLayout([box.querySelector(list)]); };
  return {
    rows: kept, held, waiting,
    /** For the element around the rows; `list` finds their parent in it, for them to glide when let go. */
    handlers: (list?: string) => ({
      onPointerEnter: () => setPointing(true),
      onPointerLeave: (event: { currentTarget: HTMLElement }) => { if (!focused) release(event.currentTarget, list); setPointing(false); },
      onFocus: (event: { target: Element }) => setFocused(event.target.matches(":focus-visible")),
      onBlur: (event: { currentTarget: HTMLElement; relatedTarget: Element | null }) => {
        if (event.currentTarget.contains(event.relatedTarget)) return;
        if (!pointing) release(event.currentTarget, list);
        setFocused(false);
      },
    }),
  };
}
