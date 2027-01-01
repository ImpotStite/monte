// Cards an operator can put in their own order within a section, kept
// between sessions.

import { cx, useReorder, type Reorderable } from "../ds/index.ts";
import { arrange, moved } from "../lib/layout.ts";
import { setPref, state } from "../lib/store.ts";

/**
 * The cards `ids` of the section `key`, in the order the operator left them.
 * Spread `container` on the element holding them, `slot` on each card's
 * wrapper (a direct child) and `reorder(id)` on its header; render `live`
 * once, for screen readers.
 */
export function useSortable<T extends HTMLElement = HTMLDivElement>(key: string, ids: readonly string[], { label, swap = false }: {
  label: (id: string) => string;
  /** Cards trade places (each takes the slot it lands in) rather than being inserted. */
  swap?: boolean;
}) {
  const order = arrange(state.prefs.layouts[key], ids);
  const reorder = useReorder<T>({
    count: order.length,
    swap,
    label: index => label(order[index] ?? ""),
    onMove: (from, to) => {
      // Read again: keyboard moves can come several in one go.
      const current = arrange(state.prefs.layouts[key], ids);
      setPref("layouts", { ...state.prefs.layouts, [key]: moved(current, from, to, swap) });
    },
  });
  return {
    order,
    container: reorder.container,
    /** Spread on each card's wrapper; `className` adds to the slot's own. */
    slot: (className?: string | false) => ({ "data-reorder-item": true, className: cx("ds-slot", className) }),
    reorder: (id: string): Reorderable => {
      const index = order.indexOf(id);
      return { handle: reorder.handle(index), grip: reorder.grip(index) };
    },
    live: <div className="sr-only" aria-live="assertive">{reorder.message}</div>,
  };
}
