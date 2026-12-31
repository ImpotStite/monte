// Items arriving in live lists: which ones are new, and a list of fixed
// height that new items slide into from the top.

import { useLayoutEffect, useRef, type ReactNode } from "react";
import { cx } from "./cx.ts";
import { reducedMotion } from "./motion.ts";
import "./arrivals.css";

/**
 * Keys that were not in the list the last time it rendered. Empty on the
 * first render, so opening a page does not light everything up at once.
 * `scope` resets it (another strategy is a new list, not new arrivals).
 */
export function useArrivals(keys: string[], scope: unknown = null): Set<string> {
  const seen = useRef<Set<string> | null>(null);
  const lastScope = useRef(scope);
  if (lastScope.current !== scope) {
    lastScope.current = scope;
    seen.current = null;
  }
  const fresh = new Set<string>();
  if (seen.current) for (const key of keys) if (!seen.current.has(key)) fresh.add(key);
  const next = new Set(keys);
  useLayoutEffect(() => { seen.current = next; });
  return fresh;
}

/**
 * A live list, newest first, that never changes height: it always takes
 * `rows` rows. New items slide in from the top, pushing the others down
 * together, and the oldest slide out under the bottom edge.
 */
export function FeedList<T>({ items, keyOf, render, rows, rowHeight, empty, scope, label, className }: {
  items: T[];
  keyOf: (item: T) => string;
  render: (item: T) => ReactNode;
  rows: number;
  rowHeight: number;
  empty?: ReactNode;
  scope?: unknown;
  label?: string;
  className?: string;
}) {
  // One row more than fits, so the bottom edge is covered while sliding.
  const shown = items.slice(0, rows + 1);
  const keys = shown.map(keyOf);
  const fresh = useArrivals(keys, scope);
  const list = useRef<HTMLUListElement>(null);

  // New items at the top: start the list shifted up by their height, then let it glide down.
  let leading = 0;
  while (leading < keys.length && fresh.has(keys[leading])) leading++;
  useLayoutEffect(() => {
    const el = list.current;
    // A flood replaces the list: gliding most of it would never let a row be read.
    if (!el || leading === 0 || leading > rows / 2 || reducedMotion()) return;
    el.style.transition = "none";
    el.style.transform = `translateY(${-leading * rowHeight}px)`;
    void el.offsetHeight;
    el.style.transition = "";
    el.style.transform = "";
  });

  return (
    <div className={cx("ds-feed", className)} style={{ height: rows * rowHeight, ["--feed-row" as string]: `${rowHeight}px` }}>
      {items.length === 0 ? <div className="ds-feed__empty">{empty}</div> : null}
      <ul ref={list} className="ds-feed__list" aria-label={label}>
        {shown.map((item, i) => (
          <li key={keys[i]} className={cx("ds-feed__row", fresh.has(keys[i]) && "is-new")} aria-hidden={i >= rows || undefined}>
            {render(item)}
          </li>
        ))}
      </ul>
    </div>
  );
}
