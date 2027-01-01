// Orders of movable cards: pure, for the sortable sections.

/** `ids` in the saved order; ones not saved yet keep their place after the rest. */
export function arrange(saved: readonly string[] | undefined, ids: readonly string[]): string[] {
  const known = (saved ?? []).filter((id, i, all) => ids.includes(id) && all.indexOf(id) === i);
  return known.concat(ids.filter(id => !known.includes(id)));
}

/** Applies a move to an order: `swap` trades the two places, otherwise the card is taken out and put back at `to`. */
export function moved<T extends string>(order: readonly T[], from: number, to: number, swap: boolean): T[] {
  const next = order.slice();
  if (swap) [next[from], next[to]] = [next[to], next[from]];
  else next.splice(to, 0, ...next.splice(from, 1));
  return next;
}
