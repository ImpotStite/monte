// Binary search over points sorted by time: the charts look up the first
// visible sample, or the one nearest the pointer, on every frame.

/** Index of the first item whose `t` is at or after `t`; `items.length` if none is. */
export function lowerBound(items: readonly { t: number }[], t: number): number {
  let lo = 0;
  let hi = items.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (items[mid].t < t) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

/** The item whose `t` is nearest `t` (the earlier on a tie), or null for none. */
export function nearestByTime<T extends { t: number }>(items: readonly T[], t: number): T | null {
  if (!items.length) return null;
  const i = lowerBound(items, t);
  if (i === 0) return items[0];
  if (i === items.length) return items[i - 1];
  return t - items[i - 1].t <= items[i].t - t ? items[i - 1] : items[i];
}
