/** Major gridlines for a standalone price chart. Keep them on whole ticks
 * when we know the tick, with space for a readable label on every line. */
export function priceTicks(min: number, max: number, tick: number | null, height: number): number[] {
  if (!(max > min && height > 0)) return [];
  const raw = (max - min) / Math.max(1, height / 24);
  const known = tick != null && tick > 0;
  const unit = known ? tick : 1;
  const wanted = known ? Math.max(1, raw / unit) : raw;
  const magnitude = 10 ** Math.floor(Math.log10(wanted));
  const multiple = [1, 2, 5, 10].find(n => n * magnitude >= wanted) ?? 10;
  const step = Number((multiple * magnitude * unit).toPrecision(12));
  const first = Math.ceil(min / step - 1e-9);
  const last = Math.floor(max / step + 1e-9);
  if (!Number.isSafeInteger(first) || !Number.isSafeInteger(last)) return [];
  const ticks = [];
  for (let i = first; i <= last; i++) ticks.push(Number((i * step).toPrecision(14)));
  return ticks;
}

/** Separate the latest quotes before laying out axis labels. Only the tags
 * move, the plotted lines keep their actual prices. */
export function quoteTags(ask: number | null, bid: number | null, yOf: (v: number) => number, top: number, bottom: number) {
  const tags = [];
  if (ask != null && Number.isFinite(ask)) tags.push({ side: "ask" as const, price: ask, y: yOf(ask) });
  if (bid != null && Number.isFinite(bid)) tags.push({ side: "bid" as const, price: bid, y: yOf(bid) });
  if (tags.length === 2 && tags[1].y - tags[0].y < 18) {
    const center = Math.max(top + 17, Math.min(bottom - 17, (tags[0].y + tags[1].y) / 2));
    tags[0].y = center - 9;
    tags[1].y = center + 9;
  }
  return tags;
}
