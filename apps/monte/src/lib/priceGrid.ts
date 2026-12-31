// A book laid out on a fixed price grid: one row per tick (or per group of
// ticks when zoomed out), empty prices included, so the distance between two
// rows is always the same amount of price. Rows stay where they are while the
// market moves inside them; the grid recentres only when the touch nears an
// edge. A chart drawn beside it can then use the rows as its price axis.
//
// Pure: no store, no DOM.

import type { Level } from "./types.ts";

/** Row heights and ticks per row, finest first; zooming out walks down the list. */
export const ZOOM_STEPS: readonly { rowPx: number; group: number }[] = [
  { rowPx: 24, group: 1 },
  { rowPx: 18, group: 1 },
  { rowPx: 14, group: 1 },
  { rowPx: 11, group: 1 },
  ...[2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10_000].map(group => ({ rowPx: 14, group })),
];

/** Book levels each side should show at least, when the height allows. */
const WANTED_LEVELS = 4;

export interface GridRow {
  /** Row number: the row's price is `key × group × tick`. NaN for a folded spread. */
  key: number;
  price: number;
  side: "ask" | "bid" | "spread";
  /** Size resting in the row (the sum of its levels when grouped). */
  quantity: number;
  /** Book levels merged into the row. */
  levels: number;
  /** Past the deepest level the backend sent: empty here means unknown, not empty. */
  beyond: boolean;
  /**
   * Inside a crossed book (best bid at or above best ask): the row's price is
   * on both sides of the book. `quantity` is the ask's, this the bid's.
   */
  crossedBid?: number;
}

export interface Grid {
  rows: GridRow[];
  rowPx: number;
  group: number;
  tick: number;
  /** Key of the first row, to keep the grid in place on the next update. */
  top: number | null;
  /** The spread was too wide to show tick by tick and stands as one row. */
  folded: boolean;
}

const finite = (value: unknown) => {
  const number = Number(value);
  return value != null && value !== "" && Number.isFinite(number) ? number : null;
};

/** The row a price falls in: asks round up, bids down, so a row never holds both. */
export function rowOf(price: number, tick: number, group: number, side: "ask" | "bid"): number {
  const ticks = Math.round(price / tick);
  return side === "ask" ? Math.ceil(ticks / group - 1e-9) : Math.floor(ticks / group + 1e-9);
}

export function rowPrice(key: number, tick: number, group: number): number {
  return Number((key * group * tick).toPrecision(12));
}

function bucket(levels: Level[] | undefined, tick: number, group: number, side: "ask" | "bid") {
  const rows = new Map<number, { quantity: number; levels: number }>();
  for (const level of levels ?? []) {
    const price = finite(level.price);
    const quantity = finite(level.quantity);
    if (price == null || quantity == null || quantity <= 0) continue;
    const key = rowOf(price, tick, group, side);
    const row = rows.get(key) ?? { quantity: 0, levels: 0 };
    row.quantity += quantity;
    row.levels += 1;
    rows.set(key, row);
  }
  return rows;
}

/** Spread rows shown tick by tick at most; past this the spread folds into one row. */
const maxSpreadRows = (rows: number) => Math.floor(rows / 3);

/**
 * Rows for `book` on a grid of `rows` rows. With `anchorTop` (the previous
 * grid's first row) the grid stays put as long as both touches are at least
 * a few rows from its edges.
 */
export function buildGrid(
  book: { asks?: Level[]; bids?: Level[] },
  tick: number,
  rows: number,
  zoom: { rowPx: number; group: number },
  anchorTop: number | null = null,
): Grid {
  const { group, rowPx } = zoom;
  const asks = bucket(book.asks, tick, group, "ask");
  const bids = bucket(book.bids, tick, group, "bid");
  const empty: Grid = { rows: [], rowPx, group, tick, top: null, folded: false };
  if (rows < 1 || (!asks.size && !bids.size)) return empty;

  const askKeys = Array.from(asks.keys());
  const bidKeys = Array.from(bids.keys());
  let bestAsk = askKeys.length ? Math.min(...askKeys) : null;
  let bestBid = bidKeys.length ? Math.max(...bidKeys) : null;
  // With one side empty, the other side's touch splits the grid.
  if (bestAsk == null) bestAsk = (bestBid as number) + 1;
  if (bestBid == null) bestBid = bestAsk - 1;
  const deepestAsk = askKeys.length ? Math.max(...askKeys) : bestAsk;
  const deepestBid = bidKeys.length ? Math.min(...bidKeys) : bestBid;
  const make = (key: number): GridRow => {
    // A crossed book: between the touches both sides have prices. A row
    // there is the side that rests at it, and keeps a bid that shares it,
    // rather than reading every bid above the best ask as an ask.
    const overlap = key >= bestAsk && key <= bestBid;
    const side = overlap
      ? (asks.has(key) || !bids.has(key) ? "ask" : "bid")
      : key >= bestAsk ? "ask" : key <= bestBid ? "bid" : "spread";
    const found = side === "ask" ? asks.get(key) : side === "bid" ? bids.get(key) : undefined;
    const row: GridRow = {
      key,
      price: rowPrice(key, tick, group),
      side,
      quantity: found?.quantity ?? 0,
      levels: found?.levels ?? 0,
      beyond: (side === "ask" && key > deepestAsk && askKeys.length > 0) || (side === "bid" && key < deepestBid && bidKeys.length > 0),
    };
    if (overlap) row.crossedBid = side === "ask" ? bids.get(key)?.quantity ?? 0 : 0;
    return row;
  };

  const gap = bestAsk - bestBid - 1;
  if (gap > maxSpreadRows(rows) && rows >= 3) {
    // Too wide to show tick by tick: asks, one row for the spread, bids.
    const upper = Math.floor((rows - 1) / 2);
    const lower = rows - 1 - upper;
    const out: GridRow[] = [];
    for (let key = bestAsk + upper - 1; key >= bestAsk; key--) out.push(make(key));
    out.push({
      key: NaN,
      price: (rowPrice(bestAsk, tick, group) + rowPrice(bestBid, tick, group)) / 2,
      side: "spread",
      quantity: 0,
      levels: 0,
      beyond: false,
    });
    for (let key = bestBid; key > bestBid - lower; key--) out.push(make(key));
    return { rows: out, rowPx, group, tick, top: null, folded: true };
  }

  // Recentred, the room left beside the spread is split between the sides;
  // the touch may then drift a quarter of it before the grid follows.
  const free = rows - Math.max(0, gap) - 2;
  const margin = Math.max(1, Math.min(WANTED_LEVELS, Math.floor(free / 4)));
  const keep = anchorTop != null
    && bestAsk <= anchorTop - margin
    && bestBid >= anchorTop - rows + 1 + margin;
  const top = keep ? (anchorTop as number) : Math.round((bestAsk + bestBid) / 2 + (rows - 1) / 2);
  const out: GridRow[] = [];
  for (let key = top; key > top - rows; key--) out.push(make(key));
  return { rows: out, rowPx, group, tick, top, folded: false };
}

/**
 * A tick to lay out a book that has shown only one price, when no gap between
 * two prices has told the real one: the last decimal its prices are written
 * with (2.5 → 0.1). It is a guess, kept apart from the inferred tick, so a
 * real gap still replaces it.
 */
export function guessTick(book: { asks?: Level[]; bids?: Level[] }): number | null {
  let decimals = -1;
  for (const level of [...(book.asks ?? []), ...(book.bids ?? [])]) {
    const text = String(level.price ?? "").trim();
    if (!text || !Number.isFinite(Number(text)) || /e/i.test(text)) continue;
    const dot = text.indexOf(".");
    decimals = Math.max(decimals, dot < 0 ? 0 : text.replace(/0+$/, "").length - dot - 1);
  }
  return decimals < 0 ? null : Number((10 ** -decimals).toPrecision(12));
}

/**
 * The finest zoom step at which `heightPx` shows at least a few levels a
 * side, the spread, and room for the touch to move as much as it lately did. With `current`, a coarser step is kept until the finer
 * one fits with room to spare, so the zoom does not flap on every update.
 */
export function autoZoom(
  book: { asks?: Level[]; bids?: Level[] },
  tick: number,
  heightPx: number,
  current: number | null = null,
  /** How far the touch travelled lately, in price: room for it, so a fast market does not recentre every update. */
  recentMove = 0,
): number {
  const needAt = (index: number) => {
    const { group } = ZOOM_STEPS[index];
    const side = (levels: Level[] | undefined, kind: "ask" | "bid") => {
      const keys = Array.from(bucket(levels, tick, group, kind).keys()).sort((a, b) => (kind === "ask" ? a - b : b - a));
      if (!keys.length) return { touch: null as number | null, span: 0 };
      const far = keys[Math.min(WANTED_LEVELS, keys.length) - 1];
      return { touch: keys[0], span: Math.abs(far - keys[0]) + 1 };
    };
    const ask = side(book.asks, "ask");
    const bid = side(book.bids, "bid");
    const rows = Math.floor(heightPx / ZOOM_STEPS[index].rowPx);
    const gap = ask.touch != null && bid.touch != null ? ask.touch - bid.touch - 1 : 0;
    const spread = gap > maxSpreadRows(rows) ? 1 : gap;
    // Room for the touch to drift before the grid recentres: what it moved lately, and at least two rows a side.
    const drift = Math.max(2, Math.ceil(recentMove / (tick * group) / 2));
    return { rows, need: spread + 2 * (Math.max(ask.span, bid.span) + drift) };
  };
  let chosen = ZOOM_STEPS.length - 1;
  for (let i = 0; i < ZOOM_STEPS.length; i++) {
    const { rows, need } = needAt(i);
    if (rows >= need) {
      chosen = i;
      break;
    }
  }
  if (current != null && current > chosen && current < ZOOM_STEPS.length) {
    const { rows, need } = needAt(chosen);
    if (rows < need * 1.25) return current;
  }
  return chosen;
}

/**
 * Maps a price to a vertical position: the centre of the row holding it,
 * in between for prices between rows, extended past the ends at the same
 * rate. `offset` is the height above the first row.
 */
export function priceToY(grid: Grid, offset = 0): (price: number) => number {
  const anchors = grid.rows.map((row, i) => ({ price: row.price, y: offset + i * grid.rowPx + grid.rowPx / 2 }));
  if (anchors.length === 0) return () => NaN;
  if (anchors.length === 1) return () => anchors[0].y;
  const first = anchors[0];
  const last = anchors[anchors.length - 1];
  const perPx = (first.price - last.price) / Math.max(1e-12, last.y - first.y);
  return price => {
    if (price >= first.price) return first.y - (price - first.price) / perPx;
    if (price <= last.price) return last.y + (last.price - price) / perPx;
    for (let i = 0; i < anchors.length - 1; i++) {
      const a = anchors[i];
      const b = anchors[i + 1];
      if (price <= a.price && price >= b.price) {
        const span = a.price - b.price;
        return span <= 0 ? a.y : a.y + ((a.price - price) / span) * (b.y - a.y);
      }
    }
    return last.y;
  };
}

/**
 * Height of the grid's rows: as tall as a level list of the same depth,
 * spread included, up to a cap. The grid's zoom decides how many prices fit,
 * so more height adds nothing but a canvas too large for the browser
 * (200 levels would be close to 10,000 px).
 */
const GRID_MAX_PX = 720;
export const gridHeight = (levels: number) => Math.min(GRID_MAX_PX, (2 * levels + 1) * 24);
