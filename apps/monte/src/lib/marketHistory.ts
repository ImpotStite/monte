// What happened in each market over the last half hour, kept in the browser
// from the snapshots it already receives: best bid and ask, each strategy's
// fair value, how long each of our orders rested where, and our fills
// (partial ones included). Nothing here asks the backend for more.
//
// Pure: the store feeds it and the charts read it, so it can be tested alone.

import type { Book, Order, Strategy } from "./types.ts";
import { lowerBound } from "./search.ts";
import type { OrderPast } from "./orderPast.ts";

export const MARKET_HISTORY_MS = 30 * 60_000;

/** The least time a chart spans, so its first seconds are not stretched across it. */
export const MIN_CHART_MS = 30_000;

/**
 * Where a chart of the last `windowMs` begins: as far back as the window asks
 * or the history goes, whichever is later. Two minutes of prices fill the
 * chart instead of the last corner of an empty half hour.
 */
export function chartStart(firstMs: number | undefined, nowMs: number, windowMs: number): number {
  const span = firstMs == null ? 0 : nowMs - firstMs;
  return nowMs - Math.min(windowMs, Math.max(MIN_CHART_MS, span));
}

/** When the oldest thing a chart of these strategies can show happened; null for every strategy. */
export function firstKnown(entry: InstrumentHistory | undefined, strategies: string[] | null): number | undefined {
  if (!entry) return undefined;
  let first = entry.samples[0]?.t ?? Infinity;
  for (const span of entry.spans) if (span.start < first && (!strategies || strategies.includes(span.strategy))) first = span.start;
  for (const fill of entry.fills) if (fill.t < first && (!strategies || strategies.includes(fill.strategy))) first = fill.t;
  return Number.isFinite(first) ? first : undefined;
}

/**
 * What a market showed from `t` until the next sample: a value holds from the
 * moment it was seen until it is replaced, so a sample is only added when
 * something changed, at the time of the snapshot that first carried it.
 */
export interface MarketSample {
  t: number;
  bid: number | null;
  ask: number | null;
  /** Fair value per strategy; null while the strategy reports it invalid. */
  fvs: Record<string, number | null>;
  /** Nothing is known from here on: the book stopped arriving, or the data froze. */
  gap?: true;
}

/** One stretch of an order resting at one price. A price change ends it and starts another. */
export interface OrderSpan {
  id: string;
  strategy: string;
  side: "buy" | "sell";
  price: number;
  remaining: number;
  filled: number;
  start: number;
  end: number | null;
  /** How the stretch ended: still resting, filled, canceled, or moved to another price. */
  outcome: "active" | "filled" | "canceled" | "moved";
}

export interface FillEvent {
  t: number;
  strategy: string;
  side: "buy" | "sell";
  price: number;
  /** What filled at that moment, not the order's total. */
  quantity: number;
  orderId: string;
  /** The order was not yet complete: a partial fill. */
  partial: boolean;
}

export interface InstrumentHistory {
  /** Smallest price step seen in the book: the market's tick, as far as can be told. */
  tick: number | null;
  samples: MarketSample[];
  spans: OrderSpan[];
  fills: FillEvent[];
}

export interface Contributor {
  strategy: Strategy;
  /** Telemetry is current: its fair values and orders describe now. */
  online: boolean;
}

/** When, on the backend's clock, something the bot stamped in nanoseconds happened. */
export type BotClock = (strategy: Strategy, timestampNs: unknown) => number | null;

const finite = (value: unknown): number | null => {
  if (value == null || value === "") return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
};

const orderId = (order: Order) => order.internal_order_id
  || `${order.side}|${order.instrument}|${order.price}|${order.created_timestamp}`;

/**
 * The smallest gap between any two prices of the book, or `previous` when
 * that is smaller: a tick is never inferred larger than one already seen.
 */
export function inferTick(previous: number | null, book: Pick<Book, "bids" | "asks">): number | null {
  const prices: number[] = [];
  for (const level of [...(book.asks ?? []), ...(book.bids ?? [])]) {
    const price = finite(level.price);
    if (price != null) prices.push(price);
  }
  prices.sort((a, b) => a - b);
  let tick = previous ?? Infinity;
  for (let i = 1; i < prices.length; i++) {
    // Rounded so float noise (0.30000000000000004) does not pass for a finer tick.
    const gap = Number((prices[i] - prices[i - 1]).toPrecision(8));
    if (gap > 0 && gap < tick) tick = gap;
  }
  return Number.isFinite(tick) ? tick : null;
}

function sameQuote(sample: MarketSample, bid: number | null, ask: number | null, fvs: Record<string, number | null>) {
  if (sample.bid !== bid || sample.ask !== ask) return false;
  const keys = Object.keys(fvs);
  return keys.length === Object.keys(sample.fvs).length && keys.every(key => key in sample.fvs && sample.fvs[key] === fvs[key]);
}

/** Drops what fell out of the window in one splice, keeping the sample in force at its start. */
function trim(entry: InstrumentHistory, cutoff: number) {
  const stale = lowerBound(entry.samples, cutoff) - 1;
  if (stale > 0) entry.samples.splice(0, stale);
}

interface Tracking {
  /** Open spans by order id. */
  open: Map<string, OrderSpan>;
  /** Filled quantity already turned into fill events, by order id, with when it was last listed. */
  filled: Map<string, { quantity: number; at: number }>;
}

/** An order no longer listed is forgotten after this, so one that reappears is not counted twice meanwhile. */
const FORGET_MS = 60_000;

const total = (fills: { quantity: number }[]) => fills.reduce((sum, fill) => sum + fill.quantity, 0);

export class MarketHistory {
  readonly byInstrument = new Map<string, InstrumentHistory>();
  private tracking = new Map<string, Tracking>();
  /** When each strategy's orders were first seen here. */
  private since = new Map<string, number>();
  /** Strategies whose log has been read back; once is enough, what follows is recorded live. */
  private readBack = new Set<string>();

  get(instrument: string): InstrumentHistory | undefined {
    return this.byInstrument.get(instrument);
  }

  /**
   * The data stopped at `t` (the stream was lost): every line stops there, and
   * the next snapshot starts them again even if nothing moved meanwhile.
   */
  pause(t: number) {
    for (const entry of this.byInstrument.values()) this.stop(entry, t);
  }

  private stop(entry: InstrumentHistory, t: number) {
    const last = entry.samples[entry.samples.length - 1];
    if (last && !last.gap) entry.samples.push({ t: Math.max(t, last.t), bid: null, ask: null, fvs: {}, gap: true });
  }

  private ensure(instrument: string): InstrumentHistory {
    let entry = this.byInstrument.get(instrument);
    if (!entry) {
      entry = { tick: null, samples: [], spans: [], fills: [] };
      this.byInstrument.set(instrument, entry);
    }
    return entry;
  }

  needsPast(strategy: string): boolean {
    return this.since.has(strategy) && !this.readBack.has(strategy);
  }

  /**
   * Adds what a strategy's orders did before they were first seen here, as
   * its log tells it. Everything from then on was recorded as it happened and
   * stays as it is.
   */
  addPast(strategy: string, past: OrderPast) {
    const since = this.since.get(strategy);
    if (since == null || this.readBack.has(strategy)) return;
    this.readBack.add(strategy);

    const recorded = new Map<string, OrderSpan>();
    for (const entry of this.byInstrument.values()) {
      for (const span of entry.spans) if (span.strategy === strategy && !recorded.has(span.id)) recorded.set(span.id, span);
    }
    // The stretch an order was in when first seen is already here, but it was
    // taken to start when the order was made: it starts where the log confirms it.
    const last = new Map(past.spans.filter(span => span.start < since && recorded.has(span.id)).map(span => [span.id, span]));
    for (const [id, span] of last) {
      const seen = recorded.get(id)!;
      seen.start = Math.max(seen.start, span.start);
    }

    const touched = new Set<InstrumentHistory>();
    for (const { instrument, ...span } of past.spans) {
      // One left open has an end the log does not tell.
      if (span.start >= since || span.end == null || last.get(span.id)?.start === span.start) continue;
      const entry = this.ensure(instrument);
      entry.spans.push(span);
      touched.add(entry);
    }
    // What an order had filled when first seen was recorded as one fill. The
    // log has each of them, so they take its place, unless the log starts too
    // late to have them all.
    const earlier = past.fills.filter(fill => fill.t <= since);
    for (const id of new Set(earlier.map(fill => fill.orderId))) {
      const fills = earlier.filter(fill => fill.orderId === id);
      const entry = this.ensure(fills[0].instrument);
      const merged = entry.fills.filter(fill => fill.strategy === strategy && fill.orderId === id && fill.t <= since);
      if (total(fills) < total(merged) * (1 - 1e-6)) continue;
      entry.fills = entry.fills.filter(fill => !merged.includes(fill));
      for (const { instrument: _, ...fill } of fills) entry.fills.push(fill);
      touched.add(entry);
    }
    for (const entry of touched) this.expire(entry, since - MARKET_HISTORY_MS);
  }

  /** Drops the orders and fills older than `cutoff`, and keeps the rest in order. */
  private expire(entry: InstrumentHistory, cutoff: number) {
    entry.spans = entry.spans.filter(span => span.end == null || span.end >= cutoff);
    entry.fills = entry.fills.filter(fill => fill.t >= cutoff).sort((a, b) => a.t - b.t);
  }

  /**
   * Takes in the current books and strategies at `t` (backend clock). Prices
   * are kept for markets with a book; orders and fills for every market a
   * reporting strategy trades.
   */
  record(t: number, books: Map<string, Book>, contributors: Contributor[], clock: BotClock) {
    const cutoff = t - MARKET_HISTORY_MS;
    for (const [instrument, book] of books) {
      const entry = this.ensure(instrument);
      entry.tick = inferTick(entry.tick, book);
      // An unseeded book's touch is not the market's: leave a gap.
      const seeded = book.valid !== false;
      const bid = seeded ? finite(book.bids?.[0]?.price ?? book.best_bid?.price) : null;
      const ask = seeded ? finite(book.asks?.[0]?.price ?? book.best_ask?.price) : null;
      const fvs: Record<string, number | null> = {};
      for (const { strategy, online } of contributors) {
        if (!online) continue;
        for (const actor of strategy.actors ?? []) {
          if (actor.instrument !== instrument) continue;
          const value = actor.fair_value_is_valid ? finite(actor.fair_value_number ?? actor.fair_value) : null;
          // Several actors on one market: the first valid value stands for the strategy.
          if (!(strategy.strategy_id in fvs) || (fvs[strategy.strategy_id] == null && value != null)) fvs[strategy.strategy_id] = value;
        }
      }
      const last = entry.samples[entry.samples.length - 1];
      // The same as before still holds: no new point, or a flat line would be drawn as news.
      if (!last || last.gap || !sameQuote(last, bid, ask, fvs)) entry.samples.push({ t: last ? Math.max(t, last.t) : t, bid, ask, fvs });
    }
    // A book no longer sent (no one asks for it, or its feed went away): what
    // it showed is not known past now, so its line stops here.
    for (const [instrument, entry] of this.byInstrument) {
      if (!books.has(instrument)) this.stop(entry, t);
      trim(entry, cutoff);
    }

    for (const { strategy, online } of contributors) {
      const id = strategy.strategy_id;
      const tracking = this.tracking.get(id) ?? { open: new Map(), filled: new Map() };
      this.tracking.set(id, tracking);
      // A silent strategy's lists are its last word, not the present: leave its spans open until it speaks again.
      if (!online) continue;
      if (!this.since.has(id)) this.since.set(id, t);
      const active = new Map<string, Order>();
      // Every market it trades, shown or not, so a book opened later does not take old orders for new ones.
      for (const order of strategy.active_orders ?? []) active.set(orderId(order), order);
      const done = new Map<string, Order>();
      for (const order of strategy.recently_filled_orders ?? []) done.set(orderId(order), order);

      // Fills: growth of each order's filled quantity, placed when the bot says it happened.
      for (const [key, order] of [...active, ...done]) {
        const filled = finite(order.filled_quantity) ?? 0;
        const seen = tracking.filled.get(key);
        const before = seen?.quantity ?? 0;
        tracking.filled.set(key, { quantity: Math.max(before, filled), at: t });
        if (!(filled > before + 1e-12)) continue;
        const price = finite(order.price);
        if (price == null) continue;
        const when = clock(strategy, order.updated_timestamp);
        // A fill from before this page was watching, too old to place, is not drawn at now.
        if (!seen && (when == null || when < cutoff)) continue;
        this.ensure(order.instrument).fills.push({
          t: when != null && when <= t ? Math.max(when, cutoff) : t,
          strategy: id,
          side: order.side,
          price,
          quantity: filled - before,
          orderId: key,
          partial: !done.has(key),
        });
      }
      for (const [key, seen] of tracking.filled) {
        if (!active.has(key) && !done.has(key) && t - seen.at > FORGET_MS) tracking.filled.delete(key);
      }

      // Spans: open while listed at one price; closed when gone or moved.
      for (const [key, span] of tracking.open) {
        const order = active.get(key);
        const price = order ? finite(order.price) : null;
        if (order && price === span.price) {
          span.remaining = finite(order.remaining_quantity) ?? span.remaining;
          span.filled = finite(order.filled_quantity) ?? span.filled;
          continue;
        }
        span.end = t;
        span.outcome = order ? "moved" : done.has(key) ? "filled" : "canceled";
        tracking.open.delete(key);
      }
      for (const [key, order] of active) {
        if (tracking.open.has(key)) continue;
        const price = finite(order.price);
        if (price == null) continue;
        const created = clock(strategy, order.created_timestamp);
        const reopened = this.get(order.instrument)?.spans.some(span => span.id === key && span.strategy === id);
        // A new order starts when the bot made it; one that moved, or that predates the window, starts now.
        const start = !reopened && created != null && created <= t && created >= cutoff ? created : t;
        const span: OrderSpan = {
          id: key,
          strategy: id,
          side: order.side,
          price,
          remaining: finite(order.remaining_quantity) ?? 0,
          filled: finite(order.filled_quantity) ?? 0,
          start,
          end: null,
          outcome: "active",
        };
        tracking.open.set(key, span);
        this.ensure(order.instrument).spans.push(span);
      }
    }

    for (const entry of this.byInstrument.values()) this.expire(entry, cutoff);
  }
}
