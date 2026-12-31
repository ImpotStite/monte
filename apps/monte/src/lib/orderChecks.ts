// What a manual order must be before it is sent: the checks the strategy
// makes again, run here first to spare a round trip and to say why. No store,
// no network: plain functions of the order, the book and the strategy.

import { isReduceMode } from "./health.ts";
import { parseMarket } from "./market.ts";
import type { Book, Order, Strategy } from "./types.ts";

/** The actor every manual order is placed under, so the strategy's own actors leave it alone. */
export const MANUAL_ACTOR = "Manual";
/**
 * How far through the far touch an order that may cross can be priced, in
 * bps. Past it, the price is far likelier a slip of the arrow keys than a
 * wish to sweep the book; such an order is not for a ticket.
 */
export const MAX_THROUGH_BPS = 20;

/**
 * A typed amount as a number: a point for decimals, and commas or spaces
 * only as thousands separators in groups of three ("5,000", "5 000.5").
 * Anything else is NaN, never a guess: "0,0338" (a decimal comma) must not
 * become 338.
 */
export function parseAmount(text: string): number {
  const plain = text.trim().replace(/(\d) (?=\d{3}\b)/g, "$1");
  if (plain.includes(",") && !/^\d{1,3}(,\d{3})+(\.\d*)?$/.test(plain)) return NaN;
  const digits = plain.replace(/,/g, "");
  return digits === "" || !/^\d*\.?\d*$/.test(digits) || digits === "." ? NaN : Number(digits);
}

/** Venues whose resting orders are liquidity ranges: post-only, always. */
const POST_ONLY_VENUES = new Set(["UNIV3", "UNIV4"]);

export function isManual(order: Pick<Order, "actor_id">): boolean {
  return String(order.actor_id ?? "").split(":")[0] === MANUAL_ACTOR;
}

/** A venue that only takes post-only resting orders. */
export function postOnlyOnly(instrument: string): boolean {
  return POST_ONLY_VENUES.has(parseMarket(instrument).venue);
}

export interface Draft {
  side: "buy" | "sell";
  price: number;
  quantity: number;
  postOnly: boolean;
}

/** Steps of `tick` in `price`, allowing for float noise. */
function onTick(price: number, tick: number): boolean {
  const steps = price / tick;
  return Math.abs(steps - Math.round(steps)) < 1e-6;
}

/**
 * Why the strategy would refuse `draft` before it reached the venue, or null.
 * The strategy checks again; this only spares a round trip and says why.
 */
export function draftProblem(draft: Draft, instrument: string, strategy: Strategy, book: Book, tick: number | null): string | null {
  if (Number.isNaN(draft.quantity)) return "Size: digits and a point only, like 5000";
  if (Number.isNaN(draft.price)) return "Price: digits and a point only, like 0.0338";
  if (!(draft.quantity > 0)) return "The size must be above 0";
  if (!(draft.price > 0)) return "The price must be above 0";
  if (tick && !onTick(draft.price, tick)) return `The price is between ticks (${tick})`;
  if (postOnlyOnly(instrument) && !draft.postOnly) return "This venue only takes post-only orders";
  const bestBid = Number(book.bids?.[0]?.price);
  const bestAsk = Number(book.asks?.[0]?.price);
  if (draft.postOnly) {
    if (draft.side === "buy" && draft.price >= bestAsk) return "Post-only: a buy at or above the best ask would cross";
    if (draft.side === "sell" && draft.price <= bestBid) return "Post-only: a sell at or below the best bid would cross";
  } else {
    const through = draft.side === "buy" ? (draft.price / bestAsk - 1) * 10_000 : (1 - draft.price / bestBid) * 10_000;
    if (through > MAX_THROUGH_BPS) {
      return `A ${draft.side} ${through.toFixed(0)} bps through the best ${draft.side === "buy" ? "ask" : "bid"}: more than ${MAX_THROUGH_BPS} bps is not for a ticket`;
    }
  }
  if (isReduceMode(strategy.mode)) {
    const position = Number(strategy.positions?.find(p => p.instrument === instrument)?.position) || 0;
    const reduces = draft.side === "buy" ? position < 0 : position > 0;
    if (!reduces || draft.quantity > Math.abs(position)) return "The strategy is reducing: only an order that lowers its position, by no more than it holds";
  }
  return null;
}
