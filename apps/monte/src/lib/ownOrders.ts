// Our side of a ladder: the orders the strategies have at each price, by
// where each stands, and which strategies trade an instrument at all. Read
// from the store, on each draw of a book.

import * as f from "./format.ts";
import { isStopped, telemetry } from "./health.ts";
import { botAgeMs, contributing, dataNow, state, tradedInstruments } from "./store.ts";
import type { Order, Strategy } from "./types.ts";

const FILL_FADE_MS = 3000;

/** Where an order stands, as a ladder tells them apart. */
export type OwnState = "submitted" | "resting" | "canceling";
export const OWN_STATES: OwnState[] = ["submitted", "resting", "canceling"];

export function ownState(status: unknown): OwnState {
  const value = String(status ?? "").toLowerCase();
  if (value === "pending_submit" || value === "submitted") return "submitted";
  // An order whose cancel was refused for a fill on its way is leaving the book too.
  if (value === "pending_cancel" || value === "pending_submit_and_cancel" || value === "pending_fill") return "canceling";
  return "resting";
}

export interface OwnBucket { remaining: number; filled: number; count: number }

export interface OwnLevel {
  side: "buy" | "sell";
  price: number;
  /** Open orders at the price by state: remaining and already filled. */
  states: Record<OwnState, OwnBucket>;
  remaining: number;
  count: number;
  /** Orders that filled completely in the last few seconds, fading from 1 to 0. */
  fills: { quantity: number; fade: number }[];
}

export const ownKey = (side: "buy" | "sell", price: unknown) => `${side}|${Number(price)}`;

/**
 * Our orders at each price of an instrument: one strategy's, or every
 * reporting one's. A fully filled order stays a few seconds where it filled.
 */
/** `leaveOut` drops orders shown on their own elsewhere, such as manual ones. */
export function ownOrdersAt(instrument: string, strategyId?: string, leaveOut?: (order: Order) => boolean): Map<string, OwnLevel> {
  const levels = new Map<string, OwnLevel>();
  const level = (side: "buy" | "sell", price: unknown) => {
    const key = ownKey(side, price);
    let entry = levels.get(key);
    if (!entry) {
      const bucket = () => ({ remaining: 0, filled: 0, count: 0 });
      entry = { side, price: Number(price), states: { submitted: bucket(), resting: bucket(), canceling: bucket() }, remaining: 0, count: 0, fills: [] };
      levels.set(key, entry);
    }
    return entry;
  };
  for (const strategy of contributing(strategyId)) {
    for (const order of strategy.active_orders ?? []) {
      if (order.instrument !== instrument || leaveOut?.(order)) continue;
      const remaining = Number(order.remaining_quantity ?? order.quantity) || 0;
      if (remaining <= 0) continue;
      const entry = level(order.side, order.price);
      const bucket = entry.states[ownState(order.status)];
      bucket.remaining += remaining;
      bucket.filled += Number(order.filled_quantity) || 0;
      bucket.count += 1;
      entry.remaining += remaining;
      entry.count += 1;
    }
    for (const order of strategy.recently_filled_orders ?? []) {
      if (order.instrument !== instrument) continue;
      const ageMs = botAgeMs(strategy, order.updated_timestamp) ?? Infinity;
      const quantity = Number(order.filled_quantity) || 0;
      if (!(ageMs >= 0 && ageMs < FILL_FADE_MS) || quantity <= 0) continue;
      level(order.side, order.price).fills.push({ quantity, fade: 1 - ageMs / FILL_FADE_MS });
    }
  }
  return levels;
}

const stopped = (strategy: Strategy) => isStopped(strategy.mode);

/** The online strategies trading `instrument` (not only reading it), running ones first, by name. */
export function strategiesOn(instrument: string): Strategy[] {
  const t = dataNow();
  return Array.from(state.strategies.values())
    .filter(s => telemetry(s, t).state === "online" && tradedInstruments(s).includes(instrument))
    .sort((a, b) => Number(stopped(a)) - Number(stopped(b)) || f.strategyName(a.strategy_id).localeCompare(f.strategyName(b.strategy_id)));
}
