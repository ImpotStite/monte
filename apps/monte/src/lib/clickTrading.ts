// Click trading: orders placed by hand from a ladder's price grid, into the
// strategy that trades the book. Off until armed in Settings and never kept:
// every launch starts disarmed, and it disarms itself after a while unused or
// once the backend refuses controls. Every order goes through a ticket first.

import * as api from "./api.ts";
import { clickTradingBuilt, controlsEnabled } from "./api.ts";
import { feedProblems, isStopped, telemetry } from "./health.ts";
import { isManual, type Draft } from "./orderChecks.ts";
import { ownState, strategiesOn } from "./ownOrders.ts";
import { cue } from "./sounds.ts";
import { contributing, dataLive, now, invalidate, setControlAccess, state, tradedInstruments } from "./store.ts";
import type { Book, ControlRefusal, Order, OrderPayload, Strategy } from "./types.ts";

export { MANUAL_ACTOR, draftProblem, isManual, parseAmount, postOnlyOnly, type Draft } from "./orderChecks.ts";

/** Armed and unused this long, click trading disarms itself. */
export const IDLE_DISARM_MS = 15 * 60_000;

/** A request that got no answer: it may have been placed, so only it may go again. */
export interface Unanswered {
  session?: string;
  strategyId: string;
  request: Extract<OrderPayload, { command: "place_order" }>;
  message: string;
}

export const trading = {
  armed: false,
  /** Last arm, ticket, edit, order or cancel: the idle clock starts from it. */
  lastUseMs: 0,
  /** The size last sent on each market, offered again in its next ticket. */
  sizes: new Map<string, string>(),
  /**
   * By market, the order request that got no answer. Kept here, not in a
   * ticket, so closing the ticket cannot turn a retry into a second order.
   */
  unanswered: new Map<string, Unanswered>(),
  /** Why it last disarmed by itself, shown until it is armed again. */
  disarmedBy: null as string | null,
};

/** The operator is at it: the idle clock starts again. */
export function touch() {
  trading.lastUseMs = Date.now();
}

let idleTimer: number | null = null;

/** Whether click trading can be armed at all, and if not why. */
export function armable(): string | null {
  if (!controlsEnabled) return "This console is read-only: it was started without MONTE_CONTROLS=1";
  if (!clickTradingBuilt) return "Not in this build: it needs MONTE_CLICK_TRADING=1 and a runtime that takes orders";
  if (state.controlsRefused) return refusalText(state.controlsRefused);
  if (!dataLive() || state.access !== "available") return "Waiting for verified control access";
  return null;
}

function refusalText(refusal: ControlRefusal): string {
  return refusal === "token" ? "The backend refuses controls: it wants a control token" : "The backend refuses controls: it runs read-only";
}

/** Arms or disarms; `by` says why it disarmed by itself, for the operator. */
export function setArmed(on: boolean, by: string | null = null) {
  if (on && armable()) return;
  if (trading.armed === on) return;
  trading.armed = on;
  trading.disarmedBy = on ? null : by;
  touch();
  cue(on ? "lock-open" : "lock-closed");
  if (idleTimer != null) window.clearInterval(idleTimer);
  idleTimer = on
    ? window.setInterval(() => {
        const refused = armable();
        if (refused) setArmed(false, refused);
        // Never while a request waits for an answer: its retry needs arming.
        else if (!trading.unanswered.size && Date.now() - trading.lastUseMs > IDLE_DISARM_MS) setArmed(false, "15 minutes unused");
      }, 5_000)
    : null;
  invalidate("trading");
}

/**
 * The strategy an order on `instrument` goes into: the card's own, or the only
 * one trading the book. Two trading it and none picked: none, until one is.
 */
export function tradeTarget(instrument: string, strategyId?: string): Strategy | undefined {
  if (strategyId) return state.strategies.get(strategyId);
  const on = strategiesOn(instrument);
  return on.length === 1 ? on[0] : undefined;
}

/** Why no order can be sent to `strategy` on `instrument` now, or null when one can. */
export function tradeBlock(instrument: string, strategy: Strategy | undefined, book: Book | undefined): string | null {
  if (!trading.armed) return "Click trading is off: arm it in Settings";
  if (!strategy) return "Pick the strategy the order goes to";
  if (!tradedInstruments(strategy).includes(instrument)) return "The strategy does not trade this book";
  if (isStopped(strategy.mode)) return "The strategy is stopped: it takes no orders";
  if (telemetry(strategy, now()).state !== "online") return "The strategy's status is not current";
  if (!dataLive() || state.access !== "available") return "Waiting for current data and verified controls";
  if (!book || book.valid === false) return "The book is not valid: crossed, gapped or stale";
  const feed = strategy.feeds?.find(f => f.instrument === instrument);
  if (feed && feed.valid === false) return "The strategy's feed for this book is not valid";
  // The viewer's own feed knows more than the book: no orders on prices that
  // may not be the venue's.
  const seen = state.feeds.get(instrument);
  const problems = seen ? feedProblems(seen) : [];
  if (problems.length) return `Feed ${problems.join(", ")}: these prices may not be the venue's`;
  return null;
}

export interface Sent {
  ok: boolean;
  /** No answer came: it may have been placed. Send again with the same request. */
  unknown: boolean;
  message: string;
}

function requestId(): string {
  return crypto.randomUUID();
}

async function send(strategyId: string, payload: OrderPayload): Promise<Sent> {
  touch();
  try {
    const result = await api.sendControl(strategyId, payload);
    if (result.refused) {
      setControlAccess(result.refused);
      setArmed(false, refusalText(result.refused));
    }
    return { ok: result.accepted, unknown: result.unknown, message: result.message };
  } catch (error) {
    return { ok: false, unknown: true, message: (error as Error).message || "the request did not go out" };
  }
}

/** A new request to place `draft`: keep it to send again after no answer. */
export function placeRequest(instrument: string, draft: Draft): Unanswered["request"] {
  return { command: "place_order", request_id: requestId(), instrument, side: draft.side, price: draft.price, quantity: draft.quantity, post_only: draft.postOnly };
}

/**
 * Sends an order request. With no answer it is kept as the market's
 * unanswered request; any answer, yes or no, settles it.
 */
export async function place(strategyId: string, request: Unanswered["request"]): Promise<Sent> {
  const strategy = state.strategies.get(strategyId);
  const session = strategy?.session_id;
  const prior = trading.unanswered.get(request.instrument);
  if (prior && (prior.request !== request || prior.strategyId !== strategyId || prior.session !== session)) {
    return { ok: false, unknown: true, message: "The original session changed. Check the log before placing another order." };
  }
  const block = tradeBlock(request.instrument, strategy, state.books.get(request.instrument));
  if (block) return { ok: false, unknown: !!prior, message: block };
  const sent = await send(strategyId, request);
  cue(sent.ok ? "tonal-on" : "tonal-off");
  if (sent.unknown) trading.unanswered.set(request.instrument, { strategyId, session, request, message: sent.message });
  else trading.unanswered.delete(request.instrument);
  if (sent.ok) trading.sizes.set(request.instrument, String(request.quantity));
  invalidate("trading");
  return sent;
}

/** The operator saw the unanswered order on the book (or not) and lets it go. */
export function forgetUnanswered(instrument: string) {
  trading.unanswered.delete(instrument);
  invalidate("trading");
}

/** Cancelling only lowers risk: allowed armed or not, as long as controls are. */
export function cancelOrder(strategyId: string, internalOrderId: string): Promise<Sent> {
  return send(strategyId, { command: "cancel_order", request_id: requestId(), internal_order_id: internalOrderId });
}

export function cancelManualOrders(strategyId: string, instrument: string): Promise<Sent> {
  return send(strategyId, { command: "cancel_manual_orders", request_id: requestId(), instrument });
}

/** A manual order and the strategy it lives in, which is where its cancel goes. */
export interface ManualOrder {
  order: Order;
  strategyId: string;
}

/**
 * Manual orders on `instrument` in the card's strategy, or in every strategy
 * when the card shows them all: never hidden for want of a single target.
 */
export function manualOrders(instrument: string, strategyId?: string): ManualOrder[] {
  return contributing(strategyId).flatMap(strategy =>
    (strategy.active_orders ?? [])
      .filter(order => order.instrument === instrument && isManual(order))
      .map(order => ({ order, strategyId: strategy.strategy_id })));
}

/** Still on the book and not already leaving it: what a cancel can act on. */
export function cancellable(manual: ManualOrder[]): ManualOrder[] {
  return manual.filter(({ order }) => order.internal_order_id && ownState(order.status) !== "canceling");
}
