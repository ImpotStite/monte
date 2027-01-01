// What a ladder row says besides the book: our orders at the price, by state,
// and the market's recent trades there. Shared by the level list and the
// price grid.

import type { CSSProperties, ReactNode } from "react";
import { cx } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { OWN_STATES, type OwnLevel, type OwnState } from "../../lib/ownOrders.ts";
import type { Book } from "../../lib/types.ts";

/** Matches the backend: a price shows its trades this long after the last one. */
export const TRADE_FADE_MS = 3000;

export interface TradeMarkData {
  side: "buy" | "sell";
  quantity: number;
  count: number;
  /** 1 just traded, 0 about to fade out. */
  fade: number;
}

export const vars = (values: Record<string, string | number>) => values as CSSProperties;

function fading(trade: { side?: unknown; quantity?: unknown; count?: unknown; last_trade_unix_ms?: unknown }, nowMs: number): TradeMarkData | null {
  const age = Math.max(0, nowMs - Number(trade.last_trade_unix_ms));
  const quantity = Number(trade.quantity);
  const side = String(trade.side ?? "").toLowerCase();
  if (!Number.isFinite(age) || age >= TRADE_FADE_MS || !(quantity > 0) || (side !== "buy" && side !== "sell")) return null;
  return { side, quantity, count: Number(trade.count) || 0, fade: 1 - age / TRADE_FADE_MS };
}

/**
 * The backend's trade totals still showing, by price. A trade's side is its
 * aggressor's; should a price carry both, the latest wins, as on the backend.
 */
export function tradesByPrice(book: Book | undefined, nowMs: number): Map<number, TradeMarkData & { price: number }> {
  const out = new Map<number, TradeMarkData & { price: number }>();
  for (const trade of book?.trades ?? []) {
    const mark = fading(trade, nowMs);
    const price = Number(trade.price);
    if (!mark || !Number.isFinite(price)) continue;
    const current = out.get(price);
    if (!current || (current.side !== mark.side && mark.fade > current.fade)) out.set(price, { ...mark, price });
    else if (current.side === mark.side) {
      out.set(price, { ...current, quantity: current.quantity + mark.quantity, count: current.count + mark.count, fade: Math.max(current.fade, mark.fade) });
    }
  }
  return out;
}

/** The backend's total of the trades inside the spread, while it shows. */
export function spreadTrades(book: Book | undefined, nowMs: number): TradeMarkData | null {
  return book?.spread_trades ? fading(book.spread_trades, nowMs) : null;
}

/** Several marks in one row (a grouped price grid): one total per side, the fresher first. */
export function mergeTrades(marks: TradeMarkData[]): TradeMarkData | null {
  if (!marks.length) return null;
  const latest = marks.reduce((a, b) => (b.fade > a.fade ? b : a));
  const same = marks.filter(mark => mark.side === latest.side);
  return {
    side: latest.side,
    quantity: same.reduce((sum, mark) => sum + mark.quantity, 0),
    count: same.reduce((sum, mark) => sum + mark.count, 0),
    fade: latest.fade,
  };
}

export function TradeMark({ trade, title }: { trade?: TradeMarkData | null; title?: string }) {
  if (!trade) return <span className="ladder__trade" />;
  const what = `${trade.count || "?"} ${trade.side}${trade.count === 1 ? "" : "s"}`;
  return (
    <span className="ladder__trade">
      <span className={cx("trade", `trade--${trade.side}`)} style={vars({ "--fade": trade.fade.toFixed(2) })} data-tip={title ? `${title}: ${what}` : what}>
        {/* The side as a shape too: up for a buy, down for a sell. */}
        <span className="trade__glyph" aria-hidden="true">{trade.side === "buy" ? "▴" : "▾"}</span>
        <span className="sr-only">{what}: </span>
        {f.compact(trade.quantity)}
      </span>
    </span>
  );
}

const STATE_TIP: Record<OwnState, string> = {
  submitted: "Sent, not yet acknowledged",
  resting: "Resting",
  canceling: "Cancel sent, not yet acknowledged",
};

/** Combines the levels of several prices (a grouped grid row) into one. */
export function mergeOwn(levels: OwnLevel[]): OwnLevel | null {
  if (!levels.length) return null;
  if (levels.length === 1) return levels[0];
  const bucket = () => ({ remaining: 0, filled: 0, count: 0 });
  const out: OwnLevel = { ...levels[0], states: { submitted: bucket(), resting: bucket(), canceling: bucket() }, remaining: 0, count: 0, fills: [] };
  for (const level of levels) {
    for (const state of OWN_STATES) {
      out.states[state].remaining += level.states[state].remaining;
      out.states[state].filled += level.states[state].filled;
      out.states[state].count += level.states[state].count;
    }
    out.remaining += level.remaining;
    out.count += level.count;
    out.fills.push(...level.fills);
  }
  return out;
}

/** Chips a row's Ours cell shows; past this the rest fold into "+N". */
const OWN_CHIPS = 2;

interface Chip { key: string; tip: string; node: ReactNode }

/**
 * Our orders at a price: per state, what remains and (after a slash) what
 * already filled; a pending cancel is boxed "C". An order that filled
 * completely shows its quantity fading where it filled.
 */
function chipsOf(level: OwnLevel | null): Chip[] {
  if (!level) return [];
  const side = level.side === "buy" ? "Buy" : "Sell";
  const chips: Chip[] = OWN_STATES.filter(state => level.states[state].count > 0).map(state => {
    const bucket = level.states[state];
    const orders = `${bucket.count} ${f.plural(bucket.count, "order")}`;
    const tip = `${side} · ${STATE_TIP[state]} · ${orders}: ${f.compact(bucket.remaining)} remaining${bucket.filled > 0 ? `, ${f.compact(bucket.filled)} filled` : ""}`;
    return {
      key: `${level.side}|${state}`,
      tip,
      node: (
        <span key={`${level.side}|${state}`} className={cx("own", `own--${level.side}`, `own--${state}`)} data-tip={tip}>
          {state === "canceling" ? <span className="own__cancel" aria-label="Pending cancel">C</span> : null}
          {f.compact(bucket.remaining)}
          {bucket.filled > 0 ? <span className="own__filled">/ {f.compact(bucket.filled)}</span> : null}
        </span>
      ),
    };
  });
  level.fills.forEach((fill, i) => {
    const tip = `${side} · filled completely: ${f.compact(fill.quantity)}`;
    chips.push({
      key: `${level.side}|f${i}`,
      tip,
      node: (
        <span key={`${level.side}|f${i}`} className="own own--done" style={vars({ "--fade": fill.fade.toFixed(2) })} data-tip={tip}>
          0<span className="own__filled">/ {f.compact(fill.quantity)}</span>
        </span>
      ),
    });
  });
  return chips;
}

/**
 * Our orders on a row, one stack per side: a row can hold both (a grouped
 * row, or the folded spread with a bid and an ask not yet acknowledged), and
 * merged they would read as one number in one side's colour. Past two chips
 * the rest fold into "+N", whose tip lists them, so the column never spills
 * into the price beside it.
 */
export function OwnStacks({ levels }: { levels: OwnLevel[] }) {
  if (!levels.length) return null;
  const chips = [
    ...chipsOf(mergeOwn(levels.filter(level => level.side === "buy"))),
    ...chipsOf(mergeOwn(levels.filter(level => level.side !== "buy"))),
  ];
  if (chips.length <= OWN_CHIPS) return <>{chips.map(chip => chip.node)}</>;
  const shown = chips.slice(0, OWN_CHIPS - 1);
  const rest = chips.slice(OWN_CHIPS - 1);
  return (
    <>
      {shown.map(chip => chip.node)}
      <span className="own own--more" data-tip={rest.map(chip => chip.tip).join("\n")}>
        +{rest.length}<span className="sr-only">: {rest.map(chip => chip.tip).join("; ")}</span>
      </span>
    </>
  );
}

/** The mid can fall half a tick between prices: one decimal more, without a trailing zero. */
export function midText(mid: unknown, decimals: number): string {
  return f.price(mid, decimals + 1).replace(/(\.\d*?)0$/, "$1").replace(/\.$/, "");
}
