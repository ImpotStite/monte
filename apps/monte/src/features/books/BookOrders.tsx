// Our orders on one book, each with where it stands: how far behind the
// touch, how much edge against fair value, how much size can sit ahead of it
// at its price, and how long it has rested. Shown under a traded book opened
// to its full width, for working out why an order is not filling.

import { DataTable, type Column, EmptyState } from "../../ds/index.ts";
import { isManual } from "../../lib/orderChecks.ts";
import * as f from "../../lib/format.ts";
import { fairValuesFor, now, state } from "../../lib/store.ts";
import type { Book, Order } from "../../lib/types.ts";

interface Row {
  key: string;
  order: Order;
  side: "bid" | "ask";
  price: number;
  remaining: number;
  /** bps behind the best price on our side; 0 at the touch, negative inside the spread. */
  behind: number | null;
  /** bps of edge against fair value; negative is through it. */
  edge: number | null;
  /** Book size at our price beyond our own: at most this much fills before us. */
  ahead: number | null;
  ageMs: number | null;
}

function rowsFor(orders: Order[], book: Book | undefined, fair: number | null, nowMs: number): Row[] {
  const bestBid = Number(book?.best_bid?.price ?? book?.bids?.[0]?.price);
  const bestAsk = Number(book?.best_ask?.price ?? book?.asks?.[0]?.price);
  const mid = Number(book?.mid) || (Number.isFinite(bestBid) && Number.isFinite(bestAsk) ? (bestBid + bestAsk) / 2 : NaN);
  const bps = (value: number) => (Number.isFinite(value) && mid ? (value / mid) * 1e4 : null);
  // Our remaining size by price and side, to take out of the book's size there.
  const ours = new Map<string, number>();
  for (const order of orders) {
    const key = `${order.side}|${Number(order.price)}`;
    ours.set(key, (ours.get(key) ?? 0) + (Number(order.remaining_quantity ?? order.quantity) || 0));
  }
  return orders.map((order, index): Row => {
    const side: Row["side"] = order.side === "buy" ? "bid" : "ask";
    const price = Number(order.price);
    const remaining = Number(order.remaining_quantity ?? order.quantity) || 0;
    const levels = (side === "bid" ? book?.bids : book?.asks) ?? [];
    const level = levels.find(item => Number(item.price) === price);
    const created = f.nsToMs(order.created_timestamp);
    return {
      key: order.internal_order_id ?? `${side}-${price}-${index}`,
      order,
      side,
      price,
      remaining,
      behind: bps(side === "bid" ? bestBid - price : price - bestAsk),
      edge: fair ? ((side === "bid" ? fair - price : price - fair) / fair) * 1e4 : null,
      ahead: level ? Math.max(0, Number(level.quantity) - (ours.get(`${order.side}|${price}`) ?? 0)) : null,
      ageMs: created != null ? nowMs - created : null,
    };
  }).sort((a, b) => (a.side === b.side ? (a.side === "ask" ? a.price - b.price : b.price - a.price) : a.side === "ask" ? -1 : 1));
}

export function BookOrders({ instrument, strategyId, decimals }: { instrument: string; strategyId: string; decimals: number }) {
  const strategy = state.strategies.get(strategyId);
  const orders = (strategy?.active_orders ?? []).filter(order => order.instrument === instrument);
  const fair = fairValuesFor(instrument, strategyId)[0]?.value ?? null;
  const rows = rowsFor(orders, state.books.get(instrument), fair, now());
  const columns: Column<Row>[] = [
    {
      key: "side", header: "Side",
      render: row => (
        <>
          <span className={row.side === "bid" ? "bid-text" : "ask-text"}>{row.side === "bid" ? "Bid" : "Ask"}</span>
          {/* Placed by hand: the strategy's own actors leave it alone. */}
          {isManual(row.order) ? <span className="book-orders__manual" data-tip="Placed by hand from the price grid">Manual</span> : null}
        </>
      ),
    },
    { key: "price", header: "Price", align: "right", render: row => f.price(row.price, decimals) },
    { key: "remaining", header: "Remaining", align: "right", render: row => f.compact(row.remaining) },
    {
      key: "behind", header: "From touch", align: "right", title: "How far behind the best price on our side, in bps: 0 is at the touch",
      render: row => (row.behind == null ? "—" : Math.abs(row.behind) < 0.05 ? "At touch" : f.bps(row.behind, 1)),
    },
    {
      key: "edge", header: "Edge vs FV", align: "right", title: "Distance from fair value in our favour, in bps; negative is through it",
      render: row => (row.edge == null ? "—" : <span className={row.edge < 0 ? "critical-text" : undefined}>{f.signed(row.edge, 1)}</span>),
    },
    {
      key: "ahead", header: "Ahead, at most", align: "right", title: "Book size at our price besides ours. The venue does not say where in the queue we are, so this is the most that can fill first",
      render: row => (row.ahead == null ? <span className="subtle">off the book</span> : f.compact(row.ahead)),
    },
    { key: "age", header: "Resting", align: "right", render: row => (row.ageMs == null ? "—" : f.duration(row.ageMs)) },
    { key: "status", header: "Status", render: row => <span className="muted">{row.order.status ?? "—"}</span> },
  ];
  return (
    <section className="book-orders" aria-label={`Our orders on ${instrument}`}>
      <h3 className="book-orders__title">Our orders <span className="muted">{orders.length}</span></h3>
      <DataTable
        label={`Our orders on ${instrument}`}
        columns={columns}
        rows={rows}
        rowKey={row => row.key}
        dense
        empty={<EmptyState size="inline" title="No open orders on this book" />}
      />
    </section>
  );
}
