import { Card, CardHeader, DataTable, EmptyState, Tag, type Column } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { botAgeMs, state } from "../../lib/store.ts";
import type { Actor, Order, Strategy } from "../../lib/types.ts";
import type { ReactNode } from "react";
import { MarketName } from "../assets/MarketIdentity.tsx";
import { useSortable } from "../../app/sortable.tsx";
import { FundsCard } from "./Funds.tsx";

const ORDER_CARDS = ["open", "fills", "actors", "funds"];
const ORDER_LABEL: Record<string, string> = { open: "Open orders", fills: "Recent fills", actors: "Actors", funds: "Funds" };

const side = (order: Order) => <Tag tone={order.side === "buy" ? "bid" : "ask"}>{order.side === "buy" ? "Buy" : "Sell"}</Tag>;

// The bot's order states (`order_status_text`).
const STATUS_TONE: Record<string, "neutral" | "accent" | "warning" | "ok"> = {
  resting: "accent", pending_submit: "neutral", pending_fill: "ok",
  pending_cancel: "warning", pending_submit_and_cancel: "warning",
};

const openColumns = (strategy: Strategy): Column<Order>[] => [
  { key: "side", header: "Side", render: side },
  { key: "instrument", header: "Instrument", render: o => <MarketName instrument={o.instrument} size="sm" /> },
  { key: "price", header: "Price", align: "right", render: o => f.price(o.price) },
  { key: "remaining", header: "Remaining", align: "right", render: o => <>{f.quantity(o.remaining_quantity)}<span className="subtle"> / {f.quantity(o.quantity)}</span></> },
  { key: "status", header: "Status", render: o => <Tag tone={STATUS_TONE[o.status ?? ""] ?? "neutral"}>{String(o.status ?? "").replace(/_/g, " ")}</Tag> },
  { key: "actor", header: "Actor", render: o => <span className="muted">{o.actor_id}</span> },
  { key: "tif", header: "TIF", render: o => <span className="muted">{String(o.time_in_force ?? "").replace(/_/g, " ")}</span> },
  { key: "age", header: "Age", align: "right", render: o => <span className="muted">{f.age(botAgeMs(strategy, o.created_timestamp))}</span> },
];

const fillColumns: Column<Order>[] = [
  { key: "side", header: "Side", render: side },
  { key: "instrument", header: "Instrument", render: o => <MarketName instrument={o.instrument} size="sm" /> },
  { key: "price", header: "Price", align: "right", render: o => f.price(o.price) },
  { key: "filled", header: "Filled", align: "right", render: o => f.quantity(o.filled_quantity) },
  { key: "fee", header: "Fee", align: "right", render: o => <span className="muted">{f.fixed(o.fee_quote, 4)}</span> },
  { key: "actor", header: "Actor", render: o => <span className="muted">{o.actor_id}</span> },
  { key: "time", header: "Time (UTC)", align: "right", render: o => <span className="muted">{f.clock(Number(o.updated_timestamp) / 1e6)}</span> },
];

const actorColumns: Column<Actor>[] = [
  // Its id begins with its type; under it, how it values the instrument.
  {
    key: "valued",
    header: "Actor",
    render: a => <span className="actor-cell"><span>{a.actor_id}</span>{a.valuation ? <span className="actor-cell__valuation" data-tip={a.valuation}>{a.valuation}</span> : null}</span>,
  },
  { key: "instrument", header: "Instrument", render: a => (a.instrument ? <MarketName instrument={a.instrument} size="sm" /> : null) },
  { key: "fv", header: "Fair value", align: "right", render: a => (a.fair_value_is_valid ? f.price(a.fair_value_number ?? a.fair_value) : <span className="warning-text">invalid</span>) },
];

export function OrdersTab({ strategy }: { strategy: Strategy }) {
  const active = (strategy.active_orders ?? []).slice().sort((a, b) =>
    (a.side === b.side ? 0 : a.side === "sell" ? -1 : 1) || Number(b.price) - Number(a.price));
  // What this console saw fill, partial fills included; the bot itself only lists the last few seconds.
  const filled = (state.fillTape.get(strategy.strategy_id) ?? []).slice().reverse();
  const orderKey = (o: Order) => o.internal_order_id || `${o.side}|${o.instrument}|${o.price}|${o.created_timestamp}|${o.actor_id}`;
  const sortable = useSortable("orders", ORDER_CARDS, { label: id => ORDER_LABEL[id], swap: true });
  const cards: Record<string, ReactNode> = {
    open: (
      <Card flush>
        <CardHeader title="Open orders" subtitle={String(active.length)} reorder={sortable.reorder("open")} />
        <DataTable label="Open orders" dense height={40 + 6 * 40} scope={strategy.strategy_id} columns={openColumns(strategy)} rows={active} rowKey={orderKey} empty={<EmptyState title="No open orders" />} />
      </Card>
    ),
    fills: (
      <Card flush>
        <CardHeader title="Recent fills" subtitle={filled.length ? `Last ${filled.length} seen by this console` : "Since this console opened"} reorder={sortable.reorder("fills")} />
        <DataTable label="Recent fills" dense height={40 + 8 * 40} scope={strategy.strategy_id} columns={fillColumns} rows={filled} rowKey={o => `${orderKey(o)}|${o.updated_timestamp}|${o.filled_quantity}`} empty={<EmptyState title="No fills since this console opened" />} />
      </Card>
    ),
    actors: (
      <Card flush>
        <CardHeader title="Actors" subtitle="Where each actor values its instrument" reorder={sortable.reorder("actors")} />
        <DataTable label="Actors" columns={actorColumns} rows={strategy.actors ?? []} rowKey={a => a.actor_id} empty={<EmptyState title="No actors reported" />} />
      </Card>
    ),
    funds: (
      <Card flush>
        <CardHeader title="Funds" subtitle="Deposit value, gas and balances per wallet" reorder={sortable.reorder("funds")} />
        <FundsCard strategy={strategy} />
      </Card>
    ),
  };
  // Slots: two full width, then two side by side. A card dropped on another
  // trades places with it and takes that slot's width.
  return (
    <div ref={sortable.container} className="orders card-slots">
      {sortable.order.map((id, index) => <div key={id} {...sortable.slot((index === 2 || index === 3) && "card-slots__half")}>{cards[id]}</div>)}
      {sortable.live}
    </div>
  );
}
