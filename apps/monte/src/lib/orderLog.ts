// The fills and orders in a strategy's log, to be listed: what happened, on
// which side, how much, where.

import type { LogLine } from "./types.ts";

export interface OrderEvent {
  key: string;
  action: "Filled" | "Placed" | "Moved" | "Cancelled" | "Expired" | "Rejected";
  instrument: string | null;
  side: "buy" | "sell";
  quantity: number;
  price: number;
  atMs: number;
}

const ACTION: Record<string, OrderEvent["action"]> = {
  fill: "Filled", ack: "Placed", modify_ack: "Moved", cancel_ack: "Cancelled", expired: "Expired",
  reject: "Rejected", modify_reject: "Rejected", cancel_reject: "Rejected",
};

/** Null for a line that is not about an order, or whose order the strategy no longer knew. */
export function orderEvent(line: LogLine): OrderEvent | null {
  const action = ACTION[line.kind ?? ""];
  if (!action || !line.side || line.price == null || line.quantity == null) return null;
  return {
    key: String(line.id ?? `${line.timestamp_ns}|${line.text}`),
    action,
    instrument: line.instrument ?? null,
    side: line.side,
    quantity: line.quantity,
    price: line.price,
    atMs: Number(line.timestamp_ns) / 1e6,
  };
}

/** The latest `count` fills, or everything else that happened to orders, newest first. */
export function latest(lines: readonly LogLine[], what: "fills" | "orders", count: number): OrderEvent[] {
  const events: OrderEvent[] = [];
  for (let i = lines.length - 1; i >= 0 && events.length < count; i--) {
    if ((lines[i].kind === "fill") !== (what === "fills")) continue;
    const event = orderEvent(lines[i]);
    if (event) events.push(event);
  }
  return events;
}
