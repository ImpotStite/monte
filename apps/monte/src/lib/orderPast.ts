// What a strategy's log says its orders did, as the stretches and fills a
// price chart draws: it reaches minutes further back than the moment the
// console started watching. The log has no market prices, only our orders.

import type { LogLine } from "./types.ts";
import type { FillEvent, OrderSpan } from "./marketHistory.ts";

type PastSpan = OrderSpan & { instrument: string };

export interface OrderPast {
  /** Oldest first. The ones still open at the end of the log have no `end`. */
  spans: PastSpan[];
  fills: (FillEvent & { instrument: string })[];
}

/**
 * Follows each order of the current run through its lines. `market` is where
 * a line that does not name its market belongs; with null such a line is left
 * out rather than guessed. `timeOf` puts the bot's nanoseconds on the chart's
 * clock.
 */
export function orderPast(
  strategy: string,
  lines: readonly LogLine[],
  market: string | null,
  timeOf: (timestampNs: unknown) => number,
): OrderPast {
  const past: OrderPast = { spans: [], fills: [] };
  /** What is left to fill of each order, and the stretch it is resting in. */
  const orders = new Map<string, { left: number | null; span: PastSpan | null }>();
  /** The orders resting per actor and side: a changed price is a new order in the place of one of them. */
  const resting = new Map<string, Set<string>>();
  const run = lines.findLastIndex(line => line.new_session);
  for (let i = run + 1; i < lines.length; i++) {
    const line = lines[i];
    const id = line.internal_order_id;
    const instrument = line.instrument ?? market;
    if (!id || !instrument) continue;
    const t = timeOf(line.timestamp_ns);
    if (!Number.isFinite(t)) continue;
    const { side, price, quantity } = line;
    const known = side != null && price != null && quantity != null;
    const order = orders.get(id);
    const place = `${instrument}|${id.slice(0, id.lastIndexOf("|") + 1) || side}`;
    const beside = resting.get(place) ?? new Set<string>();
    resting.set(place, beside);
    const end = (outcome: OrderSpan["outcome"], which = id) => {
      const span = orders.get(which)?.span;
      if (span) Object.assign(span, { end: t, outcome });
      beside.delete(which);
    };
    // Which order was replaced. A line that does not say leaves it known only
    // when one alone was resting there; with more, their ends stay unknown.
    const replaced = line.replaces_order_id ?? (beside.size === 1 ? [...beside][0] : null);
    switch (line.kind) {
      case "submit":
        if (known) orders.set(id, { left: quantity, span: null });
        break;
      case "ack":
      case "modify_ack": {
        if (!known) break;
        if (line.kind === "modify_ack" && replaced != null) end("moved", replaced);
        const span: PastSpan = { id, strategy, instrument, side, price, remaining: quantity, filled: 0, start: t, end: null, outcome: "active" };
        past.spans.push(span);
        // An immediate order can fill before it is confirmed: keep what that left.
        orders.set(id, { left: order?.left ?? quantity, span });
        beside.add(id);
        break;
      }
      case "fill": {
        if (!known) break;
        const left = order?.left == null ? 0 : order.left - quantity;
        const partial = left > quantity * 1e-6;
        past.fills.push({ t, strategy, instrument, side, price, quantity, orderId: id, partial });
        if (order && partial) order.left = left;
        else {
          end("filled");
          orders.delete(id);
        }
        break;
      }
      case "cancel_ack":
      case "expired":
        end("canceled");
        orders.delete(id);
        break;
      case "reject":
        orders.delete(id);
        break;
      case "modify_reject":
        // The order it would have replaced may be gone or still resting: do not take it for the next one's.
        if (line.replaces_order_id == null && replaced != null) beside.delete(replaced);
        break;
    }
  }
  return past;
}
