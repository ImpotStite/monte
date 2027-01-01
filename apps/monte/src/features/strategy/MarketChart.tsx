// A traded market over the last minutes: best bid and ask, the strategy's
// fair value, its orders and its fills where they happened. Answers "where
// did we buy and sell against the price?", which the books (only now) cannot.
//
// Prices are steps: a value holds from the moment it was seen until the next
// one replaces it, so the line moves only flat and straight up or down.

import type { ReactNode } from "react";
import { Button, Card, CardHeader, Legend, Segmented } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { MARKET_WINDOWS, now, setPref, state, useTopics } from "../../lib/store.ts";
import type { Strategy } from "../../lib/types.ts";
import { parseMarket, venueName } from "../../lib/market.ts";
import { MarketCanvas } from "../books/MarketCanvas.tsx";
import { bookDecimals } from "../books/Ladder.tsx";

export function MarketChart({ strategy, instrument, picker }: { strategy: Strategy; instrument: string; picker?: ReactNode }) {
  useTopics("books", "tick", "prefs");
  const entry = state.market.get(instrument);
  const decimals = bookDecimals(state.books.get(instrument), entry?.tick);
  const market = parseMarket(instrument);
  const orders = state.prefs.marketOrders;

  return (
    <Card flush>
      <CardHeader
        title="Price chart"
        subtitle={`${market.pair || instrument} · ${venueName(market.venue)}`}
        actions={
          <>
            {picker}
            <Segmented label="Chart window" value={state.prefs.marketWindow} onChange={value => setPref("marketWindow", value)} options={MARKET_WINDOWS.map(w => ({ ...w, title: `The last ${w.label.replace("m", " min")}` }))} />
            <Button
              size="sm"
              variant={orders ? "secondary" : "ghost"}
              icon="orders"
              aria-pressed={orders}
              data-tip="Our orders' lifetimes on the chart"
              onClick={() => setPref("marketOrders", !orders)}
            >
              Orders
            </Button>
          </>
        }
      />
      <div className="market-chart">
        <MarketCanvas
          className="market-canvas market-canvas--chart"
          label={`${instrument}: best bid and ask, this strategy's fair value${orders ? ", orders" : ""} and fills over time`}
          entry={entry}
          strategies={[strategy.strategy_id]}
          windowMs={state.prefs.marketWindow}
          nowMs={now()}
          showOrders={orders}
          layout={{ kind: "free" }}
          format={value => f.price(value, decimals)}
        />
        <Legend
          items={[
            { label: "Best ask", color: "var(--color-ask)" },
            { label: "Best bid", color: "var(--color-bid)" },
            { label: "Fair value", color: "var(--chart-neutral)", kind: "dashed" },
            { label: "Our buys ▲", color: "var(--color-bid)", kind: "box" },
            { label: "Our sells ▼", color: "var(--color-ask)", kind: "box" },
          ]}
        />
      </div>
    </Card>
  );
}
