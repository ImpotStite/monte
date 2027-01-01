# LiveViewer

LiveViewer is Monte's real-time observability dashboard and operator console. It
displays live order books (**ladders**), monitors every live strategy's health,
positions, PnL, and order logs from NATS, and sends operator controls back to
strategy processes.

> **New to trading terminology?** Terms like *bid/ask*, *spread*, *bps*, *fair
> value*, *position*, *spot vs. perpetual*, and *markout* are explained with
> concrete examples in the [Trading & Market-Making Primer](../../trading-primer.md)
> and [Glossary](../../glossary.md).

Key operational notes:

- **Not read-only by default — bind to `127.0.0.1:8787` only.** There is no
  built-in login, so reach it via an SSH tunnel or authenticating proxy; pass
  `--read-only` whenever a viewer must not send controls (such as local UI
  development against production NATS).
- **Controls strategies over NATS:** operators can switch strategy modes, adjust
  drawdown limits (loss circuit breakers), and reset the high-water mark from
  the UI.
- **Subscribes lazily per open ladder:** the viewer only subscribes to book data
  for instruments that have an open ladder in at least one browser tab, and
  displays each book once a fresh snapshot arrives.
- **Keeps only live in-memory state** (the last 2,000 log lines per strategy and
  recent chart history); the strategy log file on disk is the complete record.
- **Offline strategies stay listed** under the strategy table's **All** view
  (as Stale, then Offline); the default **Online** view hides them.

Changing the viewer or its UI: [LiveViewer Development](development.md). The
live stream itself (transport, subjects, envelope):
[Live Deployment Design](../../architecture/live-deployment-design.md#envelope).
Try it in your browser without a backend: [Interactive LiveViewer Demo](/demo/live-viewer/).

![LiveViewer showing ladder-aligned live price charts, resting order lifetimes, fill arrows, and multi-venue order-book ladders across Hyperliquid, Lighter, KURU2, Binance, Bybit, Coinbase, and OKX](../../assets/live-viewer.jpg)

The screen has three main areas:

1. **Strategy Table (top):** one row per live strategy process, with health,
   PnL, positions, markouts, mode controls, and toggles for **Chart**, **Risk**,
   **Log**, and **Ladder**.
2. **Market Ladders & Price Charts (main area):** real-time order books and
   optional price charts for the instruments you choose to open.
3. **Strategy Log (side panel):** a live stream of order submits, cancels,
   fills, and errors for the selected strategy.

## Contents

- [Run Locally](#run-locally)
- [Run On A Host](#run-on-a-host)
- [Common Operator Tasks](#common-operator-tasks)
- [Strategy Table](#strategy-table)
- [Market Ladders](#market-ladders)
- [Order Fills On The Ladder](#order-fills-on-the-ladder)
- [Market Trades On The Ladder](#market-trades-on-the-ladder)
- [How It Works](#how-it-works)
- [Options](#options)

## Run Locally

```sh
cargo run -p monte-live-viewer --bin live_viewer -- \
  --nats-url nats://127.0.0.1:4222 \
  --subject 'md.*.*.*' \
  --bind 127.0.0.1:8787
```

Then open `http://127.0.0.1:8787/`.

## Run On A Host

- Managed host: set `viewer_service.enabled` in the deployment config and
  install the generated `monte-live-viewer.service`. See
  [Deployment](../../operations/deployment.md#liveviewer).
- Manual run on the same host as NATS and the recorders:

  ```sh
  cargo run -p monte-live-viewer --bin live_viewer -- \
    --nats-url nats://127.0.0.1:4222 \
    --subject 'md.*.*.*' \
    --bind 127.0.0.1:8787
  ```

  Put an authenticating reverse proxy in front of the HTTP port before
  exposing it outside the host, and pass the proxy's origin with
  `--allowed-origin` so non-loopback `Host` and `Origin` headers are accepted.
- Backend changes, such as new strategy status fields or the `instruments`
  `/events` parameter, need the strategy processes and viewer backend rebuilt and
  restarted, then open tabs refreshed. A browser refresh alone is not enough.

## Common Operator Tasks

If you are opening LiveViewer for the first time, these four checks cover most
day-to-day operations:

- **Is my strategy healthy and trading?** Check the **Strategy Table**: telemetry
  should be **Online**, the mode should be `Normal` (not `Stopped`), and the
  **Errors** count should be zero.
- **Is it making money or getting picked off?** Check **PnL**, click **Chart**
  to plot PnL over time, and look at **MO fill** through **MO 256s** (positive
  markouts mean fills are profitable after the market moves; negative markouts
  mean faster traders are picking off stale quotes).
- **How do I pause or stop it safely?** Use the row's **mode control** to switch
  to `Stopped` (cancels open orders and sends no new ones) or `ReducePosition`
  (only trades to unwind inventory back to zero). Open **Risk** to inspect or
  adjust the drawdown circuit breaker.
- **Why did an order fail?** Click **Log** on that strategy's row and filter to
  **Errors only** to see venue rejects and decoded on-chain revert reasons.

## Strategy Table

The strategy table sits above the market ladders, with the selected log
beside the ladders.

- Click **Strategies** to collapse or expand it. It starts expanded;
  `?strategies=collapsed` keeps it collapsed.
- One row per strategy that has published `strategy_status`: telemetry
  freshness, PnL (profit and loss in quote currency), position per instrument
  (net base-asset inventory: `+` long, `-` short, `0` flat), fair value (the
  strategy's internal price estimate), open orders, submits, cancels, markouts,
  a mode control, and **Chart**, **Risk**, and **Ladder** toggles.
- A strategy publishing fresh telemetry shows as **Online**; one that stops
  stays listed as **Stale**, then **Offline**.
- A view toggle picks the rows: **All**, **Online** (the default: online
  telemetry only), or **Running** (online and not in `Stopped` mode — i.e.,
  actively trading or reducing position). A searchable **Instrument** menu
  narrows them further, with Select All, Deselect All, and Only as in the
  market picker; **Reset** restores both. Both are kept in the URL, as `strats`
  (left out for **Online**) and repeated `instrument` parameters.

### Δ Mid bps

**Δ Mid bps** shows how far the strategy's estimated **fair value** differs from
the current market **midpoint** (`(Best Bid + Best Ask) / 2`), expressed in
**basis points** (`1 bps = 0.01% = 0.0001`). Positive values mean the strategy
thinks the asset is worth more than the market midpoint; large persistent
offsets usually mean either a strong directional signal or a stale feed.

Specifically, the column shows a browser-local exponential moving average (EMA)
with a 10-second half-life of:

```text
(actor fair value - instrument midpoint) / instrument midpoint * 10,000
```

- It updates on received snapshots using elapsed time and starts at the first
  valid sample. Equal displayed results for actors on the same instrument share
  a line; hover to see the instrument and actor names.
- The browser needs the instrument's ladder open to receive its book. A dash
  means no valid midpoint or current actor data is available. Invalid data,
  stale strategy telemetry, and strategy restarts reset the affected EMA;
  refreshing the page resets all EMAs.

### Sorting

- Click a column header to sort by it; click again to reverse.
- Rows with no value in that column, such as an invalid fair value, sort last
  either way.
- Positions compare instrument by instrument in the column's order, since
  different instruments trade in different base units.
- The sort is kept in the `sort` URL parameter, for example `?sort=-pnl` for
  PnL descending. The actor table under **Risk** sorts the same way, but its
  order is not kept in the URL.

### Markouts

**Markout** answers a simple question about fill quality: *after one of our
orders executed, did the market price move in our favor or against us?*

For example, suppose a strategy buys 100 units at `$1.00`:

- If the market price 4 seconds later is `$1.02`, the 4-second markout is
  `+100 × ($1.02 − $1.00) = +$2.00` (a good fill).
- If the market price 4 seconds later is `$0.98`, the 4-second markout is
  `+100 × ($0.98 − $1.00) = −$2.00` (we got picked off by a faster move —
  *adverse selection*).

In the strategy table:

- **MO fill** marks each fill immediately against the market price in effect
  when the strategy process applied it: how much edge we captured (or gave up)
  at the moment of execution, before the market moved.
- **MO 1s** through **MO 256s** are cumulative markouts at 1, 2, 4, 8, 16, 32,
  64, 128, and 256 seconds after each fill, summed since the strategy process
  started:
  `signed quantity × (mark − fill price)` in the quote currency, **net of fees**.
- A fill counts toward a horizon only once that much time has passed, so a fill
  3 seconds old is included in **MO 1s** and **MO 2s** but not yet in **MO 4s**.

#### Markout Scoring Details

- **What fills are marked to:** the strategy's PnL mark. That is its
  `pnl_mark_signal`, or when unset, each traded instrument's own `Microprice`
  (a size-weighted midpoint) with `exclude_own_orders: true`. The **Chart**
  panel names the Signal beside the markout chart. Only compare markouts that
  use the same mark. See
  [Fill Edge vs. Markouts](../post-trade-analysis.md#fill-edge-vs-markouts)
  for how the choice changes the numbers.
- **Scoring timer and outages:** a timer scores pending fills every 100 ms on
  the wall clock, running only when no market-data packet is waiting so packets
  never pay for scoring and a quiet feed does not hold it up. Each fill is
  marked at the first timer tick at or after its horizon (at most one tick
  late). **MO fill** looks up the mark immediately when recording the fill
  rather than waiting for the timer. If the mark is invalid, the fill waits up
  to a quarter of its horizon; past that, the fill is skipped at that horizon
  rather than being marked after an outage (which would mix outage drift into a
  short-horizon column). Consequently, a column may contain fewer fills after an
  outage, and a fill can appear in **MO 16s** without appearing in **MO 1s**.
  Fills queue per instrument, so one invalid mark never affects other
  instruments. Totals are rounded to two decimals before publishing.
- **Fees and legacy builds:** the strategy process publishes each horizon's
  pre-fee markout (`markout_quote`) and the fees of the fills in it
  (`fee_quote`) as reported by the venue, so a maker rebate is negative and adds
  to the markout. A horizon includes a fill's fee only when it marks that fill,
  keeping fees aligned with the counted fills. Gas is not included in either.
  Older strategy builds without `fee_quote` show markouts before fees, and
  builds predating **MO fill** or **MO 32s** through **MO 256s** leave those
  columns blank.

### Charts

**Chart** opens a panel above the ladders plotting the strategy's PnL and its
cumulative markout at each horizon over the current run. Press it again, or
**Close**, to close it; the open chart is kept in the `chart` URL parameter.

- The history lives in the viewer server: it keeps one point per 5 seconds of
  each strategy's status and starts over when the strategy restarts (a new
  session). The page appends live statuses as they arrive.
- A run of any length fits in at most 5,000 points: past that, every other point
  is dropped and the sampling interval doubles (`5s`, `10s`, `20s`, …), so a
  day-long run is at 20s resolution. Brief dips shorter than the interval are
  not shown.
- History begins when the viewer server first sees the run, so a viewer restart
  loses the earlier part of an ongoing run. The strategy process keeps no chart
  history of its own.
- Hover to inspect every value at a timestamp. Each horizon keeps its line
  style, with 32s through 256s dashed, and the legend prints each line's
  current value.

### Risk and balances

**Risk** shows the strategy's safety controls, per-actor fair values, and
account balances on each venue (with a block explorer link for on-chain wallets):

- **Drawdown limits & high-water mark reset:** a drawdown limit is a loss
  circuit breaker that switches the strategy to `Stopped` mode if PnL drops more
  than the configured threshold below its peak (**high-water mark**). Resetting
  the high-water mark resets that peak baseline to the current PnL.
- **Account balances:** these are venue account balances, not funds isolated to
  a single strategy. Venues fall into two accounting models:
  - **Spot venues** hold actual **base** and **quote** tokens (for example, MON
    and USDC).
  - **Perpetual venues** hold margin **collateral** (for example, USDC) backing
    a signed long (`+`) or short (`-`) derivative position.

| Venue | Balance shown |
| --- | --- |
| KURU2 | Deposits including funds reserved for orders. |
| HelloTrade | Deposited collateral, excluding unrealized PnL, and the signed base-asset position. |
| Crystal | Deposits or wallet balances, as the strategy config selects. No total deposit value for wallet balances. |
| Binance | Spot wallet base/quote balances or USD-M Futures margin balance and signed base-asset position. |
| Bybit | Unified Trading Account base/quote balances (spot) or collateral and signed base-asset position (linear perpetual). |
| Coinbase | Portfolio spot base and quote balances. |
| Hyperliquid | Deposited collateral (account value less unrealized PnL) and the signed base-asset position. |
| Kraken | Spot account base and quote balances. |
| Lighter | USDC collateral and the signed base-asset position. |
| OKX | Trading account base/quote balances (spot) or settlement collateral and signed base-asset position (perpetual). |

- **Deposit value** (spot): base deposits times the instrument's current
  `pnl_mark_signal`, plus quote deposits. The label names the quote currency;
  it does not assume USD. The strategy process calculates it for each status
  message.
- For perpetual venues the metric is collateral only; it does not add position
  notional (the total market value of open contracts) or unrealized PnL.
- The value is unavailable when the mark or feed is invalid, or the balance
  read is stale or failed.
- **MON balance (gas):** the native token held directly by the strategy wallet
  (MON on Monad, ETH on Base), read with `eth_getBalance` alongside the funding
  balances, so you can see when it needs topping up for on-chain gas. It is not
  part of the deposit value. Off-chain/API venues (HelloTrade, Hyperliquid,
  Lighter, Kraken, OKX, Binance, Bybit, and Coinbase) send no on-chain
  transactions and do not show it.
- The strategy process reads balances in a separate thread, pausing 30 seconds
  between reads. The view shows the last update time; failed reads and samples
  older than 90 seconds show as unavailable.
- Strategy processes without a signing key cannot report a wallet.

### Strategy log

- Each row's **Log** button switches the log viewer to that strategy;
  pressing it again on the strategy already showing collapses it. The
  selected log is kept in the `log` URL parameter.
- The strategy process publishes `strategy_log` batches on `strategy.<id>.log`,
  rendered as:

  ```text
  ACK SUB Bid 10000 MON @ 0.034095 USDC
  ACK CXL Ask 7500 MON @ 0.034155 USDC
  FILL Ask 2500 MON @ 0.034155 USDC
  REJ SUB Bid 10000 MON @ 0.034095 USDC: transaction reverted: PostOnlyError()
  ERROR fatal venue_error: ...
  ```

  Common tags: `SUB` (submit order), `CXL` (cancel order), `MOD` (modify
  order), `ACK` (venue accepted request), `REJ` (venue rejected request),
  `FILL` (order executed), and `EXP` (order expired with some or all of it
  unfilled, such as what is left of an immediate-or-cancel order).
- Submit, cancel, and modify acks and expiries take the ladder's side colours (bid blue,
  ask red); anything at error level is orange. The text names the action
  either way, so colour is only a scanning aid.
- A feed that becomes unusable or usable again also has a `feed_status` line.
  The log shows it only when the feed lost its book (`unseeded`) or got one:
  other feed problems already have a line that says more. Clients receive
  every one.
- **Errors badge and expected race conditions:** the strategy table's **Errors**
  column counts error-level lines that arrived while another log was showing,
  until that strategy's log is opened. It excludes a cancel or modify refused
  because the order had already filled (`cancel_reject` or `modify_reject` with
  `reject_reason` of `order_already_filled` or `replaced_order_gone`). In a
  quoting strategy, sending a cancel at the same moment the venue matches the
  order is a routine race condition ("racing its own fills"), not a fault. It
  also excludes a post-only submit or modify refused because it would have
  traded at once (`reject` or `modify_reject` with `reject_reason` of
  `post_only_would_cross`). When such a modify leaves the old order resting, the
  old order's own line (`cancel_reject` with `batch_rolled_back`) is excluded
  too. If the rollback arrives first in a separate update, the count rises
  briefly and drops when the matching modify reject arrives. Every other
  reject counts, and these benign rejects still appear at error level in the
  log and under **Errors only**.
- Kuru rejects carry the decoded revert: the venue traces reverted
  transactions with `debug_traceTransaction` and names the
  OrderBook/MarginAccount custom error, `Error(string)` message, panic code,
  or tracer error such as `out of gas`. If the trace fails, the reason stays
  `transaction reverted`.
- The backend keeps the last 2,000 lines per strategy and shows nothing
  published before the viewer started. The strategy process's own
  [strategy log file](../../operations/live-strategies.md#strategy-log-file) is
  the complete record of a run.
- `GET /strategy-log?strategy_id=...` returns the stored lines; the
  `strategy_log` server-sent event streams new ones. A line about an
  order has the order's fields, such as `kind`, `internal_order_id`,
  `instrument`, `price`, and `replaces_order_id`, and a blank `text`: the page
  builds the wording above from the fields. Mode changes and feed statuses
  have both their fields and `text`. Errors, warnings, and notes have only
  `text`. See
  [strategy log file](../../operations/live-strategies.md#strategy-log-file)
  for what they mean. Fields a strategy did not send are `null`.
- The viewer notes skipped batch sequence numbers and strategy process restarts
  in the log. A restart's line has the `kind` `new_session` and the new
  `session_id`; order IDs from before it belong to the earlier run.

## Market Ladders

A **ladder** is a live vertical view of a single instrument's order book: resting
sell orders (**asks**, red) stacked above resting buy orders (**bids**, blue),
sorted by price with the **spread** (the gap between Best Ask and Best Bid) in
the middle:

```text
  Price       Book Size   Orders          Trades
  1.003       4,000
  1.002       2,500
  1.001       1,000       3000 / 1000     1,000   <-- Best Ask (lowest sell)
  --------  mid: 1.000  (spread: 20 bps)  --------
  0.999       1,500       2000                    <-- Best Bid (highest buy)
  0.998       3,000
  0.997       5,000
```

- **Add Instrument (`⌘K` / `Ctrl K`):** inline search bar that opens a live
  dropdown of available instruments. Already-open instruments are grayed out
  and skipped when navigating with `↑`/`↓` or pressing `Enter`.
- **View modes (`Ladders | Price | Both`):**
  - **Ladders** (default): compact order-book ladders; click **Chart** on any
    ladder to expand a browser-side time-series chart beside it, aligned
    pixel-for-pixel to the ladder's price rows (`?expanded=...`).
  - **Price** (`?view=grid`): compact multi-market grid (`3 × 3` on wide
    screens) showing Best Bid (blue), Best Ask (red), Fair Value (green — the
    strategy's estimated price), dotted resting-order lifetimes, and fill arrows
    (blue `▲` buys, red `▼` sells) for all open instruments, with market-tick Y
    gridlines. Grab any tile's top bar to drag-reorder.
  - **Both** (`?view=both`): all open ladders with their ladder-aligned charts
    expanded.
- **Chart controls:**
  - **Time window** (`1m`, `5m` default, `15m`, `30m`; `?window=...`):
    accumulated client-side from `/events` snapshots with no extra wire data.
  - **Orders** (`?orders=0` when off): toggles dotted resting-order lifetime
    lines on charts (fill arrows stay visible).
  - **Sort (`A–Z | Traded First`):** alphabetizes open instruments, or moves
    instruments with an online non-`Stopped` strategy to the front while
    preserving relative order.
  - When multiple online strategies quote the same instrument, a strategy
    dropdown appears in that card's header to pick which strategy's fair value
    and orders to plot.
- **Levels**: a global control for the maximum visible price levels per side
  across all ladders; also settable by URL, for example `?levels=20`. The
  frontend cannot show more levels than the backend sends (`--book-depth`).
- Open ladders are kept in the `markets` URL parameter, so
  `?levels=20&markets=KURU2.MONUSDC,BINANCE.BTCUSDT` restores those books
  after a refresh.

## Order Fills On The Ladder

An order with a partial fill shows `remaining / filled` in the **Orders** column
at its price. For example, an order for 4,000 with 1,000 filled shows
`3000 / 1000`. The remaining quantity uses the normal text color (white in dark
mode); the filled quantity is amber. The filled quantity stays visible until
cancel acknowledgement removes the order. A replacement starts with its own fill
quantity.

A fully filled order shows `0 / filled` and fades over three seconds from
the fill time. Its price row stays visible during the fade, even if that
level has left the market book, unless it is past the worst bid or ask the
ladder shows. It does not count toward open-order totals.
This requires a strategy build that publishes `recently_filled_orders`;
older strategy builds still show partial fills from `active_orders`.

## Market Trades On The Ladder

Every ladder has a **Trades** column showing recent market trades at each price:
**buys** (a taker crossed the spread to buy from a resting seller, *"lifting an
offer"*) in a blue distinct from the bid side's, and **sells** (a taker sold
into a resting buyer) in orange. A trade shows at its price on whichever side
holds that price now, so a buy at an offer that has since become a bid shows on
the bid. Each trade at a price adds to its side's total and restarts its
three-second fade; a total that goes three seconds without a trade disappears,
and its next trade starts a new one. A price shows one side at a time: the first
sell at a price with a buy total replaces that total at once, and the reverse.
Hover a total for its trade count.

- A trade at a level the book no longer has, between two levels the ladder
  shows, keeps a row at its price during the fade. That row is on neither
  side: its price is gray, not blue or red. Our own full fills keep a row
  the same way. These rows count toward the levels the ladder shows,
  pushing out its worst levels, so the ladder never grows past the levels
  you set.
- When the best bid or ask moves, the ladder holds its rows in place for up
  to a second before recentering. A level that leaves the book during the
  hold keeps an empty row only if it traded, so the **Trades** column
  explains every gap. A cancelled level drops out at once and the next
  deeper level takes its row: a venue that updates quotes several times a second
  would otherwise fill the ladder with unexplained gaps.
- Trades **inside the spread** (strictly between best bid and best ask) share
  one row, just above the mid row, with no price: the total of every trade there
  on the side that traded there last. A trade there on the other side ends that
  total at once and starts its own. Our own full fills inside the spread show on
  the same row. The row is always there, empty when nothing has traded inside
  the spread, so the ladder does not shift.
- A trade past the worst bid or ask the ladder shows does not display.
- Fills that carry their maker's book change (on-chain venues) show at
  the maker's resting price (the price row they traded against) rather than the
  reported trade print price.
- The viewer server keeps the totals, so every tab shows the same ones and a
  trade between two snapshots is not lost. The fade is timed from when the
  viewer server received the trade.
- Our own fills are market trades too, so a fill shows in both columns: in
  **Trades** as part of the market's total, and in **Orders** against our
  order.

## How It Works

```mermaid
flowchart LR
    R["Recorders\n(md.* subjects)"] --> NATS["Core NATS"]
    S["Strategy processes\n(strategy.*.status / .log)"] <--> NATS
    NATS <--> LV["live_viewer\n(Rust + MarketDataEngine)"]
    LV -- "HTTP / SSE (/events)" --> B["Browser UI"]
    B -- "Controls (/strategy-control)" --> LV
```

- The backend subscribes to Core NATS market-data subjects and serves a
  browser UI that starts with zero ladders; users add ladders from the browser.
- It canonicalizes each envelope's `exchange + instrument` into an instrument
  ID such as `KURU2.MONUSDC`, then uses `MarketDataEngine::ensure_feed` and
  `MarketDataEngine::on_packet` to keep the same Feed state a strategy would.
- It subscribes only to instruments with open ladders, combining requests
  from all connected browser tabs. With no open ladders it requests no book
  data.
- When the last tab closes a ladder, the subscription is removed 10 seconds
  later. A page reopens its event stream to change ladders, and this grace
  keeps its existing ladders live across that gap instead of resetting them.
- A newly opened ladder, or a NATS reconnect, waits for a new book snapshot
  before its book is valid.
- The instrument picker lists the instruments live on the market-data
  subjects, and those strategy status reports. To find them, a separate
  discovery connection stays subscribed to the publishers' instrument lists:
  every recorder sends, every 2 seconds, one small message per venue on
  `md.<venue>.instruments` naming each market it has published
  (see [Live Transport](../../architecture/live-deployment-design.md#live-transport)),
  a few hundred bytes a second in all. Discovery keeps the markets the
  configured `--subject`s match, so a new market appears within a couple of
  seconds; an instrument drops off the list 15 minutes after it was last
  seen. A new page gets the list in its first snapshot, and an open page an
  `instruments` event when it changes.
- A recorder that predates the lists is missing from the picker until it is
  restarted on a build that sends them. Discovery never reads the stream
  itself to find instruments: that brings megabytes a second across the
  link, which an SSH tunnel cannot carry.
- Strategy status and log subscriptions are separate from book subscriptions.

## Options

| Flag | Environment variable | Meaning |
| --- | --- | --- |
| `--nats-url nats://HOST:PORT` | `NATS_URL` or `NATS_ADDR` | NATS server. Default `127.0.0.1:4222`. Credentials go in the URL (`nats://user:pass@HOST:PORT` or `nats://token@HOST:PORT`); prefer the variable, since a flag shows in `ps`. See [NATS authentication](../../operations/nats-server.md#authentication). |
| `--subject SUBJECT` (repeatable) | `LIVE_VIEWER_SUBJECTS`, comma-separated | Core NATS subjects ladders may request. |
| `--clear-subjects` | | Remove the default `md.*.*.*` before adding explicit subjects. |
| `--book-depth N` | `LIVE_VIEWER_BOOK_DEPTH` | Levels sent to the browser. Default 50. |
| `--bind HOST:PORT` | `LIVE_VIEWER_BIND` | HTTP/SSE frontend address. Default `127.0.0.1:8787`. Non-loopback binds are refused unless `--read-only` / `LIVE_VIEWER_READ_ONLY` or `--control-token` / `LIVE_VIEWER_CONTROL_TOKEN` is set. |
| `--strategy-subject SUBJECT`, `--clear-strategy-subjects` | `LIVE_VIEWER_STRATEGY_SUBJECTS`, comma-separated | Strategy subjects. Default `strategy.*.status,strategy.*.log`; keep the log subject if you override it. |
| `--allowed-origin ORIGIN` (repeatable) | `LIVE_VIEWER_ALLOWED_ORIGINS`, comma-separated | Browser origins allowed to call `/events`, `/state.json`, `/strategy-log`, `/strategy-history`, and `/strategy-control` with credentials; also allowlists each origin's hostname for `Host` header validation. |
| `--ui-from-source` | | Serve the page from the source tree; see [Develop the UI Against Live Data](development.md#develop-the-ui-against-live-data). |
| `--read-only` | `LIVE_VIEWER_READ_ONLY` | Refuse strategy control requests (`true`/`1`/`yes`). |
| `--control-token TOKEN` | `LIVE_VIEWER_CONTROL_TOKEN` | Shared secret required in the `X-Control-Token` header on `POST /strategy-control`. Prefer the variable, since a flag shows in `ps`. When unset on a loopback non-read-only launch, the viewer generates a per-launch token and embeds it in the served page for same-origin browser use (only for loopback or `--allowed-origin` `Host` headers). An explicit token is never embedded in the page, so browser controls require an authenticating reverse proxy injecting `X-Control-Token` (or direct HTTP clients passing the header). |
| `--default-query QUERY` | `LIVE_VIEWER_DEFAULT_QUERY` | Redirect bare `/` requests to `/?QUERY`, for example to pre-open ladders and charts in a local sandbox. |

For example, `--clear-subjects --subject 'md.kuru.*.*'` allows only Kuru
ladders.
