# Market Data

Market data is the stream of everything happening on a trading venue: what
buyers and sellers are currently offering to trade, and what trades just
executed.

In `monte`, market data is the first stage of the pipeline. Raw messages from
every venue are normalized into a single packet format and applied to one
in-memory order book (**`Feed`**) per [instrument](../reference/instruments.md).
Signal sampling, strategy simulation, and live trading all run through the exact
same **`MarketDataEngine`**, so offline research and live strategies always see
the same book state.

> **Want the full trading intro too?** This page explains order books and feeds
> from first principles. For fair value, edge, inventory skew, and a jargon
> cheat sheet, see the
> [Trading & Market-Making Primer](../trading-primer.md).

## Contents

- [What Market Data Is](#what-market-data-is)
- [How Data Flows Through monte](#how-data-flows-through-monte)
- [Venue Feed Models](#venue-feed-models)
- [Which Clock A Packet Runs On](#which-clock-a-packet-runs-on)
- [How Much Book The Engine Keeps](#how-much-book-the-engine-keeps)
- [When A Feed Is Invalid](#when-a-feed-is-invalid)
- [Adjusting Books for Trades](#adjusting-books-for-trades)
- [Removing Stale Orders in Order-by-Order Sources](#removing-stale-orders-in-order-by-order-sources)
- [Inspecting A Feed Locally](#inspecting-a-feed-locally)

## What Market Data Is

A trading venue (an exchange or on-chain protocol) matches buyers and sellers
using a **Central Limit Order Book (CLOB)**. As a data structure, an order book
for one instrument — say `MON/USDC` — is just **two sorted priority queues**:

- **Asks (sellers):** resting orders waiting to sell `MON`, sorted **lowest
  price first**.
- **Bids (buyers):** resting orders waiting to buy `MON`, sorted **highest
  price first**.

```text
  ASKS (sellers — lowest price is at the top)
    $1.003   size: 4,000 MON
    $1.002   size: 2,500 MON
    $1.001   size: 1,000 MON   <-- Best Ask (lowest price you can buy at now)
  ---------------------------   Spread = $0.002 (20 bps), Midpoint = $1.000
    $0.999   size: 1,500 MON   <-- Best Bid (highest price you can sell at now)
    $0.998   size: 3,000 MON
    $0.997   size: 5,000 MON
  BIDS (buyers — highest price is at the top)
```

Five terms you will see everywhere in market data:

- **BBO (Best Bid and Offer):** the top of each side — `$0.999` bid and
  `$1.001` ask above. Also called **top of book** or **the touch**.
- **Spread:** `Best Ask - Best Bid` (`$0.002`). Relative differences are
  usually written in **basis points (`bps`)**, where `1 bps = 0.01% = 0.0001`.
  Here `$0.002 / $1.000 = 20 bps`.
- **Midpoint:** `(Best Bid + Best Ask) / 2` (`$1.000`).
- **Book updates:** events that mutate the resting queues — someone adds a
  limit order, changes its size, or cancels it.
- **Trades (prints):** events when an incoming order crosses the spread and
  matches a resting order (for example, a buyer pays `$1.001` and consumes
  `400 MON` from the Best Ask, leaving `600 MON` resting there). In `monte`, a
  trade's `side` is always the **aggressor's** side: a `buy` trade consumes
  asks; a `sell` trade consumes bids.

Every venue streams some combination of **book updates** and **trades**. Because
every venue invents its own wire format, message batching, and error modes,
`monte` normalizes them all before your Signals ever run.

## How Data Flows Through monte

```mermaid
flowchart LR
    Venue["Venue (WebSocket / RPC / API)"] --> Rec["Recorder"]
    Rec --> Avro[("Avro Segments (replay)")]
    Rec --> NATS[("NATS Live Stream")]
    Avro --> Engine["MarketDataEngine"]
    NATS --> Engine
    Engine --> Feed["Feed (1 order book per instrument)"]
    Feed --> Graph["SignalGraph (Signals)"]
    Graph --> Sample["signal_sampling (CSV)"]
    Graph --> Strat["StrategyEngine (Actors + Risk)"]
```

Key guarantees of this pipeline:

- **One normalized format across venues:** every instrument is named
  `VENUE.SYMBOL` (see [Instruments](../reference/instruments.md)), and every
  venue's raw messages become `MarketDataPacket`s — one or more normalized
  `MarketDataUpdate`s sharing a single timestamp.
- **One `Feed` per instrument:** each `Feed` holds the current bids, asks,
  recent trades, and a validity flag. Signals read `Feed` state and never parse
  raw venue messages.
- **Identical code path in replay and live:** signal sampling, strategy
  simulation, and live trading all drive the same `MarketDataEngine`. Only the
  packet source, clock, and execution adapter change.
- **Normalized base units:** quantities are converted into base units
  automatically (including contract-sized venues via
  [Instrument Metadata](../reference/instrument-metadata.md)), so Signals never
  multiply by contract sizes.

Deeper internals: [Market Update Types](../architecture/market-update-types.md),
[Market Data Feeds](../architecture/market-data-feeds.md),
[Venue Book Messages](../architecture/venue-book-messages.md).

## Venue Feed Models

Venues do not all publish order books the same way. In `monte`, every venue
falls into one of three models, and the model determines how book updates and
trades relate in time:

1. **Coalesced level books (L2 — aggregated by price):** Most centralized
   venues do not expose individual orders. Instead, they publish the *total
   size* resting at each price level — think `Map<Price, TotalQty>` per side.
   Because busy books change thousands of times per second, venues throttle or
   batch book updates on a fixed cadence (for example, every 10–100 ms), while
   publishing **trades** on a separate real-time stream.
2. **Order-by-order books (L3 — keyed by order ID):** On-chain CLOBs and US
   equity Market-By-Order (`DBMBO`) feeds emit every individual order's create,
   modify, cancel, and fill — think `Map<Price, Queue<(OrderId, Qty)>>`. Each
   fill arrives together with the order reduction it caused, and tracking
   individual order IDs lets the exchange simulator model exact queue position.
3. **AMM liquidity pools (discretized into levels):** On-chain Automated Market
   Makers (`UNIV3`, `UNIV4`, `SLIPSTREAM`, `PENDLE`) have no resting orders at
   all — liquidity sits on a mathematical curve (concentrated price ticks for
   CLMMs, or Pendle's logit implied-rate curve for `PT`/`YT`). Their recorders
   track each pool's on-chain state and draw level books from the curve,
   emitting each swap's trade and resulting level changes in the same packet.

| | Coalesced level books (L2) | Order-by-order books (L3) | AMM pools (drawn levels) |
| --- | --- | --- | --- |
| **Data shape** | Aggregate size per price level | Individual orders with order IDs | Pool curve drawn as price levels |
| **Book vs. trades** | Separate streams. A trade can arrive before the book update it caused | Atomic — fills carry the order change they caused | Atomic — swap level changes follow the trade in the same packet |
| **Cadence** | Fixed throttle (e.g. 10–500 ms) or per-change | Block time (on-chain) or event time (equity MBO) | Block time |
| **Book repair** | [Adjust books for trades](#adjusting-books-for-trades) (where trades lead) | [Remove stale orders](#removing-stale-orders-in-order-by-order-sources) | Pool state rebuilt from chain events + minute snapshots |
| **Venues** | Most centralized exchanges, such as Binance and Coinbase | Aftermath Perps, Crystal, KURU2, and Databento `MBO` | PENDLE, SLIPSTREAM, UNIV3, UNIV4 |

Two differences between level venues are worth knowing up front:

- **Full images vs. changes:** some venues send their whole visible book in
  every message. Others send it once, then only the levels that changed. This
  decides how soon a new listener has a complete book; see
  [When a whole book arrives](../architecture/venue-book-messages.md#when-a-whole-book-arrives)
  for each venue's group.
- **Trades that never touched the book:** some venues also report trades that
  did not match on it, such as records with a zero price. `monte` drops them, in
  replay and live alike; see
  [Trades](../architecture/venue-book-messages.md#trades).

For every venue's exact channels, cadence, and backfill support, see
[Market Data by Venue](../venues/market-data/README.md).

## Which Clock A Packet Runs On

When combining feeds from multiple venues — for example, using Binance and
Coinbase to price an on-chain venue like KURU2 — timestamp ordering matters.
Venues' own clocks can drift, round to milliseconds, or jump; on-chain block
timestamps are whole seconds assigned roughly 2 seconds *before* any recorder
can actually observe the finalized block. Sorting replay by venue or block time
would feed a strategy data it could not have seen yet.

Instead, `monte` orders packets by **when the data was received**:

| Mode | Clock driving packets | Notes |
| --- | --- | --- |
| **Live trading** | Strategy process's own receive time | Read once per packet off NATS and held monotonic (never steps back). Drives Signals, strategy cycles, action logs, and feed-age checks. |
| **Replay (live-recorded segments)** | Recorder's receive time | Assumes the strategy would have seen the packet when the recorder received it. |
| **Replay (backfilled on-chain segments)** | Block time | Backfilled chain history has no live receive timestamp, so it falls back to block time. |

- **One caveat between replay and live:** replay cannot reproduce the network
  hop from recorder to strategy process, so replayed packets arrive slightly
  earlier than live saw them, and feeds recorded on different hosts can
  interleave slightly differently.

Full details on receive time vs. venue time, on-chain restamping, and feed age
are in [Timestamps](timestamps.md).

## How Much Book The Engine Keeps

Some venues publish extraordinarily deep books: a Coinbase `ETH-USD` book can
hold ~19,500 price levels stretching more than 100x away from the market price,
and an AMM pool draws ~500 levels per side. Keeping and copying tens of
thousands of distant levels on every update burns CPU and memory even though
most strategies only read near the midpoint.

To keep the Engine fast, deep level feeds drop levels outside
**`max_book_depth_bps`** from the midpoint — **`200 bps` (±2%) by default**
(set `max_book_depth_bps: 0` in
[Feed settings](strategies/config.md#feed-settings) to keep every level, or
raise it if a depth Signal like `PriceForNotional` walks further; a config whose
Signal reads deeper than its feed keeps fails to load):

A book is never cut to fewer than 20 levels a side, and one-sided or crossed
books are left alone.

**These books are not trimmed,** because they are short, bounded in price, or
need every order:

| Not trimmed | Why |
| --- | --- |
| Order-by-order venues | Later updates refer to individual orders, which trimming would have dropped |
| [Arcus](../venues/market-data/arcus.md), [Bullet](../venues/market-data/bullet.md), [Databento](../venues/market-data/databento.md), [Gum](../venues/market-data/gum.md), [HelloTrade](../venues/market-data/hellotrade.md), [Hyperliquid](../venues/market-data/hyperliquid.md), [Pyth Pro](../venues/market-data/pyth.md), [QFEX](../venues/market-data/qfex.md), [Upbit](../venues/market-data/upbit.md) | The feed carries 100 levels a side or fewer |
| [Kalshi](../venues/market-data/kalshi.md), [PENDLE](../venues/market-data/pendle.md), [Pendle LOB](../venues/market-data/pendle-lob.md), [Polymarket](../venues/market-data/polymarket.md) | Many of their markets are priced between 0 and 1. Near 0, 2% is so small a range that it would remove most of the book |
| [Phoenix](../venues/market-data/phoenix.md) | The venue already leaves out levels far from the market |
| [Aster](../venues/market-data/aster.md), [BULK](../venues/market-data/bulk.md) | A trimmed level could come back into range without an update to restore it |

Every other venue's book is trimmed, including pools drawn as levels (UNIV3,
UNIV4 and SLIPSTREAM). `SourceExchange::caps_book_depth` holds the setting.

See [How far a book reaches](../architecture/venue-book-messages.md#how-far-a-book-reaches)
for per-venue measurements.

## When A Feed Is Invalid

Trading against a half-built, frozen, or corrupted order book is one of the
fastest ways to lose money. Every `Feed` therefore tracks a validity flag that
acts as a **safety circuit breaker**:

- **While any configured feed is invalid,** the strategy evaluates **no Actor**
  and sends **no new orders**.
- **Open orders are canceled** automatically on stale, crossed, or gapped feeds
  (during initial startup seeding, the strategy has no open orders yet).
- **Automatic recovery:** the strategy stays in its current mode and requotes
  on the first cycle once every feed is valid again.

```mermaid
stateDiagram-v2
    [*] --> Unseeded: startup
    Unseeded --> Valid: snapshot (or 30 level updates on subscribe-only venues)
    Valid --> Stale: live data >30s old, or silent 30s (90s on-chain)
    Stale --> Valid: data arrives <2s old
    Valid --> Crossed: best_bid > best_ask
    Crossed --> Valid: update uncrosses book
    Valid --> Gapped: live publisher_sequence skips
    Gapped --> Valid: 10s hold, then a book update
```

| Case | Applies to | Becomes invalid when | Becomes valid when | Open orders |
| --- | --- | --- | --- | --- |
| **Not yet seeded** | Live and replay | At startup (connecting mid-stream to diffs misses already-resting orders) | A snapshot arrives, or 30 level updates on [venues that seed that way](../architecture/market-data-feeds.md#how-each-venue-seeds) | None yet |
| **Stale** | Late data: live only. Silence: live and simulation | Data arrives >30 s old, or nothing arrives for 30 s (90 s on-chain, where quiet markets emit 1-minute snapshots) | Data arrives <2 s old (prevents trading while draining a backlog) | Canceled |
| **Crossed** | Live and replay | `best_bid > best_ask` (impossible on a real venue; means local state missed a removal) | An update uncrosses it | Canceled |
| **Gapped** | Live only | NATS envelope `publisher_sequence` skips (messages were dropped in transit) | At least 10 s have passed and a book update arrives. Some venues need a full book | Canceled |

Recovery details, where validity shows up in logs and LiveViewer, and known
edge cases are in [Feed Validity](../architecture/feed-validity.md).

## Adjusting Books for Trades

**The race condition.** On many centralized venues, trade prints are pushed in
real time while book updates are throttled (say every 100 ms). Look at what
happens in between:

```text
t =   0 ms   Book:   Best Ask = $1.001 (size 1,000), next Ask = $1.002 (size 2,500)
t =  12 ms   Trade:  BUY 1,000 @ $1.001, then BUY 500 @ $1.002  <-- liquidity is ALREADY GONE
t = 100 ms   Book:   Throttled diff finally arrives removing $1.001 and cutting $1.002 to 2,000
```

Without adjustment, for **88 milliseconds** every Signal would think `1,000`
units are still available to buy at `$1.001` — phantom liquidity that someone
already took.

**How `MarketDataEngine` fixes it.** On venues where trades reliably arrive
before the matching book update (`SourceExchange::trades_lead_the_book`), the
Engine applies each trade directly to the local `Feed` *before* dispatching the
trade callback:

1. **Reduce the traded level:** a `buy` trade subtracts from the ask at the
   trade price (clamped at zero); a `sell` trade subtracts from the bid.
2. **Clear levels printed through:** if the best ask is `$1.001` and a buy
   prints at `$1.002`, all remaining ask size at `$1.001` is removed (the
   matching engine would have filled `$1.001` before reaching `$1.002`). This
   reuses the
   [order-by-order trade rule](#removing-stale-orders-in-order-by-order-sources)
   on levels and removes any bid above or ask below the trade price. Because
   these removals are expected, they are not logged as warnings.
3. **Notify book subscribers:** if the trade changed the book, the Engine emits
   a **synthetic book callback** right after the trade callback so Signals
   recompute from the cleaned `Feed`. Its `FeedBookUpdate` has
   `is_synthetic = true` and `update = None` — custom Signals must check
   `is_synthetic` before reading `update`.
4. **Reconcile on the next venue update:** signal sampling counts the
   adjustment as a book update (and a BBO change if it moved the touch). When
   the venue's next real book message arrives, it overwrites the level as the
   source of truth.

**Where it applies.** It is on only where recorded data showed that most trades
arrive before the matching book update:

| Setting | Venues |
| --- | --- |
| **On** | [Bullet](../venues/market-data/bullet.md), [Bybit](../venues/market-data/bybit.md), [CDC](../venues/market-data/cdc.md), [EdgeX](../venues/market-data/edgex.md), [HelloTrade](../venues/market-data/hellotrade.md), [Kraken](../venues/market-data/kraken.md) (spot), [OKX](../venues/market-data/okx.md), [Ondo Perps](../venues/market-data/ondo.md), [QFEX](../venues/market-data/qfex.md) |
| **On, trade by trade** | [ATLAS](../venues/market-data/atlas.md). Its trades and book updates share sequence numbers, so the Engine applies a trade only if the book does not show it yet |
| **Off** | Every other venue |

It is off elsewhere for one of these reasons:

- **The book often shows the trade first,** as on Binance. Applying the trade
  would remove the same liquidity twice.
- **It made the book worse when tested,** as on Aster, BULK and Phoenix, or the timing
  is mixed or not measured yet.
- **Not switched on yet.** Coinbase trades have usually come first since the
  recorder moved to a faster trade channel, and tests favored applying them. See
  [Coinbase](../analysis/leading-trades.md#coinbase).
- **It is not needed.** On order-by-order venues and pools, a fill and its book
  change arrive together.

You can change it for one instrument with
[`trades_lead_the_book`](strategies/config.md#trades_lead_the_book). The reason
for each venue's setting is in
[Per-Venue Decisions](../analysis/leading-trades.md#per-venue-decisions).

## Removing Stale Orders in Order-by-Order Sources

**The event-sourcing problem.** Order-by-order venues rebuild the book from incremental
order events. Because the venue never resends its full book, a single missed
cancel (from a dropped message or parser edge case) would leave a **phantom
order** resting on the book forever.

**How `monte` heals it.** A real matching engine can never leave a bid resting
strictly above an ask — it would have matched them immediately. Every consumer's
`Feed` uses later events as proof to prune any resting orders they contradict:

| New evidence at price `P` | Stale orders removed |
| --- | --- |
| **Trade at `P`** (either side; for a maker fill, `P` is the maker's resting price) | All bids strictly above `P` (`bid > P`) and all asks strictly below `P` (`ask < P`) |
| **New or modified ask left resting at `P`** | All bids strictly above `P` (`bid > P`) |
| **New or modified bid left resting at `P`** | All asks strictly below `P` (`ask < P`) |

**Concrete example:** suppose a phantom bid was stuck at `$101` and another at
`$102`. As soon as a trade prints at `$100` (or a new ask rests at `$100`), the
Feed automatically removes the bids at `$101` and `$102`, while keeping bids at
`$100` and below (comparisons are strict, so a locked book where `bid == ask`
is left alone).

Replay, live trading, the exchange simulator, and order-by-order recorders'
minute book snapshots all apply this exact rule, and level venues apply a
parallel rule on their own level deltas. Full rules, exceptions, and `WARN` log
formats are in
[Removal of stale orders and levels](../architecture/market-update-types.md#removal-of-stale-orders-and-levels).

## Inspecting A Feed Locally

You can watch a real order book update packet by packet using the bundled test
data in the repo (no database or API keys needed):

```sh
cargo run -q -p monte-market-data --bin feed_replay -- \
  --instrument KURU2.MONUSDC \
  --date 2026-10-19 \
  --start-time 14:45:00 \
  --stop-time 14:46:00 \
  --type bbo \
  --market-data-root tests/fixtures/market_data
```

See [Run Feed Replay](../core-workflow/feed-replay.md) for all filters and
output formatting.

**Next steps:**

- [Instruments](../reference/instruments.md) — how `VENUE.SYMBOL` IDs,
  base/quote units, contract multipliers, and market discovery work.
- [Signals](signals.md) — how streaming computations read `Feed` state to
  produce fair values and features.
- [Market Data by Venue](../venues/market-data/README.md) — per-venue specs,
  cadence, and recorder setup.
