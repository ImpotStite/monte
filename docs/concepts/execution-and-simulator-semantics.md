# Execution And Simulator Semantics

Strategy simulation runs your Strategy unchanged — the same Signals, Actors,
and `OrderManager` as live trading — while the Rust exchange simulator stands
in for the venue, replaying recorded market data and answering with the same
`OrderEvent`s.

- **Replay timeline, not wall clock:** requests become visible after their
  configured latency (`submit_latency_to_md_ms`, `cancel_latency_to_md_ms`,
  `modify_latency_to_md_ms`), and fills are stamped from the market data that
  caused them (see [Venue Time](#venue-time) for venues that can match on
  venue time instead of receive time).
- **Fills come only from recorded market data:** passive orders fill from
  recorded trades once their queue ahead clears; crossing orders fill against
  visible liquidity.
- **Venue rules and rejects match live:** pre-ack cancels, native modifies,
  post-only rejects, and submit-reject escalation follow the same venue
  capability table as live trading.
- **Fees and gas:** simulated fills charge each venue's default fee tier
  (override with `fees_bps`), and gas only where `gas` lists the instrument.
- **Isolated batch cases:** `StrategySimulationBatch` replays data and Signals
  once, while each case gets its own simulator so cases never take each other's
  liquidity.

Queue and fill rules: [Simulator Fill Model](simulator-fill-model/README.md).
Order IDs, states, and modifies: [Order Management](order-management.md).

## Contents

- [Simulation Loop](#simulation-loop)
- [Simulator Time](#simulator-time)
- [Latency Parameters](#latency-parameters)
- [Venue Time](#venue-time)
- [Submit, Cancel, Modify, And Fill Behavior](#submit-cancel-modify-and-fill-behavior)
- [Batch And Multi-Instrument Simulation](#batch-and-multi-instrument-simulation)
- [Outputs](#outputs)

## Simulation Loop

Each replay step:

1. Historical replay emits a market-data packet or `TimeClock` tick.
2. The simulation handler advances the simulator to that timestamp and polls
   any due order events.
3. The Strategy processes the packet or tick through the same Signal, Actor,
   and `OrderManager` path as live trading.
4. Accepted Actor intents become `OrderRequest`s; `StrategyRunner` sends them
   to the simulator and writes action records.
5. The handler advances the simulator again to the same timestamp and polls
   newly due responses.

- Order events can produce follow-up intents (a fill may make an Actor cancel,
  replace, or submit). They take the same `OrderManager`, simulator, action,
  and response path.
- The Strategy consumes simulator `OrderEvent`s exactly as it consumes live
  venue events.
- Replay goes through the shared `VenueEventLoop` and the same
  `MarketDataEngine` path as signal sampling and live strategy code.
- If `init_ns` is earlier than `start_ns`, packets and clock callbacks before
  `start_ns` warm up Feed and Signal state without sending orders.

## Simulator Time

The simulator runs on the replay timeline, not the wall clock: nanosecond
timestamps of historical market-data packets and scheduled `TimeClock` ticks.

- Pending simulator work becomes visible when the handler calls
  `advance_to(timestamp)` with a timestamp at or after its visibility time. If
  no packet or tick lands exactly on it, it is emitted on the next replay
  timestamp past it.
- The simulator sees each market-data packet before the Strategy does, so a
  fill caused by the packet, if visible at or before the packet timestamp, is
  polled before the Strategy processes that packet's Signal updates.
- At the end of a run, the runner advances to `end_ns` and polls once more, so
  responses due inside the window are flushed.
- A filled order leaves the simulated book at the source market-data
  timestamp that filled it, whatever its fill notification timestamp. The
  simulator never creates synthetic market-data updates; its order and fill
  events are recorded apart from source market data.

## Latency Parameters

Each simulator config has one executable instrument and these timing fields:

| Field | Default | Meaning |
| --- | --- | --- |
| `submit_latency_to_md_ms` | `0` | Delay from a submit decision until the order is visible on the replay timeline. |
| `cancel_latency_to_md_ms` | `0` | Delay from a cancel decision until the cancel reaches the simulated exchange. |
| `modify_latency_to_md_ms` | `cancel_latency_to_md_ms` | Delay from a modify decision until it reaches the simulated exchange. |
| `fill_delta_vs_md_ms` | `0` | Shift of the fill response timestamp relative to the market-data event that caused the fill. May be negative. |
| `level_cancel_ahead_exponent` | `2` | On a level venue, the share of a level's cancel taken from ahead of a simulated order is `(ahead / level) ^ exponent`. See [fills](#submit-cancel-modify-and-fill-behavior). |
| `clock` | `"receive"` | The clock the simulator matches on: `"receive"`, the recorder's receive time, or `"venue"`, the venue's own time. See [Venue Time](#venue-time). |
| `response_latency_ms` | `0` | Venue time only: delay from the venue stamping a response (an ack, reject, cancel response, or fill) to the Strategy receiving it. |
| `account_type` | `"premium"` (Lighter only) | Lighter account tier (`"premium"`, `"standard"`, or `"plus"`). Adds Lighter's speed bumps on top of the configured latencies, enforces single-key FIFO ordering, and sets Lighter's default fee tier unless `fees_bps` overrides it. Refused on other venues. |

Request latencies are nonnegative delays: a submit sent at `t` with
`submit_latency_to_md_ms = 400` can be accepted, match, or rest from
`t + 400ms`.

On Lighter, simulations assume a `"premium"` account by default. Configure
`submit_latency_to_md_ms` and `cancel_latency_to_md_ms` as the base
transport/sequencer latency without speed bumps (venue-imposed artificial
delays on aggressive/non-post-only orders so makers can cancel stale resting
orders; matching `"premium"`'s `0 ms` speed bump on post-only orders and
cancels). The simulator adds the tier's speed bump as an offset on top of those
configured latencies (`+140 ms` for non-post-only/IOC submits on `"premium"`;
`+300 ms` for cancels and non-post-only/IOC submits on `"standard"` and
`"plus"`; `+0 ms` for post-only submits on all tiers) and enforces single-key
FIFO ordering so faster requests sent behind a slower one wait for it. Do not
add the speed bump to `submit_latency_to_md_ms` or `cancel_latency_to_md_ms`
yourself. Default fees also follow the tier (`0.4 bps maker / 2.8 bps taker`
for `"premium"`, `0 / 0 bps` for `"standard"`, `1.5 / 1.5 bps` for `"plus"`)
unless `fees_bps` overrides them.

`fill_delta_vs_md_ms`:

- `0`: the fill is visible at the timestamp of the market-data event that
  caused it.
- Positive: slower fill reports.
- Negative: private execution responses arrive before the public packet that
  revealed the trade. The simulator then runs with a private market-data
  lookahead of `-fill_delta_vs_md_ms`: before the Strategy processes a public
  packet or `TimeClock` at `t`, the simulator has processed market data through
  `t - fill_delta_vs_md_ms` and releases responses timestamped `<= t`.
  - The Strategy still evaluates Signals and books only at the public replay
    cursor; lookahead packets do not reach it early.
  - Submit, cancel, and modify latency must each be `>= -fill_delta_vs_md_ms`,
    or the simulator rejects the config. This keeps requests sent at public
    time `t` from changing exchange state inside the already-processed
    lookahead window.
  - Fill timestamps are clamped to the order's acceptance timestamp: fills can
    precede public market data, not the order's acceptance.

Choosing values:

- Zero submit and cancel latency: an optimistic event-ordering smoke test.
- Positive submit and cancel latency: the Strategy experiences queue risk
  (arriving later and joining further back in line) and cancellation risk
  (getting filled while a cancel is in flight) on the replay timeline.

## Venue Time

Most venues stamp each event when their matching engine handles it, then
publish it, and the recorder receives it some time later. On receive time
(the default), a request's latency runs to the market data that shows its
effect, so it carries the noise of the market data path too. On venue time,
the simulator matches as the venue did:

- **The simulator matches on the venue's time.** Before the Strategy handles
  anything at time `t`, the simulator has applied every update the venue
  stamped at or before `t`, received yet or not. The Strategy still sees each
  packet at its receive time, so the simulator usually runs ahead of the
  Strategy's books.
- **Request latencies run to the venue stamping the request.** A submit sent
  at `t` reaches the venue at `t + submit_latency_to_md_ms`, between the
  updates the venue stamped either side of it. The same goes for cancels and
  modifies. Our clock is taken to agree with the venue's, so any steady
  offset between them is part of the latency.
- **Every response reaches the Strategy `response_latency_ms` after the venue
  stamps it.** A fill is stamped when the venue's trade was, so with a
  response latency shorter than the market data's delay the Strategy hears
  of its fill before the public trade, and can requote on a book that does
  not yet show it, as live.
- **`fill_delta_vs_md_ms` must be 0**, since `response_latency_ms` times
  every response; a response latency on receive time is refused.

What "venue time" is depends on the venue. Replay reads it from each
archived row's `timestampNs` (see the
[market data spec](../reference/market-data-spec/README.md#clock-field-per-venue)):

| Venue | Venue time |
|---|---|
| Binance perps | Trades: trade time (`T`). Book: transaction time (`T`), the last change in the message. |
| Bitget | Book: matching engine time (`data[].ts`, ms). Trades: trade fill time (`data[].T`, ms). |
| Bybit | Book: matching engine time (`cts`). Trades: trade time (`T`). |
| Hyperliquid | Each message's `time`, in ms. |
| OKX | Trades: trade time (`ts`). Book: the book message's `ts`, when it was generated. |

Where a venue time is a publish time rather than a matching engine time, it
still leaves out the trip to the recorder, but not the venue's own publish
delay. A Binance perp book message batches up to 100 ms of changes under the
time of the last one, so its earlier changes are stamped late, never early.

Rows without a venue time keep the clock moving rather than jumping it:

- **A row has no venue time when its `timestampNs` equals its receive time**,
  which is what a recorder writes when the venue sent none, as on its own
  minute book images.
- **Such an update takes the venue time of the update before it** on its
  instrument: a minute image shows the book as of the update before it.
  Before an instrument's first venue time it takes that one, or its receive
  time if earlier. An instrument with no venue time at all stays on receive
  time.
- **An instrument never steps back in venue time,** so the simulator takes
  each instrument's updates in the order they were received. The
  [level venue measurements](simulator-fill-model/level-venue-measurements.md)
  of how trades are ordered against the book messages that show them were
  made in that order.

Venue time is supported only where it is useful: Hyperliquid, Binance perps,
Bitget, Bybit, and OKX (`monte_simulator::supports_venue_time`). The simulation spec
refuses `clock: "venue"` everywhere else. Venue time adds to receive time only
where the delay from the venue to the recorder varies. A steady delay is a
latency that receive time already models: a negative `fill_delta_vs_md_ms`
delivers a fill ahead of the trade that caused it. The supported venues stamp
their book and trades on one clock, and their recent recordings show a steady
delay that grows in bursts. Delay from venue time to receipt on the
October–December 2026 test recordings, in ms:

| Trades of | Median | p90 | p99 |
|---|---|---|---|
| `HYPERLIQUID.BTCUSDCP` | 330 | 420 | 587 |
| `BINANCE.BTCUSDTP` | 127 | 133 | 140 |
| `BINANCE.ETHUSDTP` | 129 | 149 | 662 |
| `BITGET.BTCUSDT` | 59 | 91 | 105 |
| `BITGET.BTCUSDTP` | 57 | 87 | 121 |
| `BYBIT.BTCUSDTP` | 113 | 121 | 214 |
| `OKX.BTCUSDTP` | 93 | 94 | 201 |
| `OKX.MONUSDT` | 120 | 285 | 458 |

The other venues are refused:

- **Binance spot:** its 20-level partial book carries no venue time, only
  its trades do.
- **Coinbase:** its book's venue time is its publish time, a fixed offset
  from receipt to within about 1 ms, and its trades' match times come before
  the book messages that show them. An instrument never steps back in venue
  time, so those trades would be pushed forward to the book message before
  them, and Coinbase would match as on receive time.
- **Gate:** its OBU (Order Book Update) book's venue time stays at a steady ~47 ms delay while
  trades lag in bursts with earlier match times, so monotonic clamping pushes
  late trades forward to the book message before them, matching as on receive
  time.
- **Kraken:** its recordings' delay runs negative (a median of −10 ms on
  `KRAKEN.BTCUSD`) and drifts by tens of milliseconds within an hour, so its
  venue time disagrees with our clock.
- **Lighter:** some trades' venue time is seconds before they arrive (p99
  3.4 s on `LIGHTER.BTCUSDCP`), not when they matched.
- **On chain (Kuru, KURU2, Crystal, PENDLE, SLIPSTREAM, UNIV3, UNIV4) and HelloTrade:** an
  on-chain event's time is its block's whole second and its place in the block
  decides its order, and HelloTrade's replay does not read its venue time.
- **Extended:** deferred until multi-hour live recordings characterize clock
  stability across its 100 ms full-book, 10 ms BBO, and public-trades streams.
- **QFEX:** deferred because `level2` snapshots carry ~45 ms higher publish
  delay than real-time `trade` prints, so venue-time ordering can invert
  trade-vs-book arrival without further clock characterization.
- **Travix:** `v1_orderbook` frames carry no venue timestamp, and Travix has no
  simulator queue model until live book-vs-trade ordering is measured.
- **Polymarket:** book updates (`price_change` and post-trade `book`) lead
  `last_trade_price`, whose `timestamp` reflects its later publish time (~24 ms
  after match), so receive time is the common clock.
- **CDC, KuCoin, Upbit, PENDLE, SLIPSTREAM, and Databento:** market-data-only (no simulator queue
  model).

Replay holds the whole run's packets for a simulator on venue time, as it
does for a negative `fill_delta_vs_md_ms`. It loads them only through the
run's end, by receive time, so the simulator misses whatever the venue did
in the run's last moments that reached the recorder after the end: the
feed's delay in the table above, 0.1–0.3 s at the median and more in a
burst. A fill or reject in that window is not simulated.

## Submit, Cancel, Modify, And Fill Behavior

Submits ([GTC](../trading-primer.md#7-quant-jargon-cheat-sheet) — Good-Til-Canceled
resting limit — and IOC):

- Scheduled at `request.timestamp + submit_latency_to_md_ms`.
- Duplicate local order IDs are rejected.
- Post-only orders (maker-only limits) that would cross (immediately match
  against) real resting liquidity are rejected. These rejects feed the same
  submit-reject policy as live trading, so repeated rejects can block a side or
  stop the Strategy mid-replay; see
  [Submit Rejects](../architecture/prod-strategy-architecture.md#submit-rejects).
- Otherwise `Accepted` is emitted at visibility time, and the order is attached
  behind the last real order known at its price level.
- A crossing order matches real resting liquidity immediately at visibility
  time. An IOC then emits `Expired` for any unfilled remainder.

Cancels:

- For an order that is resting or pending submission, scheduled at
  `request.timestamp + cancel_latency_to_md_ms`.
- Arriving before a pending submit is visible: the submit is removed and
  `CancelAccepted` is emitted.
  The simulator takes such a cancel on any instrument. Strategy simulation
  never sends one on a Kuru, KURU2, or Coinbase instrument, because its
  runtime options give each simulated instrument its live venue's cancel rule
  (see [Order Management](order-management.md#one-cancel-in-flight)). Another
  harness gets the same rule only when it sets it.
- Unknown order at request time: `CancelRejected` immediately.
- Order gone before the cancel arrives: `CancelRejected` at cancel visibility
  time.
- An order that has fully filled is refused with the already-filled reason
  (`ORDER_ALREADY_FILLED_REASON`), as a live venue refuses it, so the order
  manager waits in `PendingFill` for the fill. Any other order that is not
  resting is refused as `unknown_simulated_order`.

Modifies (a new order with its own internal order ID and the old order's
exchange order ID) follow the instrument's venue, from the venue capability
table (`monte_core::venue_capabilities`):

- At visibility time the old order leaves the book (`CancelAccepted`) and the
  new one rests at the back of its price level (`Accepted`). A crossing
  replacement can match immediately.
- A post-only replacement that would cross is rejected. Where the venue does
  both or neither (Crystal, OKX, and venues without an order adapter)
  the old order stays resting: `CancelRejected` with the batch rollback reason,
  then `Rejected`. On KURU2, Hyperliquid, and Binance the old order is
  canceled anyway: `CancelAccepted`, then `Rejected`.
- If the old order is already gone (e.g. fully filled), only the new order is
  rejected, with `replaced order already left the book`.
- On a venue that pipelines modifies (Hyperliquid), a modify can name the new
  order of a modify not yet visible; it applies once that one has. Elsewhere
  the old order must be resting when the modify is sent.
- A cancel of the new order that arrives before the modify cancels both, and
  on Hyperliquid every order of a chain of pending modifies.

Fills are driven by market data:

- [Trades through](simulator-fill-model/README.md#trade-throughs) a simulated
  limit price fill eligible simulated orders.
- Trades at the order's price fill it once its queue attachment is no longer
  ahead of it.
- Order-by-order venues (Kuru, KURU2, Crystal): the simulated
  order queues behind the venue's named orders.
- Level venues (Binance, Bitget, Bybit, Coinbase, Gate, HelloTrade, Hyperliquid,
  Kraken, Lighter, OKX) send levels, as images of every level or as changes to
  the levels that moved. A simulated order keeps an estimate of the real
  quantity ahead of it:
  - Trades at its price take from that first.
  - A level drop that trades do not explain is a cancel, split by
    `level_cancel_ahead_exponent`; a rise joins behind.
  - On Coinbase, Gate, and Hyperliquid, whose book can show a trade before the
    trade arrives, a trade that follows the drop it explains takes the front of
    the queue instead.
  - A level an image stops reaching is out of view, not empty: it holds what it
    last showed, and an order on it keeps its queue place. A trade priced
    through it fills it only up to the trade's quantity.
  - Full rules and each venue's measurements:
    [Simulator Fill Model](simulator-fill-model/level-venues.md).
- Strategy simulation rejects a simulator on any other venue, including
  Databento.
- A fully filled order is removed from the simulator, along with its pending
  cancels.
- A passive fill pays the instrument's maker fee and any other fill its taker
  fee, in bps of the fill's notional (quote value, `price × quantity`).

## Batch And Multi-Instrument Simulation

- A simulation config sets `simulator` for one executable instrument or
  `simulators` for several. Each simulator owns the simulated book and pending
  requests of exactly one instrument.
- With several simulators, polled events are sorted by event timestamp before
  they reach the Strategy.
- In batch simulation, replay (one `VenueEventLoop`, one `MarketDataEngine`)
  and Signal evaluation are shared across cases. Each case has its own Strategy
  state, `OrderManager`, and simulator copy, so one case cannot consume another
  case's simulated liquidity.

## Outputs

Simulation prints a summary JSON, and writes whichever of `summary.json`,
`actions.csv`, `responses.csv`, `fills.csv`, and `states.csv` its output
names (from Python, always the summary); see
[Build A Strategy](../core-workflow/build-a-strategy.md#outputs).
What each action and response row contains, including stale responses, is in
[Post-Trade Analysis](../core-workflow/post-trade-analysis.md).

See also [Config Schema](../reference/config-schema.md) and the
[Simulator Fill Model](simulator-fill-model/README.md), the full queue and fill
rules.
