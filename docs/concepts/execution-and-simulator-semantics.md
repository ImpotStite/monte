# Execution And Simulator Semantics

Strategy simulation runs your Strategy unchanged — the same Signals, Actors,
and `OrderManager` as live trading — while the Rust exchange simulator stands
in for the venue, replaying recorded market data and answering with the same
`OrderEvent`s.

- **Replay timeline, not wall clock:** requests become visible after their
  configured [request latency](#latency-parameters), and fills are stamped from the market data that
  caused them (see [Venue Time](#venue-time) for venues that can match on
  venue time instead of receive time).
- **Fills come only from recorded market data:** passive orders fill from
  recorded trades once their queue ahead clears; crossing orders fill against
  visible liquidity.
- **Venue rules and rejects match live:** [venue rules](#venue-rules-in-simulation)
  determine when a Strategy can cancel or modify an order and what happens
  if a replacement is rejected.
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
- [Venue Rules In Simulation](#venue-rules-in-simulation)
  - [Post-only quotes](#must-a-quote-be-post-only)
  - [Early cancels](#can-a-cancel-precede-the-submit-acknowledgment)
  - [Modify support](#can-a-quoter-reprice-with-one-modify)
  - [Rejected modifies](#does-a-rejected-post-only-modify-leave-the-parent-resting)
  - [Fills in flight](#do-fills-in-flight-reduce-the-replacement-size)
  - [Pipelined modifies](#can-another-modify-target-a-pending-replacement)
- [Fills And Queue Priority](#fills-and-queue-priority)
- [Batch And Multi-Instrument Simulation](#batch-and-multi-instrument-simulation)
- [Outputs](#outputs)

## Simulation Loop

Each replay step:

1. Historical replay emits a market-data packet or `TimeClock` tick, or wakes
   at the simulator's next order event or the Strategy's next deadline.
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
  no packet or tick lands exactly on it, replay wakes at that time, so the
  Strategy answers an order event on the book it had then rather than on the
  next packet's. Replay wakes at most once per timestamp: requests with zero
  latency that keep answering each other wait for the next packet.
- Replay also wakes when a private update reaches the simulator. On venue
  time this is the venue timestamp. With negative `fill_delta_vs_md_ms` it
  is the receive timestamp minus the lookahead. A fill can then trigger a
  requote before the next trade, even when both public packets arrive later.
  A deadline belonging to another batch case alone does not run this case,
  and its order events keep reading the Signals as they were before it.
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

A request takes time to reach the venue, and its response takes time to come
back. While a cancel is on its way, for example, a trade can still fill the
order. Each simulated instrument's `latency_model` says how long these trips
take, so a simulation shows fills like that one.

```python
from monte.strategy import ConstantReceive, SimulatorConfig

SimulatorConfig(
    "KURU2.MONUSDC",
    ConstantReceive(alo_submit_ms=400, non_alo_submit_ms=400, cancel_ms=400),
)
```

There are three latency models. Each also sets the clock the simulator matches
orders on, so the choice affects fills as well as delays:

| Model | JSON `type` | Matches on | A request's latency runs to |
| --- | --- | --- | --- |
| `ConstantReceive` | `"constant_receive"` | The time the recorder received each update | The market data showing its effect |
| `ConstantVenue` | `"constant_venue"` | The [venue's own time](#venue-time), where the recording has it | The venue stamping it |
| `RecordedVenue` | `"recorded_venue"` | The venue's own time | The venue stamping it, from [recorded samples](#recorded-latency) that vary over the run |

Start with `ConstantReceive`, which works on every simulated venue. Use
`ConstantVenue` when the recording has reliable venue timestamps and the delay
from the venue to the recorder varies. [Venue Time](#venue-time) explains what
to check first.

Use `RecordedVenue` instead of `ConstantVenue` when you have
[recorded latency](#recorded-latency) for the run.

Measure each request latency from the Strategy sending the request. Use integer
milliseconds. In the two constant models, every field but `fill_delta_vs_md_ms`
is required, so use `0` explicitly for no latency.

| Field | Model | Meaning |
| --- | --- | --- |
| `alo_submit_ms` | both constant models | An ALO (Add Liquidity Only, `post_only: true`) submit. |
| `non_alo_submit_ms` | both constant models | Any other submit: an IOC (immediate-or-cancel), or a non-ALO GTC (good-til-canceled) even if it rests. |
| `cancel_ms` | both constant models | A cancel. |
| `fill_delta_vs_md_ms` | `ConstantReceive` | From the market data that causes a fill to the Strategy receiving the fill. Defaults to `0`, and may be negative. |
| `response_ms` | `ConstantVenue` | From the venue stamping a response (an ack, reject, cancel response, or fill) to the Strategy receiving it. |

**Include speed bumps.** Some venues hold certain requests back before matching
them, to protect resting orders. Monte does not add these speed bumps, so
include them in each latency. For example, with `ConstantVenue` and 50 ms to
reach the venue:

| Venue | `alo_submit_ms` | `non_alo_submit_ms` | `cancel_ms` |
| --- | --- | --- | --- |
| Lighter Premium (+140 ms on non-ALO) | 50 | 190 | 50 |
| Lighter Standard or Plus (+300 ms on non-ALO and cancels) | 50 | 350 | 350 |
| QFEX (+500 ms on non-ALO) | 50 | 550 | 50 |

`ConstantReceive` latencies run on to the market data, so they also include the
delay from the venue to the recorder. If that delay is 100 ms, add 100 ms to
every number above: Lighter Premium becomes 150, 290 and 150.

**Fill delta.** On receive time nothing says when the venue filled an order, so
`fill_delta_vs_md_ms` times the fill from the market data that shows it:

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
  - Each request latency must be `>= -fill_delta_vs_md_ms`,
    or the simulator rejects the config. This keeps requests sent at public
    time `t` from changing exchange state inside the already-processed
    lookahead window.
  - Fill timestamps are clamped to the order's acceptance timestamp: fills can
    precede public market data, not the order's acceptance.

**A modify** takes the longer of the replacement's submit latency and the cancel
latency. With 5 ms ALO, 50 ms non-ALO and 10 ms cancel, an ALO modify takes
10 ms and a non-ALO modify takes 50 ms. A pipelined modify also waits for its
parent. There is no separate modify setting.

The other simulator settings are:

| Field | Default | Meaning |
| --- | --- | --- |
| `level_queue_model` | `PowerQueue()` | On a level venue, how much of a level is ahead of a simulated order. `PowerQueue` and `RiskAverseQueue` join behind the quantity shown and split unexplained cancellations; see [Cancels](simulator-fill-model/level-venues.md#cancels). `PendleFrontQueue`, on PENDLELOB only, joins in front of it; see [Pendle LOB](simulator-fill-model/level-venues.md#pendle-lob-apy-keyed-levels). |
| `fill_on_book_cross` | `True` | On a level venue, whether a book message showing the other side at or through a resting order fills it before any trade reaches it. See [Turning book cross fills off](simulator-fill-model/level-venues.md#turning-book-cross-fills-off). |
| `account_type` | `"premium"` (Lighter only) | Sets the default fee tier. It does not change latency. |
| `order_entry_mode` | `"single_key"` | Use `"split_maker_taker"` on Lighter Premium to simulate separate API keys. |

Lighter handles each API key's requests in the order they were sent. In
`split_maker_taker` mode ALO orders and their cancels can pass an earlier
IOC. Cancels of non-ALO orders still queue behind them.
Default fees also follow the tier (`0.4 bps maker / 2.8 bps taker`
for `"premium"`, `0 / 0 bps` for `"standard"`, `1.5 / 1.5 bps` for `"plus"`)
unless `fees_bps` overrides them.

Choosing values:

- Zero submit and cancel latency: an optimistic event-ordering smoke test.
- Positive submit and cancel latency: the Strategy experiences queue risk
  (arriving later and joining further back in line) and cancellation risk
  (getting filled while a cancel is in flight) on the replay timeline.

### Moving Older Configs

Simulator configs written before `latency_model` are refused. Move each old
setting as follows:

| Old setting | New setting |
| --- | --- |
| `clock: "receive"`, or no `clock` | `ConstantReceive` |
| `clock: "venue"` | `ConstantVenue` |
| `submit_latency_ms` or `submit_latency_to_md_ms` | Both `alo_submit_ms` and `non_alo_submit_ms`, plus any Lighter speed bump |
| `alo_submit_latency_ms`, `non_alo_submit_latency_ms` | `alo_submit_ms`, `non_alo_submit_ms`, with the same values |
| `cancel_latency_ms` or `cancel_latency_to_md_ms` | `cancel_ms`, plus any Lighter speed bump if the config used a shared submit latency |
| `fill_delta_vs_md_ms` | The same name, inside `ConstantReceive` |
| `response_latency_ms` | `response_ms`, inside `ConstantVenue` |

**On Lighter, a shared submit latency used to add the speed bumps for you.**
Copying the old number across makes simulated orders arrive too early, with no
error. To keep the same timing on a Premium account, add its 140 ms to non-ALO
submits:

```python
# Before: Monte added 140 ms to non-ALO submits.
SimulatorConfig("LIGHTER.BTCUSDCP", submit_latency_ms=50, cancel_latency_ms=50)

# After: include it yourself.
SimulatorConfig(
    "LIGHTER.BTCUSDCP",
    ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=190, cancel_ms=50),
)
```

On Standard and Plus, add 300 ms to both non-ALO submits and cancels.

`--live-sim` does not use `latency_model`, but its `--sim-config` files need
[a similar change](../operations/live-strategies.md#moving-older-sim-config-files).

Configs that set a queue model as a string are refused too. Each model is now
an object with its own parameters:

| Old Python setting | New Python setting | New JSON setting |
| --- | --- | --- |
| `level_queue_model="power"`, `level_cancel_ahead_exponent=3` | `level_queue_model=PowerQueue(cancel_ahead_exponent=3)` | `"level_queue_model": {"type": "power", "cancel_ahead_exponent": 3}` |
| `level_queue_model="risk_averse"` | `level_queue_model=RiskAverseQueue()` | `"level_queue_model": {"type": "risk_averse"}` |

The JSON form is the same in `--sim-config` files. A config that sets neither
needs no change.

### Recorded Latency

A fixed latency treats every moment alike, but real latency often spikes when
a market gets busy. That is also when a resting order is most likely to be
filled at a price the Strategy was trying to leave. Suppose a Quoter sends a
cancel and a trade reaches its price 50 ms later. At a fixed 20 ms the cancel
wins. If the cancel took 80 ms at that moment, the order fills.

`RecordedVenue` replays latency that varies over the run. It takes samples for
any of four legs:

| Leg | Sample time | Latency |
| --- | --- | --- |
| `alo_submit` | The Strategy sends a post-only submit | Until the venue stamps it |
| `non_alo_submit` | The Strategy sends an IOC or other submit | Until the venue stamps it |
| `cancel` | The Strategy sends a cancel | Until the venue stamps it |
| `response` | The venue stamps an ack, reject, cancel response, or fill | Until the Strategy receives it |

```python
from pathlib import Path

from monte.strategy import RecordedVenue, SimulatorConfig

SimulatorConfig(
    "BYBIT.BTCUSDTP",
    RecordedVenue.from_csv(
        Path("latency.csv"),
        # This Strategy sends only post-only orders, so has no samples of others.
        fallback_non_alo_submit_ms=45,
    ),
)
```

The CSV has one row per sample, with times and latencies in nanoseconds. Without
your own order timestamps, [`feed_replay --latency-csv`](../core-workflow/feed-replay.md#measure-feed-delay)
estimates one from a recording:

```text
leg,departure_ns,latency_ns
alo_submit,1792981820000000000,45000000
cancel,1792981820000000000,45000000
cancel,1792981821000000000,80000000
response,1792981820045000000,5000000
```

- **A leg without samples needs a fallback:** `fallback_alo_submit_ms`,
  `fallback_non_alo_submit_ms`, `fallback_cancel_ms` or `fallback_response_ms`,
  a fixed latency in milliseconds. A leg with samples ignores its fallback.
- **Between samples, latency is interpolated.** Before the first sample and
  after the last, the nearest one holds. A long gap between a fast and a slow
  sample therefore replays as a gradual slowdown that may not have happened.
- **A message never overtakes an earlier one of its leg.** If latency falls
  from 100 ms to 5 ms within 10 ms, the later message arrives with the earlier
  one. Messages that would arrive after that keep their own latency. Different
  legs can pass each other, as with fixed latencies.
- **Include speed bumps** in samples and fallbacks, as in every latency model.
- **Each sampled leg needs a sample between `start_ns` and `end_ns`,** so
  samples of another session are refused.
- **Samples run to and from the venue's stamps.** Any offset between the host's
  clock and the venue's is part of the latency, as for fixed values.

## Venue Time

Most venues stamp each event when their matching engine handles it, then
publish it, and the recorder receives it some time later. On receive time
(`ConstantReceive`), a request's latency runs to the market data that shows its
effect, so it carries the noise of the market data path too. On venue time
(`ConstantVenue` or `RecordedVenue`), the simulator matches as the venue did:

- **The simulator matches on the venue's time.** Before the Strategy handles
  anything at time `t`, the simulator has applied every update the venue
  stamped at or before `t`, received yet or not. The Strategy still sees each
  packet at its receive time, so the simulator usually runs ahead of the
  Strategy's books.
- **Request latencies run to the venue stamping the request.** A submit sent
  at `t` reaches the venue at `t` plus its ALO or non-ALO delay, between the
  updates the venue stamped either side of it. The same goes for cancels and
  modifies. Our clock is taken to agree with the venue's, so any steady
  offset between them is part of the latency.
- **Every response reaches the Strategy `response_ms` (or its
  [recorded latency](#recorded-latency)) after the venue
  stamps it.** A fill is stamped when the venue's trade was, so with a
  response latency shorter than the market data's delay the Strategy hears
  of its fill before the public trade, and can requote on a book that does
  not yet show it, as live.
- **There is no fill delta**, since `response_ms` times fills like every other
  response.

What "venue time" is depends on the venue. Replay reads it from each
archived row's `timestampNs` (see the
[market data spec](../reference/market-data-spec/README.md#clock-field-per-venue)):

| Venue | Venue time |
|---|---|
| ATLAS | Book and trade timestamps in milliseconds, including BBO `T`. |
| Based | Matching engine time (`T`) for book changes and trades. |
| CDC | Book last update (`tt`, falling back to `t`) and trade time (`t`). |
| KuCoin | Matching engine time (`d.M`) in nanoseconds. |
| Travix | Trade `timestamp` only. Untimed book changes between trades inherit the last trade time. |
| Upbit | Snapshot `timestamp` and execution `trade_timestamp`. |
| Binance perps | Trades: trade time (`T`). Book: transaction time (`T`), the last change in the message. |
| Bitget | Book: matching engine time (`data[].ts`, ms). Trades: trade fill time (`data[].T`, ms). |
| Bybit | Book: matching engine time (`cts`). Trades: trade time (`T`). |
| Hyperliquid | Each message's `time`, in ms. |
| Lighter | Book updates use `last_updated_at`. Trades use `transaction_time`. Both can fall back to message or receive time. |
| OKX | Trades: trade time (`ts`). Book: the book message's `ts`, when it was generated. |

Where a venue time is a publish time rather than a matching engine time, it
still leaves out the trip to the recorder, but not the venue's own publish
delay. A Binance perp book message batches up to 100 ms of changes under the
time of the last one, so its earlier changes are stamped late, never early.

Rows without a venue time keep the clock moving rather than jumping it:

- **A row has no venue time when its `timestampNs` equals its receive time**,
  which is what a recorder writes when the venue sent none, as on its own
  minute book images.
- **An untimed empty book that marks a lost feed clears liquidity at receive
  time.** Backdating the loss would remove liquidity from earlier simulated
  orders. The simulator treats an untimed empty snapshot as a loss unless
  it is explicitly tagged as a recorder image. Nonempty minute images and
  tagged recorder images follow the rule below.
- **Kalshi venue snapshots without a timestamp take receive time.** A
  recovery snapshot can restore liquidity only once it arrives. Tagged
  recorder minute images still inherit the preceding update's time.
- **Other untimed updates take the venue time of the update before them** on their
  instrument: a minute image shows the book as of the update before it.
  Before an instrument's first venue time it takes that one, or its receive
  time if earlier. An instrument with no venue time at all stays on receive
  time.
- **An instrument never steps back in venue time,** so the simulator takes
  each instrument's updates in the order they were received. The
  [level venue measurements](simulator-fill-model/level-venue-measurements.md)
  of how trades are ordered against the book messages that show them were
  made in that order.

You can use `ConstantVenue` or `RecordedVenue` for any instrument with a
simulator fill model whose replay can supply `venue_timestamp_ns` on at least one stream
(`monte_simulator::supports_venue_time`). This check applies to the feed,
so even a recording with no timed updates can pass it. On-chain replay and
HelloTrade supply no separate venue timestamps, and PENDLELOB is excluded:
its fills are stamped with block time, but its book snapshots have no venue
timestamp.

Check your recording for timestamp coverage, clock drift, and differences
between book and trade timestamps before interpreting fills. Venue time can
help when the delay from the venue to the recorder varies. A steady delay is a
latency that receive time already models: a negative `fill_delta_vs_md_ms`
delivers a fill ahead of the trade that caused it. The venues in the table below stamp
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

On **Lighter**, the first trade batch can include recent trades from before
the subscription. In the 2026-10-26 `LIGHTER.BTCUSDCP` recording, all 50
trades delayed by more than a second arrived in the first batch and predated
the initial book snapshot. Including them raised the p99 delay from 142 ms
(710 subsequent trades) to 3.4 s (760 trades). The simulator keeps replay
order and clamps these trades to the latest book update's venue time.

Some feeds need particular care when interpreting venue time:

- **Binance spot:** trades carry venue time, but the 20-level partial book
  does not. Between trades, untimed book updates inherit the last venue time.
- **Coinbase:** its book's venue time is its publish time, a fixed offset
  from receipt to within about 1 ms, and its trades' match times come before
  the book messages that show them. An instrument never steps back in venue
  time, so those trades would be pushed forward to the book message before
  them, and Coinbase would match as on receive time.
- **Gate:** its OBU (Order Book Update) book's venue time stays at a steady ~47 ms delay while
  trades lag in bursts with earlier match times, so monotonic clamping pushes
  late trades forward to the book message before them, matching as on receive
  time.
- **[Kalshi](../venues/market-data/kalshi.md)** mixes millisecond updates,
  send-time snapshots and potentially second-resolution Event trades. Use
  receive time until a live recording verifies that book and trade delays
  are comparable and stable.
- **Kraken:** its recordings' delay runs negative (a median of −10 ms on
  `KRAKEN.BTCUSD`) and drifts by tens of milliseconds within an hour, so its
  venue time disagrees with our clock.
- **Extended:** check clock stability across its 100 ms full-book, 10 ms BBO,
  and public-trades streams.
- **QFEX:** `level2` snapshots carry ~45 ms higher publish delay than
  real-time `trade` prints. A snapshot can arrive after a trade with a later
  venue timestamp, so the simulator clamps the snapshot to that trade's time.
- **Polymarket:** `last_trade_price.timestamp` reflects publish time, about
  24 ms after the book update that shows the match.

When every simulator uses venue time, matching and strategy replay both
stream 60-second receive-time windows from `init_ns`. Each simulated
instrument in the requested feed list has its own matching reader, which
can read ahead of the strategy independently. Equal venue timestamps keep
replay order, including file order within each feed and window.

If the first nonempty window has no venue timestamp, matching may scan
ahead and reopen that feed to apply the initial timestamp rule without
holding the entire untimed prefix in memory. A mix of venue and
receive clocks or a receive-time simulator with negative
`fill_delta_vs_md_ms` still buffers all feeds.

Venue-time replay reads through the run's end by receive time, so the
simulator misses whatever the venue did
in the run's last moments that reached the recorder after the end: the
feed's delay in the table above, 0.1–0.3 s at the median and more in a
burst. A fill or reject in that window is not simulated.

## Submit, Cancel, Modify, And Fill Behavior

To understand why a quote stayed on the book, first check when the request
[became visible](#latency-parameters). Then check the venue rules below.
For example, a rejected replacement can leave the old order available to
fill on OKX but remove it on Binance.

### How requests change the book

- **Submit.** A good-til-canceled (GTC) limit order can rest until it fills
  or is canceled. An immediate-or-cancel (IOC) order takes what it can at
  its limit price or better and expires any remainder. The simulator rejects
  duplicate local order IDs. At visibility it emits `Accepted` for a valid
  order, matches any crossing quantity against visible liquidity and queues
  any resting remainder behind existing orders at that price.
- **Cancel.** A cancel of a resting or pending order takes effect after the
  cancel delay. An unknown order gets `CancelRejected` immediately. If the
  order disappears in transit, the rejection comes at visibility. A fully
  filled order gets `ORDER_ALREADY_FILLED_REASON` so the order manager can
  wait in `PendingFill` for the fill report. Other missing orders get
  `unknown_simulated_order`.
- **Modify.** One request replaces the old order (the parent) with a new
  order (the child). On success the simulator emits `CancelAccepted` for the
  parent and `Accepted` for the child. The child gets a new internal order ID,
  keeps the simulated exchange order ID and loses the parent's queue priority.
  It can match immediately. If the parent has already left the book, the
  simulator rejects only the child with `replaced order already left the book`.

## Venue Rules In Simulation

Strategy validation, the order manager and the exchange simulator use
`monte_core::venue_capabilities` to answer different questions. The sections
below name each rule so you can look up another venue in the same table.
[Order Management](order-management.md) explains how the Strategy tracks
orders while it waits for responses.

### Must a quote be post-only?

A post-only order may add liquidity but cannot immediately trade against a
resting order. A Quoter, the Actor that maintains resting quotes, defaults to
`post_only: false`. On Crystal, UNIV3 and UNIV4, `requires_post_only` makes
`post_only: true` mandatory for a Quoter.

Even where the setting is optional, a post-only submit that would cross
when it reaches the book is rejected. Repeated rejects can block a side or
stop the Strategy mid-replay under the same
[submit-reject policy](../architecture/prod-strategy-architecture.md#submit-rejects)
as live trading.

### Can a cancel precede the submit acknowledgment?

On venues with `client_order_ids`, such as Binance and Hyperliquid, Monte
can name the order as soon as it sends it. If a cancel reaches the simulator
before the submit, the simulator removes the pending submit and emits
`CancelAccepted`. The order never rests.

On venues such as Kuru, KURU2, Coinbase and Kalshi, the Strategy must first
receive the venue order ID in the acknowledgment. The order can fill while
the Strategy waits. The [order manager](order-management.md#one-cancel-in-flight)
enforces this restriction. A harness calling the simulator directly can send
an early cancel on any instrument.

### Can a Quoter reprice with one modify?

The `modify` capability controls whether a Quoter can use
`price_change_mode: modify`. Config validation checks this before replay.

| Support | Examples | Quoter setting |
| --- | --- | --- |
| Supported | Binance, Hyperliquid, OKX, Kalshi, Based perpetuals | `modify` is available |
| Post-only only | KURU2 | `modify` requires `post_only: true` |
| Unfilled orders only | QFEX | `modify` is available, but a partially filled order cannot be modified |
| Unsupported | Kuru, Coinbase, Lighter, Based Spot | Use `cancel_then_submit`, `cancel_and_submit` or `submit_then_cancel` |

If a modify reaches QFEX after its order has partially filled, the simulator
rejects it as an unexpected reject and the parent keeps resting. Repeated
rejects can block a side under the
[submit-reject policy](../architecture/prod-strategy-architecture.md#submit-rejects).
If the fill is already known, the live adapter refuses the modify before
sending it. The simulator refuses it one modify latency later.

If the Strategy cancels the child before it learns of the refusal, the cancel
ends the parent when it arrives, because the two share a client order ID. The
parent then ends as `Expired`, since the Strategy never canceled it directly.

Based has an additional instrument check that rules out Spot. For venues
without an order adapter the capability table defaults to allowing modifies.
The instrument still needs a supported simulation model.

### Does a rejected post-only modify leave the parent resting?

If the child would cross at visibility, `rejected_modify_keeps_parent`
determines whether the parent can still fill. This rule assumes the parent
is still resting and the child has quantity left to place.

| Parent outcome | Examples | Events in order |
| --- | --- | --- |
| Keeps resting | Crystal, Kalshi, OKX, Based perpetuals, venues without an order adapter | `CancelRejected` with the batch rollback reason, then `Rejected` |
| Canceled | KURU2, Hyperliquid, Binance, Extended | `CancelAccepted`, then `Rejected` |

### Do fills in flight reduce the replacement size?

Suppose a Quoter asks to rest 5 units and the parent fills 3 before the
modify arrives. On Kalshi, OKX, Binance USD-M and Based perpetuals,
`modify_total_rule` makes the request specify a total including fills.
The simulator adds fills already known at send time to the requested size.
If the 3 units were unknown at send time, only 2 rest. If the Quoter already
knew about them, all 5 rest. Binance Spot cancels and places a separate
order, so it requests 5 in either case.

If the parent is still resting but its cumulative fills have reached the
new total, the venue determines how the modify ends.

| Venue | Fills equal the total | Fills exceed the total |
| --- | --- | --- |
| Kalshi | Child accepted, then expired | Child rejected, parent keeps its remaining size |
| OKX | Child accepted, then expired | Child accepted, then expired |
| Binance USD-M, Based perpetuals | Parent canceled, child rejected | Parent canceled, child rejected |

### Can another modify target a pending replacement?

Hyperliquid allows [pipelined modifies](order-management.md#pipelined-modifies)
through `modify_pipelining`. The Strategy can send a second modify naming the
first child before the first modify is acknowledged. The simulator applies
the second modify only after the first becomes visible. Elsewhere the
Strategy waits for the replacement to rest before modifying it again.

A cancel targeting the child that arrives before the modify cancels both
parent and child. On Hyperliquid it cancels the entire pending chain.

## Fills And Queue Priority

Market data determines which resting orders fill. The
[Simulator Fill Model](simulator-fill-model/README.md) describes the
supported instruments and how the simulator estimates the quantity ahead
of each order.

- [Trades through](simulator-fill-model/README.md#trade-throughs) a simulated
  limit price fill eligible simulated orders.
- Trades at the order's price fill it once its queue attachment is no longer
  ahead of it.
- On order-by-order venues such as Kuru, KURU2 and Crystal, the simulated
  order queues behind the venue's named orders.
- Level venues such as Binance and OKX send snapshots or changes to the
  quantity at each price. A simulated order keeps an estimate of the real
  quantity ahead of it.
  - Trades at its price take from that first.
  - A level drop that trades do not explain is a cancel, split by
    `level_queue_model` (default `PowerQueue()`); a rise joins behind.
  - On feeds where the book can update before the trade arrives, the
    simulator can match a later trade to the earlier drop and take that
    quantity from the front of the queue.
  - A level an image stops reaching is out of view, not empty: it holds what it
    last showed, and an order on it keeps its queue place. A trade priced
    through it fills it only up to the trade's quantity.
  - On PENDLELOB, only a trade fills a resting order. A limit order that
    crosses the book rests, and only an IOC takes the levels.
  - Full rules and each venue's measurements:
    [Simulator Fill Model](simulator-fill-model/level-venues.md).
- Strategy simulation rejects instruments without a supported model, including
  Databento instruments.
- A fully filled order is removed from the simulator, along with its pending
  cancels.
- A passive fill pays the instrument's maker fee and any other fill its taker
  fee, in basis points of the fill's notional (quote value, `price × quantity`).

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
- Each case matches its solo run exactly, whatever the other cases read. A
  packet runs only the cases that read its feed, and a clock tick only those
  with a `TimeClock` of that interval. Signals that react to every event, such
  as `TimeLag`, are computed separately for each group of cases that takes the
  same events; see
  [the invariant](../checklists/simulator-invariants.md#does-each-batch-case-match-its-solo-run).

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
