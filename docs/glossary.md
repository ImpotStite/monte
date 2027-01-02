# Glossary

The repo's canonical vocabulary, for anyone writing code, docs, config, or
commit messages. Use these terms; do not introduce synonyms.

> **Looking for general trading terms** (`bps`, `BBO`, `spread`, `edge`,
> `skew`, `IOC`, `maker/taker`, `markout`, `drawdown`)? See the
> [Quant Jargon Cheat Sheet](trading-primer.md#7-quant-jargon-cheat-sheet) in
> the [Trading & Market-Making Primer](trading-primer.md).

- Each entry's "Replaces:" line lists names it supersedes. Much code still uses
  them, so these lines double as a migration map.
- Names persisted outside the repo (on-disk archive paths, Postgres columns,
  NATS subjects, CSV headers, systemd units) are renamed only with a migration.
  Until then, docs use the canonical term and note the persisted name once.

## Contents

- [Market Data Recording](#market-data-recording)
- [Venues And Instruments](#venues-and-instruments)
- [The Engine](#the-engine)
- [Activities: Replay Vs Live](#activities-replay-vs-live)
- [Strategies And Actors](#strategies-and-actors)
- [Strategy Status](#strategy-status)
- [Orders](#orders)
- [Hosts](#hosts)
- [Tools And UIs](#tools-and-uis)
- [Tests](#tests)
- [Naming Conventions](#naming-conventions)

## Market Data Recording

- **Recorder**: the long-running process, one per venue (one per category for
  Binance, Bitget, Bybit, Gate, KuCoin, and OKX, and one per Databento
  `(dataset, schema)` subscription),
  that subscribes to a venue, writes segments, and publishes the live stream.
  **Recording** is what it does.
  - In code: the `recorder` program in `market_data_recorder`, which takes the
    venue as its argument. The deployment config names each one
    `<venue>_recorder`. They run as `monte-recorder-<venue>.service` units
    (`monte-recorder-<venue>-spot` and `-perp` for those six) listed under
    `recorders` in that config.
  - Replaces: listener, capture writer, capture service, market data writer,
    feed writer, `*_market_data_writer`, and, for Kuru,
    `kuru_historical_market_data_writer`
    (production runs these as recorders), the `market_data_archive` crate, the
    `capture_services` deployment key, and `monte-capture-<venue>` units.
    Retire "capture" entirely; it also named the research tool now called
    [signal sampling](#activities-replay-vs-live).
- **Backfill**: a bounded run that records a past time range. A backfill writes
  the same segments a recorder would. Never use it for a process that follows
  the chain head. On-chain venues backfill by running their recorder with
  `END_BLOCK`; Databento and Pyth Pro have separate `databento_backfill` and
  `pyth_backfill` for their historical APIs.
  - Replaces: backpopulate, historical writer.
- **Follow**: a recorder keeps tailing new data instead of stopping at an end
  block or time.
  - Replaces: "live mode" in the on-chain recorders (`END_BLOCK` omitted,
    `FOLLOW=true`).
- **Segment**: one archive file for one instrument and one stream, covering one
  window.
  - Replaces: archive file, Avro file, window file, partition (for a file).
- **Window**: the UTC-aligned time range a segment covers, `SEGMENT_SECONDS`
  long (900 in production). Fields are `segment_start_ns` and `segment_end_ns`.
  - Replaces: `window_start_ns`/`window_end_ns`, `start_ns`/`stop_ns` for
    segment bounds.
- **Partition**: a catalog day: venue, symbol, and UTC date. Use it for nothing
  else.
- **Market directory**: the directory holding one market's segments for one
  stream, such as `crystal/incremental/0x.../`, under which the date directories and
  segments sit. Not a partition, which is a catalog day.
  - Replaces: partition (for this directory).
- **Stream**: one kind of data a recorder writes for an instrument. Each venue
  has an **event stream** (order or level changes, trades) and, for
  order-by-order venues, a **snapshot stream** (a book snapshot every minute).
  On-disk directory names differ by venue (`incremental`, `order_events`,
  `events`; `snapshot`, `orderbook_snapshots`) and are not renamed.
  - Replaces: dataset, `DatasetSpec`, `dataset_kind`, `source_stream`, channel.
    `channel` in the catalog is always `default` and carries no meaning; on
    the live stream see **Proposed channel**.
- **Book snapshot**: a full book image, written by a recorder to its snapshot
  stream. **Venue snapshot**: a full book image the venue sends. Always qualify
  "snapshot"; never use it for test outputs.
- **Segment spool**: the directory where recorders announce finalized segments
  (`MARKET_DATA_SEGMENT_SPOOL`).
- **Segment index**: the Postgres table `market_data_segments`, filled from the
  spool by `monte-spool-ingest`.
  - Replaces: metadata catalog, Postgres index, segment database.
- **Colo**: a location an installation runs servers in, such as a data
  center or cloud region, named by a short abbreviation (ideally three
  letters, such as `fal` for Falkenstein or `tok` for Tokyo) listed in the
  control repo's `deploy/colos.csv`. Each colo's recordings are a separate
  copy, under its own trees:
  `{colo}/market-data/v1/` and `{colo}/catalog/v1/` in object storage,
  `/data/market_data/{colo}` and `/data/monte-catalog/{colo}` on disk. Every
  segment index row names its colo, and replay always names the colo it reads.
  See [Colos](architecture/segment-index.md#colos).
- **Catalog**: one colo's local manifest tree (`catalog.py`,
  `/data/monte-catalog/{colo}`).
  Not the segment index.
- **Upload**: copying segments to object storage. The unit is currently
  `monte-catalog-upload`; it uploads segments, not the catalog.
- **Live stream**: normalized market data a recorder publishes on NATS.
  - Replaces: live feed, live publication, feed publisher.
- **Proposed channel**: the live stream an on-chain recorder publishes from
  proposed blocks, on NATS subjects ending `.proposed`, beside the finalized
  `default` channel. A strategy opts in with `onchain_blocks` in
  `runtime.json`. Every other channel is `default`.
- **Resync**: the proposed channel replacing its book with the finalized one,
  on a new publisher session, after an abandoned proposal. Consumers re-seed
  from it.
- **Envelope**: one message a recorder publishes on the live stream: its
  metadata (`LiveEnvelopeMeta`: exchange, instrument, channel, publisher
  sequence and session, timestamps) and the updates it carries. A consumer that
  cannot parse one drops it, which holds that feed invalid.
- **Checkpoint**: a recorder's resume state on disk. Not a book snapshot.

## Venues And Instruments

- **Venue**: a place that lists instruments and accepts orders: Kuru, Crystal,
  Coinbase, and so on.
  - Replaces: exchange (in new code and prose), source (for a venue). Persisted
    names keep `exchange` (Postgres, NATS, catalog paths).
- **Kuru**: the first Kuru spot protocol on Monad, venue `KURU1`, as in
  `KURU1.MONUSDC`. **Retired**: nothing trades it and its recorder no longer
  runs. **KURU2** is the second-generation protocol that replaced it on the
  same markets. Kuru's archived segments still replay, so its parsers and venue
  adapter stay. Write new code against KURU2.
  - Exception: introductory prose for readers outside the repo, such as the
    top of `docs/README.md`, may write **Kuru (KURU2)**, since Kuru is the
    name the venue is known by. Everywhere else, KURU2 means the current
    protocol and Kuru the retired one.
  - Replaces: `KURU` as the venue ID. Everything persisted before the rename
    keeps `KURU` (segment headers, sidecars, OCF metadata, archive and catalog
    paths, segment index and stats rows, old configs). Readers accept it and
    read it as `KURU1`, and the Data Dashboard shows it as `KURU1`; see
    `RENAMED_VENUES` in `crates/core/src/lib.rs`. A runtime config cannot
    trade it: the venue types `Kuru1` and `Kuru` are refused.
- **Kuru Relay**: Kuru's hosted service that sends KURU2 orders for a delegated
  trading EOA and pays their gas. The EOA signs each action as a
  **trading-wallet intent** (EIP-712, `KuruTradingWallet` domain); Relay checks
  it and broadcasts the transaction. KURU2's default order entry. Each strategy
  then has an **owner key**, which owns the AccountCore root account holding its
  funds, and a separate **trading key** (`STRATEGY_PRIVATE_KEY`), which the
  owner grants `TRADE` and which only signs intents.
- **Pyth Pro**: Pyth's aggregated price feed (formerly Pyth Lazer), venue
  `PYTH`. Not a venue we trade on: each instrument is one feed's aggregate of
  publisher prices, named by its dotted Pyth symbol (`PYTH.METAL.XAUUSD`).
- **Databento**: the market data vendor we record US equities from. It is not
  a venue we trade on. Composite `EQUS.MINI` uses venue `DB` (`DB.EQUSM.ANT`);
  single-exchange feeds put the exchange ISO MIC first (`XNAS`, `ARCX`, `BATS`,
  `XNYS`, `IEXG`, `EDGX`) with a Databento schema namespace (`DBMBP1`,
  `DBCMBP1`, `DBMBP10`, `DBMBO`), so one share recorded from multiple
  subscriptions is multiple instruments: `DB.EQUSM.ANT`, `XNAS.DBCMBP1.ANT`,
  `XNAS.DBMBP10.ANT`, and `XNAS.DBMBO.ANT`.
  - Replaces: `DATABENTO` as the venue ID. Unlike `KURU`, the archive was
    rewritten to the new names, so nothing persisted keeps the old one.
- **UNIV4**, **UNIV3**, and **SLIPSTREAM**: concentrated-liquidity AMM pools
  on supported EVM chains — Uniswap v4 (`UNIV4`), Uniswap v3 (`UNIV3`), and
  Aerodrome/Aero Slipstream (`SLIPSTREAM`), as in `UNIV4.143.MONUSDC_500`
  (chain ID + fee in pips, where `1 pip = 1e-6` so `500 = 0.05%`) or
  `SLIPSTREAM.99901.HYPEUSDC_100` (chain ID + `tickSpacing`). We record all three
  for market data and trade `UNIV3`/`UNIV4`
  via `MonteClmmExecutor`. A pool has no orders, so its book is drawn from its
  liquidity, one level per tick, each level carrying the **curve range** it
  covers; see [Uniswap v4 market data](venues/market-data/univ4.md) and
  [Slipstream market data](venues/market-data/slipstream.md).
- **PENDLE**: Pendle V2 yield-tokenization AMM markets on supported EVM chains
  (currently Monad `143`), projecting each pool's logit-curve state into coupled
  Principal Token (`PT`) and Yield Token (`YT`) books quoted in the SY's
  `accountingAsset`, as in `PENDLE.143.PT_SUSDE_28JAN2027_9BF15C` and
  `PENDLE.143.YT_SUSDE_28JAN2027_9BF15C`; see
  [Pendle market data](venues/market-data/pendle.md).
- **PENDLELOB**: off-chain Pendle limit order books on Pendle V2 markets,
  pairing `PT` and `YT` books quoted in the SY's `accountingAsset`, as in
  `PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C`; see
  [Pendle LOB market data](venues/market-data/pendle-lob.md).
- **Instrument**: one tradable book on one venue. Its **instrument ID** is
  `VENUE.SYMBOL`, for example `KURU2.MONUSDC`.
  - Replaces: market (as a synonym), pair, product.
- **Execution book**: the book an instrument's orders execute against, named by
  the instrument ID its market data arrives under. Today every instrument is
  its own. The exchange simulator also allows several instruments to share one,
  and so its liquidity, for a venue that matches them together.
  - In code: `monte_core::execution_book`.
- **Symbol**: the canonical part of an instrument ID after the first dot, for
  example `MONUSDC`. Never the full instrument ID, and never the venue's own
  spelling. A dot inside a symbol separates a **namespace** from the rest:
  a Hyperliquid builder dex, as in `HYPERLIQUID.XYZ.TSLAUSDCP` (symbol
  `XYZ.TSLAUSDCP`), or a Databento subscription, as in `DB.EQUSM.SPY` or
  `XNAS.DBMBP10.SPY`. Split an
  instrument ID on its first dot only: its last dot-separated part alone
  (`TSLAUSDCP`) can name a different market. Print the whole instrument ID.
  - Replaces: sub-exchange, sub-venue.
- **Native ID**: the venue's own identifier for an instrument: a contract
  address (Kuru, KURU2, Crystal), `product_id` (Coinbase),
  `coin` (Hyperliquid), `inst_id` (OKX), `pair` (Kraken), and so on. Binance,
  Bitget, Bybit, Gate, and KuCoin need two fields, `category` and the venue's
  own `symbol` (`{"category": "perp", "symbol": "BTCUSDT"}`), since each lists
  spot and perpetuals; there `symbol` is the venue's field name, not the
  canonical symbol.
  - Replaces: `symbol` when it holds `MON_USDC` or `MON/USDC`; `venue_symbol`
    when it holds the canonical symbol.
- **Recorded instruments**: the instruments one recorder records on one host:
  the `instruments` key of its entry in the host's services config, in the
  control repo (`deploy/hosts/<host>/production-services.json`), which reaches the recorder as a JSON file
  that `MARKET_DATA_RECORDED_INSTRUMENTS` points at. Native IDs, in each venue's
  own entry shape (Hyperliquid coins; Binance and Bybit categories and symbols;
  OKX instrument IDs; market addresses on Kuru and KURU2), never instrument IDs.
  There is no "all". A market having been recorded does not mean any host
  records it now.
- **Market definition**: what reading one instrument's recording needs, as the
  venue described it when the recorder looked it up: its instrument ID, native
  ID, and units. A recorder that resolves its own markets writes it into each
  segment's header as `market_definition`, so the segment can be read without a
  checked-in config entry. Which venues do is in
  `docs/architecture/market-definitions.md`.
  - Replaces: "market config" for this resolved form.

## The Engine

- **Engine**: `MarketDataEngine`. It owns one Feed per instrument and the signal
  graph, and runs the packet callbacks. Signal sampling, simulation, and live
  trading all drive the same Engine. A bare "engine" means this and nothing
  else; say `StrategyEngine` in full, and the on-chain recorder core is not an
  engine.
- **Feed**: the Engine's book state for one instrument (`crates/feed`). Use
  "feed" for nothing else.
  - Replaces: "feed" for venue websocket streams (say **venue stream**), the
    live stream, and parsers (say **venue parser**). Config lists of instruments
    are `instruments`, not `feeds`.
- **Packet**: `MarketDataPacket`, the updates that share one source timestamp.
  **End of packet (EOP)**: the callbacks that run after every update in a packet
  is applied.
- **Update**: one normalized market-data change: a level change, an order
  change, or a trade.
  - Replaces: delta (`BookDelta` on the live stream), event (for market data).
- **Event**: an order or execution event (`OrderEvent`). Not market data.
- **Signal**: a computed value in the signal graph, defined in the `signals`
  crate.
  - Replaces: the `valuation` crate.
- **Signal graph**: the set of signals the Engine evaluates, with their
  dependencies (`SignalGraph`).
  - Replaces: `ValuationRuntime`, signal engine, signal runtime.
- **Valuation**: the signal an actor quotes around, set by the actor's
  `valuation` key; its current value is the actor's **fair value**. A fitted
  model that produces it is also a valuation. Use the word for nothing else.
  - Replaces: fair value signal (as a name for the signal itself).
- **PnL mark signal**: the signal used to mark positions for PnL: a strategy's
  `pnl_mark_signal`, or by default each traded instrument's `Microprice` with
  `exclude_own_orders`. Markouts are marked to it too.
  - Replaces: `pnl_valuation` and `pnl_valuation_resume_delay_seconds`, still
    read from older strategy files.
- **Clock**: time-driven callbacks and signals (`TimeClock`, `ClockSampler`).
  **Tick** means a price increment only.
  - Replaces: "tick" for time (`ClockTick`, `on_clock_tick`).

## Activities: Replay Vs Live

Name each activity by what it does, and qualify it with **replay** or
**live** only when the mode matters:

| | Replay (archived segments) | Live (real time) |
|---|---|---|
| Record raw data | backfill | recording |
| Sample signals into a table | signal sampling | live signal sampling (not built) |
| Run a strategy | strategy simulation | live trading |

- **Replay**: reading segments back as an ordered packet stream
  (`market_data::replay`). Every replay-column activity is built on it.
- **Feed replay**: replay into the Engine's Feeds only, printing book state
  (`feed_replay`).
- **Signal sampling**: replay through the Engine and signal graph, delivering
  callbacks to the signals; whenever a sampler fires, write a **sample**: one
  row with one column per output signal, plus lookahead columns. Its output is a
  **sample table** (`samples.csv`, or a `samples/` directory of NumPy
  arrays with `npy` output). Signal sampling tests, market stats, and
  model fitting are all built on it.
  - In code: the `signal_sampling` binary, `SignalSamplingSpec`, and
    `SignalSampling.run(spec)`.
  - Replaces: SignalDump, `signal_dump`, data capture, `DataCaptureSpec`,
    `Capturer.capture_data()`, capture mode, `capture.csv`,
    `SIGNAL_CAPTURE_ROOT`, the `monte.capture` package, signal table.
- **Sampler**: decides when signal sampling writes a sample (`TradeSampler`,
  `ClockSampler`, `EOPSignalSampler`, ...). Not a "trigger".
- **Lookahead**: a column holding a signal's value at a later time, used as a
  fitting target.
- **Strategy simulation**: replay through the Engine, signal graph, and actors,
  with orders filled by the **exchange simulator**
  (`OrderBookExchangeSimulator`). Outputs a summary, plus the actions,
  responses, fills, and states CSVs a run asks for.
  - In code: the `strategy_simulation` binary.
  - Replaces: backtest, historical strategy replay,
    `strategy_simulation_replay`.
- **Latency model** (`LatencyModel`): how long a simulated instrument's requests
  and responses take, and so which clock its exchange simulator matches on.
  `ConstantReceive`, `ConstantVenue` or `RecordedVenue`; see
  [Latency Parameters](concepts/execution-and-simulator-semantics.md#latency-parameters).
- **Level queue model** (`LevelQueueModel`): on a venue that shows only the
  total quantity at each price, how much of it the exchange simulator assumes
  is ahead of a simulated order. `PowerQueue` and `RiskAverseQueue` differ in
  how they split canceled quantity; see
  [Cancels](concepts/simulator-fill-model/level-venues.md#cancels).
  `PendleFrontQueue`, for Pendle limit orders only, joins in front; see
  [Pendle LOB](concepts/simulator-fill-model/level-venues.md#pendle-lob-apy-keyed-levels).
- **Receive time** and **venue time**: when the recorder received an update,
  and the venue's own time for the event, when its matching engine handled
  it or, for some venues' books, published it. Replay and live trading run
  on receive time. An exchange simulator can match on venue time
  (the `ConstantVenue` and `RecordedVenue` latency models) when replay
  supplies venue timestamps. See
  [Venue Time](concepts/execution-and-simulator-semantics.md#venue-time).
  - In code: `MarketUpdateHeader::venue_timestamp_ns`, read from an
    archived row's `timestampNs`.
  - Replaces: exchange time, exchange timestamp, event time (for venue
    time).

## Strategies And Actors

- **Strategy**: one configured trading unit: a set of actors sharing a PnL
  monitor and a wallet, with one position per instrument they trade. Configured
  by `StrategyConfig`; run by one strategy process.
- **Actor**: a component inside a strategy that turns signals into order intents
  for one instrument (`Quoter`, `Aggressor`).
- **Position**: a strategy's signed position in one instrument, in that
  instrument's base units. Say **instrument position** where it could be
  misread. Positions are never summed across instruments, which can trade in
  different units; to combine them, use a **global position** or a **position
  value**. There is no strategy-wide position.
  - In code: `ActorContext.instrument_position`,
    `StrategyRuntime::position_for_instrument`, and per-instrument `instr_stats`
    in simulation results. Post-trade CSVs still call it `position_instr` and
    `position_instr_after_fill`.
  - Replaces: "strategy position" and `strategy_position`.
- **Starting positions**: where a run starts, per instrument. Not part of the
  strategy config. Live, read from the account: a perpetual's position, or a
  spot or outcome account's base balance less the venue's
  `target_base_quantity`. In a simulation, the spec's `starting_positions`.
  - In code: `RuntimeBuildOptions.starting_positions`.
- **Target base quantity**: the base balance a spot or fully collateralized
  outcome account holds when flat, set as `target_base_quantity` on a spot or
  outcome venue (`Kuru2`, `Crystal`, `Kraken`, `Extended` spot, `Okx` spot,
  `Binance` spot, `Bybit` spot, `Coinbase`, `Polymarket`, or `Hyperliquid`
  HIP-4 outcomes) in `runtime.json`. Because spot and outcome accounts cannot
  short (sell tokens they do not hold), a market maker pre-funds a neutral
  base-token buffer to sell from; a live run starts at
  `base_balance - target_base_quantity` so that neutral buffer counts as
  position `0`.
- **Global position**: positions in several instruments converted into an
  equivalent position by a global position projector, which states the
  conversion explicitly.
- **Position value**: positions marked to their PnL mark signals and summed in
  the quote currency. This is what PnL uses.
- **Strategy process**: the `monte_bot` process running one strategy.
  - Replaces: bot, live runner.

## Strategy Status

A live strategy has three independent properties. Never collapse them into
"running" or "stopped".

- **Execution mode** (CLI, fixed for the process): `--validate-only`,
  `--dry-run`, `--shadow-live`, `--live-sim`, or `--live`. Only `--live` sends real orders.
- **Strategy mode** (`StrategyMode`, changes at runtime): `Normal`,
  `ReducePosition`, and:
  - their `*Paused` variants: entered automatically while a PnL mark signal is
    invalid, left once the marks have been valid for
    `pnl_mark_resume_delay_seconds`.
  - their `*OutsideTradingHours` variants: entered automatically outside the
    strategy's trading hours, left when they open. They override the
    `*Paused` variants.
  - `Stopped`: cancels orders and sends no new ones until an operator sets a
    mode, or until a venue voids a trade after the strategy stopped for being
    flat, which returns it to `ReducePosition`. Entered on startup by default,
    by operator command, on shutdown, by the submit-reject policy, by drawdown,
    or from `ReducePosition` once flat. Say "in `Stopped` mode", never just
    "stopped".
- **Trading hours**: the daily window, in a named IANA time zone, in which a
  strategy may place orders (`trading_hours` in the strategy config). Outside
  it, `Normal` and `ReducePosition` become their `*OutsideTradingHours`
  variants and only cancel. Without it, any time is inside.
- **Process health** (from telemetry freshness): **online**, **stale**, or
  **offline**.
  - Replaces: "running" for the process; the viewer's `Live` telemetry label.
- **Trading**: a strategy in `--live` execution mode whose strategy mode is
  `Normal` or `ReducePosition`. This is the only state in which it sends new
  orders.
  - Replaces: "running" in the sense of placing orders, and `--start-running`
    (removed; `--initial-strategy-mode normal` starts a strategy trading).

Do not use **running** or **stopped** without one of these qualifiers. An
online strategy in `Stopped` mode is common: it is connected, publishing
telemetry, and accepting control commands, but not trading.

- **Live**: real-time, as opposed to replay. `--live` is the execution mode that
  sends real orders. Do not use "live" for an order state or for telemetry
  freshness.

## Orders

- **ALO** (Add Liquidity Only) means an order with `post_only: true`.
  A **non-ALO** order can take liquidity, even if it eventually rests.
  This includes IOC orders and GTC limits with `post_only: false`.
- **Order intent**: what an actor asks for (`OrderIntent`).
- **Action**: an order request the strategy sends, as recorded in post-trade
  output. **Response**: the venue's reply, as recorded in post-trade output.
- **Internal order ID**: our ID for one of our orders (`InternalOrderId`,
  `internal_order_id`), assigned by the order manager, such as
  `Strategy:s|Quoter:q|buy|2`. Venues never see it.
  - Replaces: client order ID, `ClientOrderId`, `client_order_id`. A venue's own
    ID for our order is a **venue order ID** (`venue_order_id`), including
    Crystal's cloid. A venue field named client order ID, such as KURU2's
    `bytes32 clientOrderId`, keeps the venue's name. `order_id` (`OrderId`) is
    any order in market data.
- **Ack** (acknowledgment): the venue's reply that it accepted a request. Until a
  new order's ack arrives, we do not know whether it is on the book, and it can
  already have filled. An order is **pre-ack** during that wait.
- **In flight**: sent, with no answer from the venue yet.
- **Nonce**: a transaction nonce, or the same idea on an off-chain venue: a number
  that goes up with each request a key signs. Some venues need no gaps, and others
  only refuse a nonce that is not above the last.
- **Resting**: an order on the book.
  - Replaces: the `Live` variant of `OrderStatus` and `ActorOrderStatus`.
- **Iterations**: a position measured in orders: `abs(position) / quantity`. An
  Actor's position limits are in iterations: `iterations_max` stops the side
  that grows the position, and a Quoter's `iterations_widen` is where its skew
  is full and its position-increasing (entry) side starts to widen
  (`prop_skew_entry_widen`). An
  Aggressor's `iterations_max_with_inflights` stops that side once the position
  plus its unanswered IOCs on it would reach that many iterations. The `global_`
  versions measure the global position in this Actor's quantity.
  - Replaces: `max_position` and `max_global_position`.
- **Pending fill**: an order whose cancel the venue refused because it already
  filled (`order already filled`), off the book and waiting for that fill
  (`OrderStatus::PendingFill`).
- **Modify**: an actor's request to move a resting order to a new price or size
  (`ModifyLimit`). The order manager carries it out as a **replace**
  (`ReplaceOrderRequest`): it cancels the **parent** order and submits a new
  order that names it (`parent_internal_order_id`). The new order has its own
  internal order ID. Only a venue with a **native modify**, which sends both as
  one request, takes modifies; the venue capability table
  (`monte_core::venue_capabilities`) says which.
  - Replaces: `ModifyOrderRequest`, `PendingModify`, `ModifyAccepted`, and
    `ModifyRejected`.
- **Send times**: when the venue client starts sending a request, after
  signing (`send_start_ts`), and when it finishes writing the request
  (`send_done_ts`). The second is empty where nothing measures it, as over REST
  and RPC; in older files it holds the reply's time there. **Answer observed**:
  when the venue client has the venue's answer (`answer_observed_ts`). See
  [Latency Timestamps](core-workflow/post-trade-analysis.md#latency-timestamps).
  - Replaces: `rpc_submit_start_ts`, `rpc_submit_done_ts`, and
    `receipt_observed_ts`, the CSV headers and JSONL fields in post-trade
    files written before the rename. JSONL under the old names still reads.
    A receipt is still a transaction receipt: `receipt_poll_start_ts` and
    receipt polling keep the name.
- **Fill**: an execution of one of our orders. **Trade**: a market trade print,
  ours or anyone's.
- **Markout**: a fill marked to its instrument's PnL mark signal a fixed time
  (the horizon) after it, in the quote currency: `signed quantity × (mark − fill
  price)`, positive when the market moved our way. The 0s horizon marks it to
  the mark in effect when the fill is applied. Markouts on different marks are
  not comparable. The default mark, the instrument's own `Microprice` with
  `exclude_own_orders`, avoids two distortions: a midpoint misreads a fill on
  the thin side of an imbalanced book as a loss before the market moves, and
  including own orders lets our own resting orders move the mark.
- **Quote**: the quote currency only (`quote_pnl`, `fee_quote`). Resting orders
  are orders.
- **Wallet**: the on-chain account a strategy trades from. **Private key**: the
  key that signs for it (`STRATEGY_PRIVATE_KEY`, or a venue's `private_key_env`).
  One live strategy per wallet; a strategy trading several venues has one
  wallet per venue.
- **API wallet**: a key a Hyperliquid account approves to trade for it, but
  not withdraw. It is the strategy's `STRATEGY_PRIVATE_KEY`, and
  `account_address` names the master account when trading it directly. For a
  sub-account or vault, `vault_address` names the account traded. Hyperliquid's own term.
  - Replaces: agent wallet.

## Hosts

- **Prod host**: a server that records market data and runs strategies, one
  per colo.
- **Research host**: a server that runs signal sampling and strategy
  simulation jobs over the archive, and no services.
- **Host alias**: a host's short name, such as `fal0` or `tok0`: its folder
  in the control repo (`deploy/hosts/<alias>/`), and what deployment plans
  and SSH call it. Any name works; colo plus a number is one convention.
- **Control host**: a machine you work from, such as your laptop or a
  sandbox. With a clone of the control repo, it deploys the other hosts and
  sends them research jobs. There can be several; each must be configured as
  in `docs/operations/host-roles.md`.
- **Control repo**: an installation's private configuration repo, separate
  from `monte`: its colos (`deploy/colos.csv`), each host's configs
  (`deploy/hosts/<host>/`), and its prod strategies (`prod/`).
  `MONTE_CONTROL_REPO` names a control host's clone; start one from
  `control-repo-example/`.
- **Extension repo**: a private repo that extends `monte` with custom Rust
  Signals, Python Signal wrappers, fitting scripts, and strategy builders
  without modifying `monte` itself. It may be the same repo as the control
  repo or a separate one; start one from `examples/extension-repo/`. See
  [Extension Repo](core-workflow/extension-repo.md).

## Tools And UIs

- **LiveViewer**: the live price-level order-book ladder and strategy telemetry
  UI. The **viewer server** (`crates/live_viewer`, unit `monte-live-viewer`)
  serves the **viewer web app** from `crates/live_viewer/src/ui/`.
  - Replaces: Market Data Viewer, market data viewer, `market_data_viewer`.
- **Data Dashboard**: `data-dashboard`: segment availability and market stats.
  "The dashboard" means this.
  - Replaces: availability dashboard, capture dashboard.
- **Signal Viewer**: the browser view of a signal sampling trace
  (`--trace-json`).
- **Market stats**: the hourly job that runs signal sampling over recent
  segments and feeds the Data Dashboard stats page.

## Tests

- **Fixture**: a checked-in expected output that a test compares against: sample
  tables, simulation actions/responses/fills/states/results.
- **Test data**: checked-in inputs a test reads, such as
  `tests/fixtures/market_data`. Not a fixture, even though it currently lives
  under `tests/fixtures/`.
- **Signal sampling test**: a test that runs signal sampling and compares the
  sample table to a fixture.
  - Replaces: capture test, data capture test.
- **Simulation test**: a test that runs strategy simulation and compares its
  outputs to a fixture.

## Naming Conventions

- Timestamps are integer nanoseconds with an `_ns` suffix: `init_ns`,
  `start_ns`, `end_ns`. Replaces `init_ts`/`start_ts`/`end_ts` and `stop_ns`.
- The same object has the same name in Python and Rust. Use `*Config` for
  configuration objects and `*Params` for tunables inside a config. Replaces
  `*Spec` (where it means config) and `*Settings`.
- Use "venue", not "exchange", in new code, except in persisted names.
