# System Overview

This page explains how the Rust engine, Python config layer, market-data
recorders, simulator, and live strategy runner fit together — and where to look
when you want to modify or extend the codebase. New to trading terms? See the
[Trading & Market-Making Primer](../trading-primer.md): in short, a **Signal**
is a streaming feature or fair-value estimate computed from market data, an
**Actor** turns Signals into order intents for one instrument, and a **fill**
is an executed trade on one of our orders.

Key invariants:

- **Recorders turn venue data into segments and a live stream.** Each
  recorder writes segments (Avro files) for replay and publishes the same
  normalized data on NATS. The live stream is best-effort, never an archive.
- **Rust runs everything; Python configures and analyzes.** Rust runs market
  data, Signals, strategies, and simulation. Python builds the JSON configs,
  launches the Rust binaries, reads their outputs, and fits models.
- **Research and live share one packet path.** Signal sampling, strategy
  simulation, and live trading use the same packets, Engine, Signal graph,
  and Actors. Only the packet source, the clock, and the execution venue
  differ.
- **Each packet runs in three phases:** market updates, end of packet, then
  after packet. Actors and samplers act only after the Signals have settled.
- **Time differs by mode.** Replay runs on the packet timestamps in the
  segments; live runs on the time the strategy process received each packet.
- **Execution differs by mode.** Simulation sends orders to an exchange
  simulator that models latency; shadow live acknowledges them locally
  without fills; live sim runs the exchange simulator on the live NATS stream
  without keys or real orders; live signs them for the venue. Live strategies
  start in `Stopped` mode unless told otherwise.

Deeper: [Packet Lifecycle](packet-lifecycle.md),
[Deterministic Simulation Testing](deterministic-simulation-testing.md),
[Object Configuration](object-configuration.md),
[Market Data](../concepts/market-data.md), [Signals](../concepts/signals.md),
[Strategies](../concepts/strategies/README.md).

## Contents

- [Design Principles](#design-principles)
- [Processes](#processes)
- [Flow](#flow)
- [Components](#components)
- [Packet Lifecycle In Brief](#packet-lifecycle-in-brief)
- [Runtime Modes](#runtime-modes)
- [Replay Vs Live](#replay-vs-live)
- [Outputs](#outputs)
- [Storage And Research](#storage-and-research)
- [Code Layout](#code-layout)

## Design Principles

- Modularity: keep components small, explicit, and easy to compose.
- Minimize differences between research and production.
- Minimize codepath differences between venues. Venue differences live mainly
  in the venue parsers and the exchange simulator; Signals can still be
  venue-specific when needed.
- Rust defines runtime components; Python configures them.
- Python config objects are immutable, with deterministic hashes derived from
  their parameters.
- Support both composing simple building-block Signals and writing new Rust
  Signals directly, preferring composition when existing building blocks express
  the idea cleanly.

## Processes

Rust runs market-data processing, signals, strategies, and simulation. Python
builds JSON configs, launches the Rust binaries, reads their outputs, and fits
models. The JSON is the contract between them; see
[Object Configuration](object-configuration.md).

| Process | Input | Output |
| --- | --- | --- |
| Recorder | Venue WebSocket, RPC, or market-data API | Segments (Avro) and the live stream on NATS |
| Backfill | Historical API or chain logs | Segments for replay |
| `signal_sampling` | Segments and a signal sampling spec | Sample table (`samples.csv`) or a Signal Viewer trace |
| `strategy_simulation` | Segments, strategy JSON, and simulation JSON | Summary JSON (printed, and written to `summary_json` when its output names one), plus whichever of the actions, responses, fills, and states CSVs it asks for |
| `monte_bot` | Live stream, runtime JSON, and strategy JSON | Order requests, post-trade records, and strategy status |
| `live_viewer` | Live market data and strategy status from NATS | Browser order books and strategy controls |
| Spool ingest (`monte-spool-ingest`) | Segment spool | Segment index (Postgres) |
| Upload job | Local segments and catalog state | Object-store segments |
| Data Dashboard | Segment index and hourly market stats tables | Coverage and statistics pages |

- **Recording and the live stream run in one recorder process.** A separate
  durable-stream archiver is proposed work; see
  [Live deployment design](live-deployment-design.md).
- **Service setup:** [Deployment](../operations/deployment.md).

## Flow

Recording, backfill, signal sampling, strategy simulation, and live trading
share one normalized packet representation and one event-loop ordering, so
behavior matches across them.

```mermaid
flowchart TD
    LiveEx[Live venue streams] --> Recording[Recorder]
    HistEx[Historical APIs, chain logs] --> Backfill[Backfill]
    Recording --> Files[(Segments, Avro)]
    Recording --> NATS[(Core NATS live stream)]
    Backfill --> Files

    Files --> Reader[HistoricalMarketDataReader / HistoricalReplayRun]
    NATS --> Consumer[Live consumer]
    Reader --> Loop[VenueEventLoop]
    Consumer --> Loop

    Loop --> Engine[MarketDataEngine]
    Engine --> Feeds[Feed state]
    Engine --> Signals[SignalGraph]

    Signals --> Strategy[StrategyEngine: actors, risk, OrderManager]
    Signals --> SignalSampling[SignalSamplingProcess]

    Strategy --> Venue[ExecutionVenue]
    Venue --> Sim[Exchange simulator]
    Venue --> Live[Live venue adapter]
    SignalSampling --> CSV[(Sample table / Signal Viewer trace)]
```

## Components

In flow order:

| Component | Job | More |
| --- | --- | --- |
| Recorder | Subscribes to a venue, normalizes its messages, writes segments, and publishes the live stream | [Recording](recording.md) |
| Backfill | Writes the same segments from historical APIs and chain logs | [Data Backfill](../operations/data-backfill/README.md) |
| Packet source | Replay: `HistoricalMarketDataReader` and `HistoricalReplayRun`. Live: a NATS consumer | [Replay Vs Live](#replay-vs-live) |
| `VenueEventLoop` | Orders packets against clock events and calls the mode's handler | [Packet Lifecycle](packet-lifecycle.md#event-loop-boundary) |
| `MarketDataEngine` | Owns one `Feed` per instrument and the `SignalGraph`; applies packets and runs signal callbacks | [Market Data](../concepts/market-data.md) |
| `StrategyEngine` | Owns actors, positions, PnL and risk, and the `OrderManager` | [Strategies](../concepts/strategies/README.md) |
| `SignalSamplingProcess` | Owns samplers, lookaheads, and output rows; sends no orders | [Signal Sampling](../core-workflow/signal-sampling.md) |

- **Packets and updates.** Market data enters as `MarketDataPacket`s: one or
  more normalized `MarketDataUpdate`s sharing a source timestamp or transport
  boundary. Each venue has its own parser in
  [`crates/market_data`](../../crates/market_data); types are in
  [Market Update Types](market-update-types.md).
- **Both packet sources decode the same packet types** and convert venue
  quantities to underlying units; see
  [Instrument metadata](../reference/instrument-metadata.md).
- **Replay merges streams** by next packet timestamp, breaks ties by
  configured feed order, and keeps packet order within each stream.
- **Backfilled and recorded segments replay the same way.** Book
  initialization still depends on the book snapshots and history available.
- **`VenueEventLoop` owns scheduling only**, no domain logic: replay packet
  iteration or live single-packet processing, absolute `TimeClock` schedules,
  caller timer clocks (signal sampling's `ClockSampler`s), and handler
  deadlines (`EventLoopHandler::next_deadline_ns`, such as a paused
  strategy's PnL-mark resume or a simulated order event).
- **Terminal consumers** sit at the end of the signal graph; nothing in the
  graph depends on their output.

### Strategy and execution

- **The order path:** actors return `OrderIntent`s; risk gates and the
  strategy mode filter them; `OrderManager` turns accepted intents into
  `OrderRequest`s; `StrategyRunner` sends them through an `ExecutionVenue`
  (a live venue adapter or the exchange simulator).
- **After a disconnect**, workers that can resume trading use
  [RecoveryManager](https://github.com/monad-xyz/monte/blob/main/crates/venues/src/recovery/README.md)
  to check outstanding orders, fills and the position or balance before trading resumes.
  Some workers publish fills through their own order tracker and pass its results
  to the manager. Kraken Futures reconnects for cleanup only.
- **Fills update positions before actors reevaluate,** so every actor sees
  the new local and projected position. A stale response can stay in the
  response log without changing order state. See
  [Order Management](../concepts/order-management.md).
- **Positions are per instrument;** global position projectors convert them
  into actor-specific units. PnL uses one PnL mark signal or an
  instrument-to-mark-signal map. See
  [Strategies](../concepts/strategies/README.md).
- **Strategy modes** are in
  [Strategy State Machine](../concepts/strategies/README.md#strategy-state-machine);
  drawdown and pause rules in
  [PnL Monitor](../concepts/strategies/README.md#pnl-monitor).
- **Valuation validity and PnL mark validity are separate checks.** An Actor's
  valuation is the predictive fair value it prices orders around (often built
  from faster reference venues), whereas the PnL mark values held inventory for
  risk and drawdown checks (usually a local book price) — keeping them separate
  lets a strategy keep tracking PnL if an Actor's valuation drops out, or pause
  all trading when inventory can no longer be safely marked. Feed silence does
  not automatically invalidate a signal.
- **Numbers:** book prices and quantities are `f64` and timestamps integer
  nanoseconds; the shared runtime is not fixed-point. Venue adapters handle
  wire integers and order precision.

## Packet Lifecycle In Brief

For each packet the Engine runs three phases; the exact callback order is in
[Packet Lifecycle](packet-lifecycle.md):

1. **Market updates.** Each update is applied to its `Feed`, subscribed
   signals get the feed callback, then value and validity changes propagate
   once in dependency order. A multi-level book message is one callback.
   Actors and market-update samplers observe the result.
2. **End of packet (EOP).** Pre-reset signals such as `Accumulator` observe
   packet-final values; then actors may send orders and EOP samplers may
   write rows.
3. **After packet.** Impulse signals such as `TradeAttrImpulse` reset and
   dependents recompute. Actors do not run and no rows are written.

Around each timestamp `t`, `VenueEventLoop` delivers clock events strictly
before `t`, then all packets at `t`, then clock events at exactly `t`. A
`TimeClock` event runs the EOP and after-packet phases too.

## Runtime Modes

| Mode | Packet source | Terminal consumer | Execution | Handler also |
| --- | --- | --- | --- | --- |
| Signal sampling | Segments | `SignalSamplingProcess` | None | Advances lookaheads, writes rows, adds `ClockSampler` timer clocks |
| Strategy simulation | Segments | `StrategyEngine` | Exchange simulator | Polls simulated order events, records actions and responses |
| Shadow live | Core NATS | `StrategyEngine` | Local acknowledgements without fills | |
| Live simulation | Core NATS | `StrategyEngine` | Exchange simulator (`--live-sim`) | Restamps traded-venue packets onto the local receive clock, isolates `strategy_id` (`_sim`), and wakes on latency expiry |
| Live | Core NATS | `StrategyEngine` | Signed orders to each configured venue (KURU2, Crystal, HelloTrade, Hyperliquid, Lighter, Kraken, OKX, Binance, Bitget, Bybit, or Coinbase; Kuru is retired) | Routes order requests through each venue's live adapter |

- **Simulation runs many cases at once.** Batch cases share data decoding and
  signal evaluation; each owns its order state and simulated liquidity.
- **Live modes start in `Stopped`** unless `--initial-strategy-mode` says
  otherwise. See [Running live strategies](../operations/live-strategies.md)
  and [Production strategy architecture](prod-strategy-architecture.md).

## Replay Vs Live

Live uses the same Engine, signal graph, actors, and post-trade path as
replay. Only the packet source, the clock, and the execution venue differ.
Which clock each venue's timestamps come from:
[Timestamps](../concepts/timestamps.md).

| | Replay (signal sampling, simulation) | Live (`monte_bot`) |
| --- | --- | --- |
| Entry point | `VenueEventLoop::run_replay` over packets from `HistoricalReplayRun` | `VenueEventLoop::process_live_packet`, one packet per call |
| Packet time | Packet timestamp from the segment | The time this process received the packet; it stands in for the packet timestamp everywhere the strategy reads time (`now_ns`, strategy cycles). The first packet starts the clocks |
| Same-timestamp packets | Grouped before that timestamp's clock event | Not grouped; one packet per call. A recorder publishes the rows of one receive time as one envelope per market, so one instrument's rows reach the strategy as the one packet replay builds |
| Clock events | Emitted between packets in timestamp order | Fired on the wall clock via `VenueEventLoop::process_live_clock`, one per call, only when no packet is waiting, so packets always go first. Each runs at the time it fired |
| Deadlines | Run in time order with packets and clock events | Scheduled by the live runtime alongside clock events and the cycle a released feed hold is owed |
| Execution | Exchange simulator, or none | Live venue adapter, exchange simulator (`--live-sim`), or shadow |

- **Warm-up.** `init_ns` defaults to 10 s before `start_ns`; packets and
  clock events before `start_ns` warm Feed and signal state without orders.
- **Replay loads input in one-minute windows.** Window boundaries can affect
  order when a segment has timestamp regressions. Simulations with negative
  `fill_delta_vs_md_ms` or a simulator on venue time load their whole range
  at once. See
  [Signal sampling input memory](../core-workflow/profiling.md#signal-sampling-input-memory).
- **Simulated latency lives in the exchange simulator,** not in event-loop
  clocks: requests become visible after the configured latency, and fills are
  stamped from the market data that causes them. See
  [Execution and Simulator Semantics](../concepts/execution-and-simulator-semantics.md).
- **Live subjects** are `md.<exchange>.<instrument>.<channel>`, with channel
  `default`. `monte_bot` derives them from the strategy's instruments
  unless subjects are given.
- **The live stream is best-effort.** A missing or slow NATS server does not
  stop recording, and a published record may never reach storage. Never
  treat Core NATS as an archive or replay service.
- **Avoid research-only shortcuts.** A feature useful in research should be a
  real signal, sampler, actor, or handler behavior, so live sees the same
  value and ordering.

How a process builds Feeds, signals, and subscriptions from its config at
startup is in [Object Configuration](object-configuration.md#startup).

## Outputs

- **Signal sampling:** a sample table (CSV) or a JSON Signal Viewer trace. A
  CSV cell is blank when its signal is invalid; there is no validity column.
  HDF5 output is not implemented.
- **Strategy simulation:** summary JSON on stdout, plus the summary file and
  the actions, responses, fills, and states CSVs its `output` names (each
  optional). Python always names `summary.json` in the run's directory, and
  returns the summary in `SimulationResult.summary`.
- **Live:** JSONL, actions CSV, and responses CSV. The asynchronous writer
  counts dropped records and write errors.
- **Checks:** [CLI commands](../reference/cli-commands.md). Fixture review:
  [Testing](../core-workflow/testing.md). Optimization rules:
  [Performance Optimization Workflow](../checklists/performance-optimization.md).

## Storage And Research

- Segments are finalized before upload.
- Spool ingest registers local segments in the segment index (Postgres); the
  upload job records upload progress separately.
- The Data Dashboard reads the segment index directly.
- Manifest exports support object-store fetch and historical research.
- See [Data backfill](../operations/data-backfill/README.md) for historical
  repair and [Build a strategy](../core-workflow/build-a-strategy.md) for
  simulation.

## Code Layout

Each Rust crate's responsibility and the dependency rules between them are in
[Crate layout](../../crates/README.md). Quick map of where to change what:

| If you want to… | Start here |
| --- | --- |
| Add or modify a **Signal** | `crates/signals/` (Rust impl + registries), `src/monte/signals/` (Python wrapper), `tests/test_*signal_sampling*.py` ([Write a New Signal](../core-workflow/writing-a-new-signal.md)) |
| Change **Actor** (`Quoter` — passive limit orders — or `Aggressor` — aggressive IOC orders) or **Strategy** logic | `crates/strategy/` + `crates/core/`, `src/monte/strategy/`, `tests/test_strategy_simulation.py` |
| Change **Exchange Simulator** fill or latency behavior | `crates/simulator/`, `docs/concepts/simulator-fill-model/README.md` |
| Add a **Market Data Venue / Recorder** | `crates/market_data/` + `crates/market_data_recorder/` + `crates/venues/`, `src/monte/market_data/catalog.py` ([New Market Data Sources](../checklists/new-market-data-source.md)) |
| Add a **Live Order-Entry Venue** | `crates/venues/` + `crates/core/src/venue_capabilities.rs` + `crates/runtime/` ([New Trading Venues](../checklists/new-trading-venue.md)) |
| Change **Deployment** scripts or systemd generation | `scripts/deployment/`, `src/monte/deployment/` |
| Change **LiveViewer** or **Docs site** | `crates/live_viewer/`, `apps/docs/` |
