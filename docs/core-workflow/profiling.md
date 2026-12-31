# Profiling

- **Build with `--features profiling`.** The profiler is compile-time gated:
  without it there are no counters, and `strategy_simulation --profile`
  exits with an error.
- **Turn it on per run:** `MONTE_PROFILE=1` for `signal_sampling`,
  `--profile` for `strategy_simulation`. The summary goes to stderr; outputs
  are unchanged.
- **Counters nest, so they do not sum to wall time.** Use the profile to find
  where time concentrates, and wall-clock timing for end-to-end impact. The
  `signals` block attributes time per Signal.
- **Compare like with like:** the same command, window, data, and build mode,
  on release binaries rather than `cargo run`.
- **A faster run that changes output is not an optimization.** Run both
  fixture suites and explain every difference before committing.
- **Signal sampling streams its input in one-minute windows and writes rows
  as they complete,** but an unresolved lookahead can hold rows in memory, so
  memory is not hard-bounded.

Repository rules for optimizations: [Performance Optimization Workflow](../checklists/performance-optimization.md).

## Contents

- [Quick Start](#quick-start)
- [Enabling Profiling](#enabling-profiling)
- [Reading The Summary](#reading-the-summary)
- [Signal Sampling Sections](#signal-sampling-sections)
- [Simulation Sections](#simulation-sections)
- [Benchmarking Workflow](#benchmarking-workflow)
- [Callgrind Instruction Counts](#callgrind-instruction-counts)
- [Live Tick-to-Trade Latency](#live-tick-to-trade-latency)
- [What It Does Not Measure](#what-it-does-not-measure)
- [Common Pitfalls](#common-pitfalls)
- [Signal sampling input memory](#signal-sampling-input-memory)

## Quick Start

Signal sampling:

```sh
MONTE_PROFILE=1 cargo run -q \
  -p monte-signal-sampling \
  --features profiling \
  --bin signal_sampling -- \
  --spec /path/to/spec.json \
  --output-path target/samples/profiled.csv
```

Strategy simulation:

```sh
cargo run -q \
  -p monte-runtime \
  --features profiling \
  --bin strategy_simulation -- \
  --config tests/fixtures/simulations/kuru2_monusdc_20261204/simulation.json \
  --profile
```

- The summary prints to stderr. The sample table and simulation result JSON are
  unchanged.
- For repeated timing, build once and run the release binary with the same
  flags, so Cargo startup and incremental compilation are not measured:

  ```sh
  cargo build --release -p monte-signal-sampling --features profiling --bin signal_sampling
  cargo build --release -p monte-runtime --features profiling --bin strategy_simulation
  ```

## Enabling Profiling

- `signal_sampling` reads `MONTE_PROFILE`:
  - on: `1`, `true`, `yes`.
  - off, even in a profiling build: `0`, `false`, `off`, `no`.
- `strategy_simulation` takes `--profile` instead, and exits with an error if
  the binary was not built with `--features profiling`:

  ```sh
  target/release/strategy_simulation \
    --config /path/to/simulation.json \
    --profile
  ```

## Reading The Summary

```text
  label: count=123 total=45.678ms avg=371.366us
```

- `count`: times the region was measured.
- `total`: cumulative time in the region.
- `avg`: `total / count`.

Counters nest, so lines do not sum to wall-clock time. Use the profile to find
where time concentrates, and external wall timing to measure end-to-end impact.

## Signal Sampling Sections

| Block | Covers |
| --- | --- |
| `signal_sampling` | Sampling-specific work: packet application, sampler/lookahead processing, row construction, CSV writing. |
| `historical_replay` | Loading normalized historical data into packet streams. |
| `profile` | Shared `MarketDataEngine` work, including feed mutation and signal graph dispatch. |
| `signal_graph` | Signal callback and dependency propagation totals. |
| `signal_graph_book_phases`, `signal_graph_trade_phases` | Lower-level callback dispatch inside book and trade processing. |
| `signals` | Per-signal totals, sorted by cumulative time. |

Which large top-level total points where:

| Counters | Dominant cost |
| --- | --- |
| `replay_load_total`, `historical_replay.avro_read`, `historical_replay.packet_normalize` | Data loading or normalization. |
| `market_data_update`, `feed_apply`, `feed_mutate` | Book maintenance. |
| `signal_graph_book`, `signal_graph_trade`, `feed_callbacks`, `signal_updates`, `signal_valid_updates` | Signal graph computation. |
| `sampling_update`, `sampler_cycle`, `sampler_end_of_packet`, `event_clock_lookaheads`, `signal_lookaheads`, `lookahead_instantiate` | Sampling or lookahead work. |
| `append_rows`, `row_signal_snapshots`, `csv_total`, `csv_rows` | Row materialization or output writing. |

The `signals:` block is usually the fastest way to find an expensive valuation:
it attributes callback time by signal id, split into feed callbacks, dependency
updates, validity updates, after-packet callbacks, and time-clock callbacks.

```text
  Midpoint:a: count=300 packets=100 total=45.000us avg=150ns
```

Here 100 packets (groups of market data updates applied together) called the
signal, three callbacks each on average. A high `count / packets` ratio means
the signal does repeated work within a packet.

- `count` includes every measured callback; `packets` counts each packet once.
- A clock tick is not a packet. Its callbacks, and the updates they cause in
  other signals, add to `count` and `total` but not to `packets`, so a signal
  driven only by a clock shows `packets=0`.
- In candle replay, a candle and its clock pulse are one packet.
  `on_time_clock` alone does not count toward `packets`; the updates it causes
  in other signals do.

## Simulation Sections

Simulation emits the shared blocks (`profile`, `signal_graph`,
`signal_graph_*_phases`, `signals`, same as signal sampling) plus:

| Block | Covers |
| --- | --- |
| `simulation` | Whole-run totals: replay load, event loop, final venue polling, CSV writing, validation, summary generation. |
| `simulation_handler` | Per-packet and clock callback handling around the exchange simulator and `StrategyRunner`. |
| `strategy_engine` | Strategy-side work: signal snapshots, shared book aggregation, PnL marking, resting-order sync, actor callbacks, order manager updates, post-trade records. |

Good first reads:

- `replay_load_total` large: the run is mostly loading historical data.
- `event_loop` large but `replay_load_total` small: look at runtime packet,
  clock, simulator, strategy, or signal work.
- `time_clock_ticks` high: the strategy has timer-driven signals. Their clock
  callbacks can affect valuation and orders but should not need book
  maintenance.
- `venue_on_market_data`, `venue_advance`, or `venue_poll` large: inspect
  simulator order-book or response processing.
- `strategy_market_data` or `strategy_time_clock` large: inspect
  `strategy_engine` and the shared `signals` counters.
- `actor_intents`, `order_manager_apply_intents`, `action_records`, or
  `fill_records` large: focus on actor/order state, not signal evaluation.

### Action record timing

For live batches, `action_snapshot_capture` measures the decision inputs saved
before venue handoff. The runner builds full records after handing off orders,
on the same thread, so that work can still delay the next packet.

`action_records` includes both eager and deferred construction.
`action_records_after_send` is the portion after venue handoff and is already
included in that total. Compare totals over the same workload. Eager calls
include empty decisions, while deferred calls count nonempty batches and
combine the packet and its end-of-packet decisions.

## Benchmarking Workflow

Use the built-in profiler, wall-clock timing, and callgrind instruction counts
together.

1. Fix one command, time window, data root, and build mode.
   Do not compare a 15-minute debug run to a 2-hour release run.
2. Build the release binary (with `--features profiling` for section counters,
   and a plain release binary with debug symbols for callgrind and clean
   wall-clock runs) before measuring.
3. Run once to warm filesystem and OS caches if you care about steady-state CPU
   time.
4. Record stdout and stderr separately: the profile is on stderr, simulation
   result JSON on stdout.
5. Record baseline callgrind instruction counts (`Ir`), wall time, and profile
   totals before changing code.
6. Make one optimization at a time. To compare ideas quickly, build with
   `--profile perf` instead of `--release`, into `target/perf`: it is `release`
   without cross-crate inlining, and rebuilds in seconds rather than minutes
   after an edit. Its first build takes as long as a release build or longer.
   Compare `perf` only with `perf`.
7. Rerun the exact same commands on the `release` build; compare callgrind instruction counts, wall
   time, and profile totals.
8. If performance improves, run both fixture suites before committing.
9. Inspect changed fixture output and explain every difference.

The repository requires both suites after a successful optimization:

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*signal_sampling*.py'
PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation
```

Commit only after the comparison improves and both suites pass. See
[Performance Optimization Workflow](../checklists/performance-optimization.md).

### Reusing decompressed Avro blocks

For repeated offline runs over the same zstd archives, set
`MONTE_AVRO_BLOCK_CACHE` to a private, trusted local directory. Both signal
sampling and simulation can reuse decompressed blocks. The first run pays
the cost of writing them. Leave the variable unset for a single run or to
measure ordinary replay. Report whether a benchmark uses a cold or warm cache.

The reader still opens the original archives, checks the compressed bytes
against each candidate and verifies a checksum of the decompressed bytes.
A missing or damaged entry falls back to decompression. The checksum detects
accidental damage. Only use storage where you trust every writer.

The `monte-avro-zstd-v1` subdirectory holds copies of the market data.
Up to 16,384 slots of 256 KiB each limit completed entries to 4 GiB plus
filesystem overhead. Larger blocks bypass the cache. It is safe to delete
the subdirectory between runs.

## Callgrind Instruction Counts

Wall-clock timing on small or noisy runs can fluctuate by several percent from
OS scheduling, frequency scaling, or cache state. Pair wall-clock timing with
deterministic `callgrind` instruction counts (`Ir`) on a release binary (on
Linux, e.g. a research host) so small hot-path wins and per-function
regressions are unambiguous:

```sh
CARGO_PROFILE_RELEASE_DEBUG=true cargo build --release \
  -p monte-signal-sampling --bin signal_sampling
CARGO_PROFILE_RELEASE_DEBUG=true cargo build --release \
  -p monte-runtime --bin strategy_simulation

valgrind --tool=callgrind --callgrind-out-file=/tmp/callgrind.out \
  target/release/signal_sampling --spec /path/to/spec.json --output-path /tmp/out.csv
callgrind_annotate --auto=no /tmp/callgrind.out | head -n 60
```

Run the same command for `target/release/strategy_simulation --config /path/to/simulation.json`.
Keep `--features profiling` off during callgrind and end-to-end wall-clock
comparisons so profiler instrumentation is not counted; use `--features profiling`
separately to attribute time across `signal_graph`, `signals`, and
`strategy_engine` sections.

## Live Tick-to-Trade Latency

For live latency work, do not rely on offline profiles alone: start from
production's incremental hop timestamps in `actions.csv`, `responses.csv`, and `fills.csv`
([Latency Timestamps](post-trade-analysis.md#latency-timestamps)) and the live
status line's per-window `envelope_*`, `delivery_*`, and `busy_*` percentiles
([Envelope Timing](../architecture/prod-strategy-architecture.md#envelope-timing)).
Break down p50/p90/p99/max per hop (`feed_receive_ts` -> `packet_publish_ts` ->
`packet_receive_ts` -> `decision_ts` -> `worker_receive_ts` -> `send_start_ts`
-> `send_done_ts` -> `receipt_poll_start_ts` -> `answer_observed_ts` ->
`response_apply_ts`) to identify which stage dominates before optimizing, and
re-measure the same hops after deployment. `send_done_ts` is empty on REST and
RPC sends: measure from `send_start_ts` there.

## What It Does Not Measure

- It is not a sampling CPU profiler: it does not attribute CPU to source lines
  within a region, or time spent before the binary starts.
- For whole-process CPU stacks, allocation profiles, cache behavior, or OS-level
  I/O, use an external profiler. Use the built-in profile first to decide which
  subsystem deserves that deeper look.

## Common Pitfalls

- Comparing different windows: market data has dense bursts, sparse periods,
  and very different clock/update ratios.
- Comparing different builds: debug, release, profiling-release, and
  non-profiling-release timings are not interchangeable.
- Measuring Cargo: `cargo run` is convenient; release binaries are better for
  repeated timing.
- Ignoring output equality: a faster run that changes sample rows, actions,
  responses, or PnL is not an optimization.
- Treating nested counters as additive: locate the bottleneck with the large
  totals, then drill into the relevant section.

## Signal sampling input memory

Input:

- CSV signal sampling reads historical input in one-minute windows through
  `HistoricalReplayRun::load_continuous_packet_stream`. Strategy simulation
  reads the same way, unless a simulator models fill lookahead (a negative
  `fill_delta_vs_md_ms`), which needs the whole range at once.
- The initial window also loads any bootstrap data needed to reconstruct the
  book.
- Each feed keeps its parser/book state between windows, and the sampling run
  keeps its signal, sampler, and lookahead state; later windows do not reapply
  seed snapshots.
- Consumed input packets are released as replay proceeds.
- Each feed reads its windows on its own thread, up to two windows ahead of
  replay, so loading overlaps processing.
- Before any window is read, a replay that requires its data to reach the end
  checks the last window once, so an archive that stops short fails at the start
  of the run rather than after it.

Output:

- CSV output is incremental: after each packet or clock callback, completed
  rows are written in row order through the buffered writer and released.
- Without lookaheads, output memory covers only the current callback's rows.
- With time lookaheads, rows are held until their lookahead targets are
  fulfilled; lookaheads past the sampling end stay blank and do not delay
  writing.
- This is not a hard memory bound: an unresolved trade-count, BBO-change,
  volume, or signal lookahead can hold the front of the output queue, retaining
  later rows and pending lookahead state until completion. At completion,
  unfulfilled lookahead cells stay blank.
- A replay or output error can leave a partial CSV. Treat output as complete
  only when the command exits successfully.

Segment decoding and record order:

- Each window walks every record of the segments it overlaps and keeps a record
  only when its own timestamp falls in the window. Segments are not sorted
  (live recordings interleave streams keyed by venue event time), so a record's
  window cannot be inferred from its position in the file.
- Each feed decodes a segment once and keeps its rows until the windows move
  past it: a fifteen-minute segment is decoded once, not once per one-minute
  window. A feed therefore holds the decoded rows of the one or two segments its
  current window overlaps.
- Within a window, records replay in file order, so for an out-of-order segment
  the window size is observable: a record timestamped just before a boundary
  replays ahead of later-timestamped records it trails in the file, instead of
  behind them.
- Only off-chain venues are affected: binance, bybit, coinbase, databento,
  gate, hellotrade, hyperliquid, kraken, lighter, okx, and upbit segments
  interleave streams; on-chain venues are block ordered. Compare sample tables
  at one window size, not across sizes.
- Signal sampling and strategy simulation share the window size
  (`CONTINUOUS_REPLAY_WINDOW_NS`), so both replay these records in the same
  order.

Profiling counters:

- `replay_load_total` includes the lazy iterator reads.
- `csv_total` and `csv_rows` measure incremental serialization during replay as
  well as the final drain, for `npy` output too.
- Packet/update counts are collected after replay completes.
