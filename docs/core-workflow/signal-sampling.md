# Signal Sampling

Signal sampling replays recorded market data through the same `MarketDataEngine`
and Signal graph used by simulation and live trading, writing a sample table
(`samples.csv`) of Signal values (and optional future lookaheads) whenever a
sampler fires. Use it to pull market data into Python for exploration or to
build feature/target matrices for model fitting.

- **A row is written only when a sampler fires:** columns are the output
  Signals, one `1`/`0` column per sampler, and any lookaheads (blank when
  invalid or unresolved).
- **Warmup feeds Signals without writing rows,** so stateful Signals are
  settled by `start_ts`.
- **Lookaheads are research targets, never live inputs:** each records a
  Signal's value at a later time, trade count, BBO (best bid and offer) change,
  or volume.
- **Only a successful exit means complete output;** a failed run can leave a
  partial file.

Trading concepts: [Trading & Market-Making Primer](../trading-primer.md).
Phase order: [Packet Lifecycle](../architecture/packet-lifecycle.md#signal-sampling-consumer).
Choosing Signals: [Signal Library](../signals/README.md). Viewing a run:
[Signal Viewer](signal-viewer.md).

## Contents

- [Quick Example](#quick-example)
- [Samplers](#samplers)
- [Lookaheads](#lookaheads)
- [Packet Timing](#packet-timing)
- [Signal Sampling Specs](#signal-sampling-specs)
- [Output](#output)

## Quick Example

Samples fixed-notional (`price × quantity` in quote currency) depth once per
second for one instrument. Set `market_data_root` to a directory holding
recorded segments (to try signal sampling locally with zero setup, see the
bundled test-data example in `examples/local_quickstart.py` and the
[5-Minute Quickstart](../quickstart.md)).

```python
from pathlib import Path

from monte.signal_sampling import SignalSampling, ClockSampler, SignalSamplingSpec
from monte.signals import PriceForNotional

instrument = "KURU2.MONUSDC"
market_data_root = Path("/data/market_data/fal")  # the fal colo's recordings
output_path = Path("/tmp/kuru2-depth.csv")

bid = PriceForNotional(instrument, 10_000, metric="bid")
ask = PriceForNotional(instrument, 10_000, metric="ask")

spec = SignalSamplingSpec(
    signals=[bid, ask],
    output_signals=[bid, ask],
    samplers=[ClockSampler(1000)],
    init_ts="2026-11-10T01:00:00Z",
    start_ts="2026-11-10T01:00:00Z",
    end_ts="2026-11-10T01:01:00Z",
    output_path=output_path,
    output_format="csv",
)

SignalSampling.run(
    spec,
    env={
        "MARKET_DATA_ROOT": market_data_root,
    },
)

print(f"wrote {output_path}")
```

`SignalSampling.run` builds `signal_sampling` with the Cargo profile
`MONTE_CARGO_PROFILE` names: `dev` by default, for tests. Set it to
`release` for a replay over real data: the output is identical and the run
is 5-7x faster.

To run a spec JSON directly:

```sh
cargo run --release -p monte-signal-sampling --bin signal_sampling -- \
  --spec /path/to/spec.json \
  --output-path /tmp/kuru2-depth.csv
```

### Share a replay across specs

Use `SignalSampling.run_many` when you want separate CSVs from the same replay.
For example, to compare the 10,000 quote notional above with 50,000 over the
same minute, replace the call to `SignalSampling.run` with the following.

```python
deep_bid = PriceForNotional(instrument, 50_000, metric="bid")
deep_ask = PriceForNotional(instrument, 50_000, metric="ask")
deep_spec = SignalSamplingSpec(
    signals=[deep_bid, deep_ask],
    output_signals=[deep_bid, deep_ask],
    samplers=spec.samplers,
    init_ts=spec.init_ts,
    start_ts=spec.start_ts,
    end_ts=spec.end_ts,
    output_path="/tmp/kuru2-depth-50k.csv",
)
result = SignalSampling.run_many([spec, deep_spec], env={"MARKET_DATA_ROOT": market_data_root})
depth_csv, deep_csv = result.output_paths
```

Python checks the sampling cache under `SIGNAL_SAMPLING_ROOT` and sends
only cache misses to Rust. If every spec is cached, Python skips replay.
The `output_paths` tuple contains one CSV file or NumPy directory per input
spec in order, including cache hits.

An explicit output path always runs. If it, a remote download, or another
run replaces a cached table, the next local request checks the file identity,
size, and modification time of the CSV or every required NumPy file and
resamples on a mismatch. Use distinct names to keep both results available.
A returned path can point to a newer result after another run finishes.

Set `SIGNAL_SAMPLING_ROOT` to a nonempty directory path for managed outputs.

On the command line, add `--also-sample <spec.json> <output.csv>` once
per extra spec. The Rust CLI reads market data once. Each spec keeps its own
Signal state, samplers, lookaheads and output file.

```sh
cargo run --release -p monte-signal-sampling --bin signal_sampling -- \
  --spec /path/to/first.json --output-path /tmp/first.csv \
  --also-sample /path/to/second.json /tmp/second.csv
```

Use the same initialization, start and end times, feeds in the same order,
feed settings and clock schedules. Clock samplers must have the same intervals
and positions in the sampler list. Use distinct output paths. This option
works with CSV and [`npy`](#npy-output) output, not `--trace-json`. Each output is published separately after all runs finish.

## Samplers

Exported from `monte.signal_sampling`; implemented in
[`src/monte/signal_sampling/samplers.py`](../../src/monte/signal_sampling/samplers.py).

```python
from monte.signal_sampling import (
    BookSampler,
    ClockSampler,
    EOPSignalSampler,
    EndSampler,
    ImpulseSampler,
    TradeSampler,
)
```

- `BookSampler`: book updates for one instrument. Matches every book update,
  best price changes only, or best price/quantity changes.
  - A trade that changes the book, by cleaning a level (sweeping all resting
    size at that price) or proving resting orders stale, counts as a book
    update in that trade's packet, and as a best price or best price/quantity
    change when it moves the best bid or offer.
  - On aggregate venues (L2 price-level totals rather than L3 order-by-order
    books) that publish multi-level book batches, a batch is one market-data
    update even when it touches many levels, so the sampler does not fire once
    per level.
- `TradeSampler`: trades for one instrument, optionally filtered by minimum
  quantity.
- `ClockSampler`: fires at absolute `interval_ms` boundaries from the sampling
  start up to, but not including, the sampling end, even when no packet arrives
  at that timestamp. Back-to-back runs, such as one per day, therefore sample
  the boundary between them exactly once, in the later run. Internally these are
  timer-clock tokens on the shared `VenueEventLoop`.
  - Without warmup (`init_ts` equal to `start_ts`), the row at `start_ts` may be
    blank or, on older on-chain recordings, include blocks not yet received. Set
    `init_ts` at least 10 seconds earlier, or drop that row.
- `EOPSignalSampler`: checks a Signal at packet end. Input and threshold must
  both be valid numeric Signals.
  - Absolute mode fires when `abs(input) >= threshold`.
  - Relative mode first samples a valid input, then fires when
    `abs(input - last_sampled_input) >= threshold`. Relative means a numeric
    difference, not a percentage.
- `ImpulseSampler`: fires during market-data update processing when its
  `input_signal` emits a value or validity notification. Meant for impulses
  (one-packet event pulses that reset at packet end) such as
  `TradeAttrImpulse`, but not restricted to them.
- `EndSampler`: fires once, at `end_ts`, after every packet and clock event
  before it. Paired with `Aggregate` Signals whose `start_ns` is the window
  start, its row holds a window's statistics, such as one hour's trade count,
  volume, price range, and average spread. Give the run warmup, an `init_ts`
  well before `start_ts`: replay begins with no book, so without it a
  book-derived sample at the window start, such as a clocked midpoint, is
  invalid and skipped. `start_ns` keeps the warmup out of every total.

`BookSampler` and `TradeSampler` coalesce matching updates into one row at the
end of the packet by default; `intra_packet=True` writes one row per matching
update instead. See [Packet Timing](#packet-timing).

## Lookaheads

A lookahead attaches a future observation of a Signal to each sampled row.
Each time a sampler fires, every configured lookahead starts one instance,
which waits for its condition and then writes the Signal's value into that row.

- Use lookaheads as fitting targets. Never use future observations as live
  model inputs.

Exported from `monte.signal_sampling`; implemented in
[`src/monte/signal_sampling/lookaheads.py`](../../src/monte/signal_sampling/lookaheads.py).

```python
from monte.signal_sampling import (
    BBOPriceChangeLookahead,
    BBOQuantityChangeLookahead,
    SignalLookahead,
    TimeLookahead,
    TradeCountLookahead,
    VolumeLookahead,
)
```

| Lookahead | Records `signal` once |
| --- | --- |
| `TimeLookahead(signal, seconds)` | the timestamp has advanced by `seconds` |
| `TradeCountLookahead(signal, instrument, length)` | `length` future trades for `instrument` have occurred |
| `BBOPriceChangeLookahead(signal, instrument, length)` | `length` future packets changed the best bid or offer price for `instrument`, as the feed holds it, including a change made by a trade that cleans the book |
| `BBOQuantityChangeLookahead(signal, instrument, length)` | `length` future packets changed the price or quantity of the best bid or offer for `instrument`, as the feed holds it, whether a book snapshot, a level change, an order update, or a trade that cleans the book made the change |
| `VolumeLookahead(signal, instrument, volume)` | cumulative future trade volume for `instrument` reaches `volume` |
| `SignalLookahead(observation_signal, clock_signal, threshold_signal)` | `clock_signal >= initial_clock + threshold`, where initial clock and threshold are recorded at sample time; records `observation_signal` |

`SignalLookahead` checks its condition near the end of each packet, before
after-packet impulse cleanup, and again after pre-reset end-of-packet
propagation. So clocks such as `MarketDataCounter(..., "packets")` can drive
it for non-impulse observation Signals, and so can clocks advanced in the
pre-reset end-of-packet phase, such as `Accumulator`.

## Packet Timing

Packet phases and impulses are explained in
[Signals](../concepts/signal-callbacks.md#packet-tail-callbacks); the full order is in
[Packet Lifecycle](../architecture/packet-lifecycle.md#signal-sampling-consumer).
Where each sampler writes:

| Sampler | Writes | Sees |
| --- | --- | --- |
| `BookSampler`, `TradeSampler` (default) | At most one row per packet, after all updates, after pre-reset end-of-packet callbacks, before after-packet cleanup | Packet-final values |
| `BookSampler`, `TradeSampler` with `intra_packet=True` | One row as each matching update is processed (the older behavior) | Values after that update |
| `ImpulseSampler` | During market-data update processing, before pre-reset end-of-packet callbacks; never from end-of-packet or cleanup callbacks | Notifications from book or trade update callbacks |
| `EOPSignalSampler` | In the same packet-tail pass as default `BookSampler`/`TradeSampler` | Packet-final impulse values and Signals derived from them, such as `Accumulator` |
| `ClockSampler` | One row per clock event | Pre-cleanup values at the clock event |
| `EndSampler` | One row at `end_ts`, after the last packet and clock event; advances `now_ns` to `end_ts` first, like a `ClockSampler` event with no packet | Values after the last packet's cleanup |

- No rows are written during after-packet cleanup; impulses reset after
  signal sampling has observed the packet-final state.
- A packet and a clock event at the same timestamp: the packet goes first.
  All packets sharing a timestamp are processed before that timestamp's clock
  event, so clocked Signals never see a partially applied timestamp.
- `TimeClock` vs `ClockSampler`:
  - `TimeClock` is a Signal: it pulses to `1.0` on its absolute interval, can
    drive `EMA` or `Accumulator`, and cleans back to `0.0` after packet-tail
    consumers observe it.
  - `ClockSampler` is a sampler: it marks a row at fixed intervals, even with
    no packet.
  - When both fire at the same timestamp, one row is written with the
    `ClockSampler` column set and the pre-cleanup `TimeClock` value.

## Signal Sampling Specs

Build specs with Python `SignalSamplingSpec`, exported from
`monte.signal_sampling` and implemented in
[`src/monte/signal_sampling/sampling.py`](../../src/monte/signal_sampling/sampling.py).
The Rust `signal_sampling` binary consumes the JSON it produces.

- Arguments: `signals`, `output_signals`, `samplers`, `lookaheads`, `init_ts`,
  `start_ts`, `end_ts`, `output_path` or `name`, `output_format`,
  `feed_settings`.
- The time range is warmup start (`init_ts`), sampling start (`start_ts`),
  and sampling end (`end_ts`). During warmup, Signals receive data but no
  rows are written.
- The shared `VenueEventLoop` delivers historical `MarketDataPacket`s and
  scheduled clock events to signal sampling's handler, which owns sampling,
  lookaheads, and output.
- It infers the instruments to replay from signals, samplers, and lookaheads
  and emits them as the JSON `feeds` field; `feeds` is not a constructor
  argument.

Common output Signals, from `monte.signals` (grouped under
[`src/monte/signals/`](../../src/monte/signals)):

- `BookField`: `price` or `quantity` of a bid or ask book level.
- `BlockchainAttr`: on-chain venue metadata such as block number, transaction
  index, log index, and transaction hash.
- `TradeAttrImpulse`: trade `side`, `price`, `quantity`, and
  `signed_quantity`.
- `TradePacketAccumulatorImpulse`: packet-local trade attributes aggregated
  before after-packet cleanup.
- `MarketDataCounter`: cumulative packet or update counts.

## Output

CSV columns (for binary arrays, see [npy output](#npy-output)):

- `timestamp`: nanoseconds since Unix epoch.
- one per sampler: `1` when it fired, else `0`.
- one per output Signal: blank when invalid.
- one per lookahead: blank when it does not fire before the sampling end or
  its Signal is invalid.

Rows are written incrementally in row order and released from memory once
their lookaheads resolve; unresolved lookaheads can hold back later rows until
the run finishes. A failed run may leave a partial CSV: only a successful exit
means complete output. See
[Signal sampling memory](profiling.md#signal-sampling-input-memory).

### Read a sample table in Python

Use `read_sample_table` to load either output format into a pandas DataFrame:

```python
from monte.fitting import read_sample_table

df = read_sample_table("/tmp/kuru2-depth.csv")
```

Prefer it to a bare `pd.read_csv`, whose default parser can drop digits: it
reads `-0.000000118675316066744` as `-0.000000118675316`. `read_sample_table`
returns the exact number the file holds, and keeps large integers such as `Now`
timestamps whole when their column has blank cells.
`read_labeled_sample_table` reads the same way, then renames columns.

### npy output

To load a large sample table into Python for fitting, write NumPy arrays
instead of CSV. Numbers go to disk as binary, so nothing is formatted as text
in Rust or parsed in Python. Set `output_format="npy"` in the spec, or pass
`--format npy` on the command line, which overrides every spec in the run.

`output_path` then names a directory (`samples/` instead of `samples.csv` for a
managed output):

| File | Contents |
| --- | --- |
| `ts.npy` | `uint64` timestamps, one per row. |
| `columns.npy` | `float64` matrix, one row per sample, of every column that is not text. Blank cells are `NaN`. |
| `columns.json` | Every column's name and type (`number`, `integer` or `text`), in the CSV's order. Written last, so its presence means the set is complete. |
| `integers.npy` | `int64` matrix of the integer columns, such as [`Now`](../signals/now.md) and block numbers, because a `float64` rounds integers above 2^53. |
| `text.npy`, `text_offsets.npy`, `text_bytes.npy` | Text columns, such as transaction hashes. |

The integer and text files exist only when a sampled Signal needs them. Each
Signal [declares its type](writing-a-new-signal.md#dependencies), so the files
depend on the spec and not on the data.

Reserve all the filenames above for the run, even when it has no integer or
text columns. A new run removes unused arrays from the previous run.
If a writer might replace the output while you read it, use
`load_npy_samples`. It takes a shared lock on the directory while opening the
files. Writers take an exclusive lock while replacing them. Opening arrays
individually without a lock can mix rows from different runs.

Install the `research` extra for NumPy, then read the table with
`load_npy_samples`:

```python
from monte.signal_sampling import load_npy_samples

samples = load_npy_samples("/tmp/kuru2-depth")
samples.ts        # sample times
samples.values    # the float64 matrix, ready for fitting
samples.columns   # the matrix's column names
samples.column(spec.output_signals[0].id)  # one column by name, exact for any type
```

Pass `mmap=True` to map a table larger than memory instead of reading it.

Numbers are the exact `f64`, where CSV rounds to 15 significant digits. The
last digits can differ, such as `1582.2599999999998` for a CSV `1582.26`.

A run fails, naming the column, if a Signal publishes a value of another type
than it declares, or an integer that does not fit 64 bits.

### Sample on a research host

`RemoteHistoricalResearchClient` runs the sampling on the host that holds the
market data and copies the output back, in either format:

- `sample_signals` runs the spec once.
- `sample_signals_sharded` splits a long time range into shards, runs them
  separately, and joins their rows into one output.

For `npy`, give a directory as `output_path`. Each run uses its own temporary
directory on the host so overlapping transfers cannot mix files. The client
removes that directory after a successful copy. The host's `signal_sampling`
must be recent enough to write it, or the run fails with `unknown output
format npy`. See [Host Roles](../operations/host-roles.md) to set up a host.

Next steps:

- add `TradeAttrImpulse` Signals and a `TradeSampler`.
- add `BookField` Signals for BBO fields.
- add `Expression` Signals for spread, midpoint, or transformed features.
- run with [profiling](profiling.md) when a run is unexpectedly slow.
- inspect surprising values in the [Signal Viewer](signal-viewer.md).
