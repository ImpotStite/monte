# Validate offline market data

Run this check after downloading recordings and before training a model or
simulating a strategy. It answers two questions. **Can I use these recordings
for the time range I need? Which files should my programs read?**

[Try the local example](#five-minute-local-quickstart) · [Read a report](#read-the-result) · [Stage 45 days from object storage](#stage-from-object-storage) · [Reuse approved data](#reuse-in-a-sweep)

## How a recording can look healthy and still be wrong

An **order book** lists offers to buy and sell. The highest price a buyer
offers is the **best bid**. The lowest price a seller accepts is the **best
ask**. The **quantity** is how much is available at that price.

Imagine a recorder saves an update every second. Here are three readings
from the same recording.

| Time (UTC) | Best bid | Bid quantity | Best ask | Ask quantity | Trades since last reading |
| --- | ---: | ---: | ---: | ---: | ---: |
| 10:00 | 99 | 8 | 101 | 4 | 0 |
| 10:01 | 99 | 8 | 101 | 3 | 1 |
| 10:07 | 99 | 8 | 101 | 3 | 12 |

The **midpoint**, halfway between 99 and 101, stayed at 100. At 10:01 the
ask quantity changed, so the book was updating. Now suppose all four values
stayed exactly the same from 10:01 to 10:07 while 12 trades were reported.
Monte flags those six minutes as a possible freeze. A model trained on that
interval might learn that the price never responds to trades.

A complete file list and regular messages can both miss this problem.
Monte **replays** the updates in order and checks the book it reconstructs.
A quiet book without supporting evidence of a problem gets a warning.

## Where the check fits

**Staging** means checking a set of recordings and preparing a directory of
links to the files that passed. Stage once per dataset. Before each run,
verify that the approved inputs are still the same.

```mermaid
flowchart TD
    A[Download recordings] --> B[Validate each instrument]
    B -->|Primary fails| C[Check eligible backup]
    B -->|Pass| D[Prepare approved directory]
    C -->|Pass| D
    C -->|Missing or failed| E[Stop and inspect report]
    D --> F[Verify before each run]
    F -->|Pass| G[Signal Sampling and model fitting]
    F -->|Pass| H[Strategy Simulation]
    F -->|Fail| E
```

- **Files already on disk?** Start with the [local quickstart](#five-minute-local-quickstart).
  The offline checker never downloads data or edits the recordings.
- **Files in object storage?** The [archive workflow](#stage-from-object-storage)
  can download them and run the same check. Remote writes require explicit opt-in.

## Five-minute local quickstart

Use a checkout of Monte, Rust 1.95 or newer with Cargo, Python 3.10 or newer,
and a filesystem that supports symbolic links. Run the commands from the
repository root. The recordings come with Monte. You need no exchange account,
API key or database. The first Rust build can take longer than five minutes.

### 1. Describe the inputs

Save this as `dataset.json`. The first input is an order book. The second
is a single number that changes over time, so it uses `"scalar": true`.
The example covers 78 seconds starting at the first book snapshot after
both recordings are available.

```json
{
  "primary": "tests/fixtures/market_data",
  "colo": "tok",
  "start_ns": 1795467552000000000,
  "end_ns": 1795467630000000000,
  "feeds": {
    "EXT_SYNTH.MONUSDC": {"primary": "external/ext_synth/monusdc/default", "asset": "MON"},
    "EXT_SYNTH.MACRO": {"primary": "external/ext_synth/macro/default", "scalar": true}
  }
}
```

### 2. Build and check

Use a private output directory with one writer. The following commands use
`stage/`. The Rust program reads the recordings. The Python command runs
it for each input and decides whether the dataset passes.

```sh
cargo build --bin market_data_quality
export PYTHONPATH=src
python3 -m monte.market_data.quality dataset.json stage --strict --binary target/debug/market_data_quality
```

Expect these lines and exit code zero. Both inputs use the original recording.

```text
feeds EXT_SYNTH.MONUSDC primary [2026-11-23T20:59:12.000000000Z, 2026-11-23T21:00:30.000000000Z)
feeds EXT_SYNTH.MACRO primary [2026-11-23T20:59:12.000000000Z, 2026-11-23T21:00:30.000000000Z)
approved stage/report.json
```

| Inside `stage/` | What to use it for |
| --- | --- |
| `report.json` | Read the decision, issues, time ranges, selected sources and any requests for more data. |
| `approved.json` | Verify the approved inputs and settings. Only a passing check produces this manifest. |
| `view-…/primary/` | Read the selected recordings through symbolic links. Get the exact path from verification. |
| `observations/` | Let Monte reuse the evidence from unchanged recordings on retries. |

Reports can contain local paths and reader errors. Keep them private.

### 3. Verify before replay

```sh
python3 -m monte.market_data.quality dataset.json stage --verify
```

This prints JSON with three environment variables. `MARKET_DATA_ROOT` points
to the approved directory, `MARKET_DATA_COLO` identifies the recording location,
and `MARKET_DATA_FALLBACK_ROOT` is empty because staging already chose the files.
**Printing JSON does not change your shell.** Pass the values to the programs
as shown in [Reuse in a sweep](#reuse-in-a-sweep). If verification fails, stop
and rerun the check.

### 4. See a failure locally

Make a copy that requests 12 extra seconds at the beginning. Use a separate
output directory so the first approval stays intact.

```sh
python3 - <<'PY'
import json
from pathlib import Path

spec = json.loads(Path("dataset.json").read_text())
spec["start_ns"] -= 12 * 1_000_000_000
Path("early.json").write_text(json.dumps(spec))
PY
python3 -m monte.market_data.quality early.json early --strict --binary target/debug/market_data_quality
```

This example intentionally exits with code 1. The last two lines identify
the missing time and the file to inspect.

```text
  EXT_SYNTH.MACRO primary [2026-11-23T20:59:00.000000000Z, 2026-11-23T20:59:04.550000000Z) failure segment_gap reject
rejected early/report.json
```

The macro recording starts 4.55 seconds after the requested start. There
is no backup configured. If your analysis needs those seconds, obtain the
missing recording. If the later start is suitable, use the original example
and set the same start in the programs that read it.

## Read the result

| `report.json` status | What happened | Next step |
| --- | --- | --- |
| `approved` | Every selected input passed. Warnings may remain. | Review warnings, verify and use the approved directory. |
| `needs_fallback` | At least one primary failed and its backup is incomplete. | Read `requests`, fetch the missing intervals and stage again. |
| `rejected` | A failure has no eligible backup or a complete backup also failed. | Inspect `feeds` and `before_repair`. Resolve the failure before proceeding. |

A rejection takes precedence over pending requests. Use `--strict` in
automation so both unsuccessful statuses return nonzero. Without it the
offline CLI can exit successfully after writing a diagnostic report.
A scanner crash or archive operation error stops staging. Never proceed
after a command error based on an old report.

In `feeds[instrument].issues`, read `kind`, `start`, `end`, `source`,
`severity` and `decision` together. A warning asks for review. A failure
blocks approval unless a replacement passes. Times are UTC with nanosecond
precision. An unlocalized reader error covers the entire attempted interval.

## Stage a dataset

### Terms you will see

| Term | Meaning |
| --- | --- |
| Venue and instrument | A venue is an exchange. An instrument is one market there. `BINANCE.BTCUSDT` identifies the market for trading BTC against USDT on Binance. |
| Book snapshot and incremental update | A book snapshot gives the full state to start from. An incremental update describes a change, such as a new quantity at one price. Replay needs a starting state, called a seed, to apply changes correctly. |
| Packet and segment | A packet groups updates sharing a timestamp. A segment is one recording file for an instrument and stream over a time window. A manifest lists the files and their metadata. |
| Colo | The location where data was collected. For example, `tok` means Tokyo. Location affects when a message arrives. |
| Tardis, fallback and backfill | Tardis is a historical data provider. Monte stores its recordings under `trds`. Fallback means choosing a backup recording. Backfill means fetching missing history to populate the archive. |
| Signal Sampling and Strategy Simulation | Sampling computes values from recorded data for analysis or training. Simulation uses the recordings to test how a strategy would have behaved. |

See the [trading primer](trading-primer.md) and [Monte glossary](glossary.md)
for more background.

### Choose the instruments and time range

List every input used by **either** program under `feeds`. Include the
market you study (target), other markets used to predict it (leaders),
broader indicators (macro inputs) and prices used to value positions or
trades (marks). Monte checks only what you list. It cannot infer dependencies
or trading hours from a strategy.

Use Unix nanoseconds for `[start_ns, end_ns)`. The start is included and
the end is excluded. One second is `1_000_000_000` nanoseconds. Include
**warmup**, the time replay needs to build state before measurements start.
For example, if evaluation starts at 10:00:00 UTC and warmup is ten seconds,
use 09:59:50 UTC for `start_ns`. Both programs default to ten seconds.
Extend `end_ns` for any extra receive lookahead the simulation reads.
Stage open sessions separately so scheduled closures do not look like outages.

| Field | How to set it |
| --- | --- |
| Top-level `primary` and optional `fallback` | Local archive roots. Relative paths resolve from the working directory. |
| `colo` | Primary recording location. For fallback, use a [supported location](venues/market-data/tardis.md#choose-the-archive). |
| Per-instrument `primary` | Market directory relative to the primary root, stopping before `YYYY/MM/DD`. For separate book snapshot and event streams, list both paths in an array. |
| Per-instrument `fallback` | Market directory under the fallback root. Only instruments with this entry can switch. Automatic backfill needs one `tardis/<exchange>/events/<symbol>` path. |
| `asset` | Give comparable markets on different venues the same label, such as `BTC`, to enable cross-venue checks. |
| `scalar` | Set to `true` for numeric inputs without an order book. Monte checks arrival of finite values, without checking individual keys. |
| `thresholds` | Optional positive integers at dataset or instrument level. Instrument settings override dataset defaults. See [Evidence and limits](#evidence-and-limits). |

### One source per feed

Monte keeps the primary on a warning. If an instrument fails, its replacement
must cover **the entire requested interval**, including warmup. This avoids
joining two different books in the middle of a run. The Tardis collector
must be in the same colo according to Monte's latency model, so replay needs
no time shift. Two collectors can still receive messages at different times.

Monte checks each candidate separately and reevaluates cross-venue evidence
after a switch. An independently failing instrument cannot corroborate a
freeze elsewhere. Each instrument can switch once. If both archives show
the same freeze, check for `possible_venue_halt`. A trading pause or a shared
upstream fault could affect both. The cause remains uncertain and overlapping
freeze failures stay blocked.

## Stage from object storage

### One bad instrument in 45 days

Suppose you need November 1 through December 15, 2026 UTC, including warmup.
Save this example as `archive.json`. It assumes a configured rclone remote
with Monte archives and private, writable download directories. Unlike the
local quickstart, this example depends on the data in your store.

```json
{
  "primary": "./downloads/tok",
  "fallback": "./downloads/trds",
  "colo": "tok",
  "start_ns": 1793491200000000000,
  "end_ns": 1797379200000000000,
  "feeds": {
    "BINANCE.BTCUSDT": {
      "primary": "binance/spot/events/BTCUSDT",
      "fallback": "tardis/binance/events/BTCUSDT"
    },
    "BINANCE.ETHUSDT": {
      "primary": "binance/spot/events/ETHUSDT",
      "fallback": "tardis/binance/events/ETHUSDT"
    }
  }
}
```

With files already on disk, use the offline command with `archive.json`.
To download from object storage, set `MARKET_DATA_RCLONE_REMOTE` to the
rclone prefix containing both colo trees. Start with read-only remote access.

```sh
cargo build --release --bin market_data_quality
export PYTHONPATH=src
python3 -m monte.market_data.staging archive.json archive-stage \
  --remote "$MARKET_DATA_RCLONE_REMOTE" --binary target/release/market_data_quality
```

1. Monte downloads the primary recordings. Suppose ETH passes but BTC
   has six minutes of unchanged quotes during active trading.
2. Monte requests all 45 days of BTC from `trds`. ETH stays on the primary.
   Suppose 44 days of BTC are available and December 1 is missing.
3. The command exits nonzero. The following excerpt from an illustrative
   `archive-stage/report.json` distinguishes the full replacement range
   from the one day still needed.

```json
{
  "status": "needs_fallback",
  "approved": false,
  "requests": [{
    "instrument": "BINANCE.BTCUSDT",
    "colo": "trds",
    "reason": "unchanged_bbo",
    "start_ns": 1793491200000000000,
    "end_ns": 1797379200000000000,
    "missing": [{"start_ns": 1796083200000000000, "end_ns": 1796169600000000000}]
  }]
}
```

Use existing archive tooling to supply the missing day and rerun the
read-only command. Alternatively, if you have Tardis access and permission
to publish to the shared store, you can opt into automatic backfill.

**The command below writes to the shared archive.** It publishes the new
segments and merges daily manifests before the final audit. A recording
can be published even if it later fails validation. See [Tardis setup](venues/market-data/tardis.md#populate-trds)
for credentials and writer requirements.

```sh
python3 -m monte.market_data.staging archive.json archive-stage \
  --remote "$MARKET_DATA_RCLONE_REMOTE" --binary target/release/market_data_quality \
  --backfill-upload
```

Monte backfills only the missing day and audits the full replacement.
If it passes, `status` becomes `approved`, `sources` maps BTC to `fallback`
and ETH to `primary`, and `before_repair` preserves the BTC failure.
Both consumers see the same choice through `archive-stage/approved.json`
and its linked directory. Neither needs a per-instrument override.

### Python API and retries

```python
import json
import os
from pathlib import Path
from monte.market_data.quality import verify
from monte.market_data.staging import stage_dataset

dataset = json.loads(Path("archive.json").read_text())
report = stage_dataset(
    dataset, "archive-stage",
    remote=os.environ["MARKET_DATA_RCLONE_REMOTE"],
    binary="target/release/market_data_quality",
    backfill_upload=False,
)
if not report["approved"]:
    raise RuntimeError(report["status"], report["requests"])
env = os.environ | verify(dataset, "archive-stage")
```

- Both archive fetches include 901 seconds before initialization to find
  book snapshots. Only gaps inside the requested interval trigger backfill.
  Each batch stays in temporary storage until manifest checksum checks pass.
  Cold staging checks existing replacements against available manifests.
- `backfill_upload=True` has the same write effects as `--backfill-upload`.
  Run from the repository root or supply `binary_dir` / `--binary-dir` with
  `tardis_backfill`. Use one publisher per partition (venue, symbol and UTC
  date). The manifest comparison and write are separate operations.
- Retry network or writer failures with the same dataset and output directory.
  Keep `archive-stage/pending` intact. It uses hard links to preserve exact
  segment bytes for upload retries. A cached approval skips remote book requests.
  To refresh from changed remote data, use fresh download and staging directories.

## Stage funding for a simulation

Book approval can be reused for fitting and simulation. Funding depends on
the simulation's traded perpetuals, nonzero starting positions and trading
window. A static hedge needs settlement coverage even without a simulator.
Reference feeds, warmup and receive lookahead add no funding requests.

To run both steps together, set `"include_funding": true` in `simulation.json`
and supply it to the archive command. Funding runs after book approval,
including when the approval is cached.

```sh
cargo build --release --bin market_data_quality --bin funding_sync
PYTHONPATH=src python3 -m monte.market_data.staging archive.json archive-stage \
  --remote "$MARKET_DATA_RCLONE_REMOTE" --binary target/release/market_data_quality \
  --binary-dir target/release --funding-spec simulation.json
```

For an existing approval, stage only funding before the sweep.

```python
import json
import os
from pathlib import Path
from monte.market_data.staging import stage_funding

simulation = json.loads(Path("simulation.json").read_text())
funding_root = stage_funding(
    simulation, "archive-stage", remote=os.environ["MARKET_DATA_RCLONE_REMOTE"],
    binary="target/release/funding_sync",
)
```

Here `simulation` is the simulation JSON as a dict, or the result of
`simulation_batch.to_dict()`. The step reads the shared `univ` archive and
checks coverage with the replay reader. It never requests exchange data or
publishes files. It fails on missing coverage and leaves book approval intact.
The default cache is `archive-stage/univ`, outside the verified view. Pass the
environment returned by `verify` to replay so it uses this cache via
`MONTE_FUNDING_ROOT`. An explicit `funding_root` overrides that default.
Book approval covers only the selected feeds. Replay validates settlement
coverage again, including the requirement for finalized files after midnight UTC.

## Reuse in a sweep

A sweep runs the same data through multiple parameter settings. Validate
once, then call `verify` before each run. The following template assumes
you have your own `sampling.json` and `simulation.json` in the repository
root. Use the same shell as the quickstart or set `PYTHONPATH=src`.
For large recordings, build the three release binaries.

```sh
cargo build --release --bin market_data_quality --bin signal_sampling --bin strategy_simulation
```

```python
import json
import os
import subprocess
from pathlib import Path
from monte.market_data.quality import stage, verify

dataset = json.loads(Path("dataset.json").read_text())
result = stage(dataset, "stage", binary="target/release/market_data_quality")
if not result["approved"]:
    raise RuntimeError("See stage/report.json")

# For each run, verify the inputs and pass the environment to both binaries.
env = os.environ | verify(dataset, "stage")
root = env["MARKET_DATA_ROOT"]
subprocess.run(["target/release/signal_sampling", "--spec", "sampling.json",
                "--market-data-root", root, "--output-path", "samples.csv"], env=env, check=True)
simulation = json.loads(Path("simulation.json").read_text())
simulation["market_data_root"] = root
Path("simulation.staged.json").write_text(json.dumps(simulation))
subprocess.run(["target/release/strategy_simulation", "--config", "simulation.staged.json"],
               env=env, check=True)
```

For the 45-day example, use `env` from the [archive Python example](#python-api-and-retries)
and start at `root = env["MARKET_DATA_ROOT"]`. The archive workflow already
validated the recordings.

Keep instrument selections and replay times consistent with the validated
dataset. Supply size rules if a replacement omits required market metadata.
Use the same verified directory for marks. For markouts (measuring price
movement after a trade), use `Microprice` with `exclude_own_orders: true`.

The approved directory includes only the selected market directories.
Direct Tardis replay preserves receive timestamps. Both programs call their
single input root primary, so use `report.json` → `sources` for the original
archive identity. Keep `MARKET_DATA_FALLBACK_ROOT` empty. For raw replay,
use the original root with fallback unset in a separate process.

### Cache and compatibility

Use immutable local files and the same Monte build throughout a sweep.
The cache key includes detector version, thresholds, interval, source choices
and SHA-256 hashes of audited segments and metadata files, including seed
history. Retries reuse observations and recalculate peer evidence. Verification
checks file identity, size, modification and change times, and links.
Use `verify(dataset, "stage", rehash=True)` to reread the bytes. Keep the
local cache private and retain previous views until all readers finish.

Version 10 invalidates older approvals. Rebuild the scanner when updating
Python. A missing or mismatched scanner version stops staging before new
observations are cached. Bump the detector version when changing observation
or policy semantics. Use default replay channels and standard engine seeding.

## Evidence and limits

| Check | Default behavior |
| --- | --- |
| `segment_gap` | Check every primary. Allow up to five seconds between segments and less than one second at each edge for rotation timing. Replacements need uninterrupted coverage. |
| `packet_gap` | Fail if no packets arrive or silence exceeds `gap_ns` (60 seconds), including the edges. |
| `invalid_book` | Require a valid starting book and valid state after each packet. Both sides need finite positive prices and quantities, with bid below ask. Judged on the recorded book, before the engine applies trades to it. Warn when a feed's invalid time adds up to less than `gap_ns` (60 seconds) on a UTC day. For example, three 10-second gaps warn, and seven fail. Strategies stop quoting while a book they need [is empty or crossed](architecture/feed-validity.md), so a short gap costs a simulation only that time. |
| `depleted_book` | Warn when the recorded book is valid but trades took every recorded level on one side, as a sweep can on a shallow feed. Signals and strategies see no best price there until a book update restores that side. Fail if that takes `gap_ns` (60 seconds) or longer, since the book feed has probably stalled. |
| `stale_book_packet` | Check the last timestamped book update against receipt in both directions using `gap_ns`. Check the seed at initialization. A deeper update alone cannot clear a stale best quote. |
| `time_regression` or `reader_error` | Fail if replay time moves backward or the recording cannot be read. |
| `unchanged_bbo` | Check whether both best prices and both quantities stay fixed for at least `flat_ns` (300 seconds). BBO means best bid and offer, another name for best bid and ask. |

For an unchanged book, Monte fails the interval if it sees at least
`trades` (default 3) reported trades, or at least two of these three clues.

1. A comparable market on another venue shows at least `peer_moves` (10)
   best-price changes, counted at most once per second.
2. The book clock (venue timestamp or sequence number) changes at most once,
   including cases where the clock is missing.
3. The instrument changed at least 20 times elsewhere in the requested
   interval, at a rate that predicts at least 20 changes during the pause.

Otherwise Monte warns. This gives quiet markets and markets with large
minimum price increments room to stay flat. Repeated book snapshots and
reconnects do not reset an unchanged run. A trade can reduce the quantity
the engine displays. An explicit update confirming that size change counts
as progress against the last venue-confirmed quote.

Override positive integer defaults in the top-level or per-instrument
`thresholds` object. For example, `"thresholds": {"gap_ns": 180000000000}`
allows three minutes of silence for a sparse numeric input. Calibrate on
healthy sessions. The packet limit and segment coverage check are independent.

**Interpret results as evidence.** Trades outside the displayed book, missing
clocks and low activity can mislead the detector. Replay can discard raw
heartbeat messages. A freeze without corroboration can remain a warning.
When two instruments stall at different times and each is the other's only
corroboration, local backup availability can affect the decision. For split
streams, combined file coverage can hide missing incremental events. After
a trade exhausts the best level, an update at the next level can look like
a quote change even if the venue never reported removing the old best.
