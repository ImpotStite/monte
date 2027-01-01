# CLI Commands

Copy-paste commands for common tasks. Run them from the repo root unless a
section says otherwise. For flags not shown here, run the command with `--help`.

| You want to | Go to |
| --- | --- |
| Check that a change didn't alter results | [Fixture Checks](#fixture-checks) |
| Compute Signal values from recorded data | [Signal Sampling](#signal-sampling) |
| Test a Strategy on recorded data | [Strategy Simulation](#strategy-simulation) |
| See why a simulated order was sent or filled | [Signal Viewer](#signal-viewer) |
| Print an order book from a recording | [Feed Replay](#feed-replay) |
| Fill in, index, upload or download recordings | [Market Data Maintenance](#market-data-maintenance) |
| Summarize a market's volume and spread by hour | [Market Stats](#market-stats) |
| Update a server, or check a live config | [Deployment](#deployment) |

If you haven't run anything yet, start with the [Quickstart](../quickstart.md).
Paths under `/data` are on a deployed host. To try a command without one, use the
small recordings in `tests/fixtures/market_data`.

Python commands need Python 3.10 or newer. If your `python3` is older, use a newer
one, such as `python3.12`.

## Contents

- [Environment](#environment)
- [Fixture Checks](#fixture-checks)
- [Signal Sampling](#signal-sampling)
- [Strategy Simulation](#strategy-simulation)
- [Signal Viewer](#signal-viewer)
- [Feed Replay](#feed-replay)
- [Market Data Maintenance](#market-data-maintenance)
- [Market Stats](#market-stats)
- [Deployment](#deployment)
- [Related Docs](#related-docs)

## Environment

These variables change how the commands below behave. Most local work needs only
`PYTHONPATH` and `MARKET_DATA_ROOT`.

| Variable | Used by | Meaning |
| --- | --- | --- |
| `PYTHONPATH=src` | Python scripts/tests | Makes the local `monte` package importable without installing it. |
| `MONTE_CARGO_PROFILE` | Python wrappers (`signal_sampling`, `strategy_simulation`, `candle_replay`) | Set to `release` for research runs (5–7× faster, identical output); leave unset (`dev`) for tests. |
| `MONTE_CARGO_MANIFEST_PATH` | Python wrappers, `build-release.sh` | Path to the `Cargo.toml` of an extension repo, a private repo that adds your own Signals; see [Extension Repo](../core-workflow/extension-repo.md). |
| `MONTE_SIGNAL_SAMPLING_BINARY`, `MONTE_STRATEGY_SIMULATION_BINARY`, `MONTE_CANDLE_REPLAY_BINARY` | Python wrappers | Prebuilt binary paths for signal sampling, strategy simulation and [candle replay](../core-workflow/candle-replay.md). |
| `MONTE_SIGNAL_MODULES` | `monte.signals.serde` | Comma-separated Python modules to import, so that your own Signal classes can be loaded from JSON. |
| `MARKET_DATA_ROOT` | replay, signal sampling, viewer, stats | Directory holding recorded market data. |
| `SIGNAL_SAMPLING_ROOT` | `SignalSamplingSpec(name=...)` | Where named sampling runs are written when `output_path` is left out. |
| `MONTE_LOG_FORMAT` | every Rust binary | `json` writes log lines on stderr as JSON instead of text. Most lines are still text either way; see [Log Format](../operations/recorder-setup/README.md#log-format). |
| `MONTE_PROFILE=1` | profiling builds | Prints where time was spent. The binary must be built with the `profiling` feature. |
| `MONTE_CONTROL_REPO` | deployment helpers, research scripts | Your clone of the control repo, the private repo with each server's configs; see [Control Hosts](../operations/host-roles.md#control-hosts). |
| `MONTE_RESEARCH_TARGET_HOST_CONFIG`, `MONTE_RESEARCH_SERVICES_CONFIG` | research scripts and examples | Which host to run research jobs on: its host config and services config, as paths in the control repo; see [Host Roles](../operations/host-roles.md#on-a-research-host-from-a-control-host). |

`cargo run` builds a slower debug binary by default, which is fine for a quick
check. For real data, build release binaries once and run
`target/release/<binary>` directly:

```sh
cargo build --release -p monte-signal-sampling --bin signal_sampling
cargo build --release -p monte-runtime --bin strategy_simulation
cargo build --release -p monte-runtime --bin candle_replay
```

## Fixture Checks

A fixture is a checked-in expected output. These tests run Monte on recorded data
and fail if the output differs from the fixture. [Testing](../core-workflow/testing.md)
explains how to review a difference.

All simulation fixture tests:

```sh
PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation
```

All signal sampling tests (every `tests/test_*signal_sampling*.py`):

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*signal_sampling*.py'
```

One simulation test:

```sh
PYTHONPATH=src python3 -m unittest \
  tests.test_strategy_simulation.StrategySimulationTests.test_kuru2_monusdc_20261204_simulation_matches_fixtures
```

One signal sampling test:

```sh
PYTHONPATH=src python3 -m unittest \
  tests.test_signal_sampling.SignalSamplingSpecTests.test_coinbase_monusd_bbo_csv_signal_sampling_uses_rust_engine
```

If a change is meant to alter results, regenerate the simulation fixture. This
**overwrites** the CSV files named in its `simulation.json`. Review every
difference with `git diff` before committing. A fixture with one Strategy keeps its
summary in `result.json`; one with several uses `summary.json`.

```sh
cargo run -q -p monte-runtime --bin strategy_simulation -- \
  --config tests/fixtures/simulations/kuru2_monusdc_20261204/simulation.json \
  > tests/fixtures/simulations/kuru2_monusdc_20261204/result.json
```

Regenerate signal sampling fixtures by running their tests with
`REGENERATE_SIGNAL_FIXTURES=1`, then review `git diff tests/fixtures`.

## Signal Sampling

[Signal sampling](../core-workflow/signal-sampling.md) replays recorded data and
writes Signal values to a table. You usually run it from Python. To run it from a
JSON spec ([format](config-schema.md#signal-sampling-config)):

```sh
MARKET_DATA_ROOT=tests/fixtures/market_data \
cargo run -q -p monte-signal-sampling --bin signal_sampling -- \
  --spec /path/to/spec.json \
  --output-path target/samples/samples.csv
```

- Without `--spec`, the spec JSON is read from stdin.
- Without `--output-path`, the spec must contain an `output_path` inside
  `SIGNAL_SAMPLING_ROOT` or a `name` resolvable under `SIGNAL_SAMPLING_ROOT`.
- `--format npy` writes [NumPy arrays](../core-workflow/signal-sampling.md#npy-output)
  into the directory `--output-path` names, instead of a CSV file.

Write a trace file, which [Signal Viewer](../core-workflow/signal-viewer.md) shows
in a browser:

```sh
MARKET_DATA_ROOT=tests/fixtures/market_data \
cargo run -q -p monte-signal-sampling --bin signal_sampling -- \
  --trace-json \
  --viewer-instrument KURU2.MONUSDC \
  --book-depth 50 \
  --spec /path/to/spec.json \
  --output-path target/signal-viewer-traces/trace.json
```

- Repeat `--viewer-instrument` to show more order books.
- `--book-depth` is how many price levels to show. Set it for one book with
  `--viewer-instrument-depth INSTRUMENT=DEPTH`.

Find out where the time goes. The summary is printed to stderr, and the CSV is the
same; see [Profiling](../core-workflow/profiling.md):

```sh
MONTE_PROFILE=1 cargo run -q \
  -p monte-signal-sampling \
  --features profiling \
  --bin signal_sampling -- \
  --spec /path/to/spec.json \
  --output-path target/samples/profiled.csv
```

## Strategy Simulation

A strategy simulation replays recorded data through a Strategy and fills its orders
with a simulated venue. The Python `StrategySimulation` and
`StrategySimulationBatch` classes are the easiest way to run one; see
[Build A Strategy](../core-workflow/build-a-strategy.md). To run a config they
wrote:

```sh
cargo run -q -p monte-runtime --bin strategy_simulation -- \
  --config target/simulation/simulation.json
```

With profiling:

```sh
cargo run -q \
  -p monte-runtime \
  --features profiling \
  --bin strategy_simulation -- \
  --config target/simulation/simulation.json \
  --profile
```

It prints a JSON summary with the profit or loss (`pnl`), the number of requests
sent, and results per instrument. It also writes the files named in the config's
`output`:

| File | One row per |
| --- | --- |
| `actions.csv` | Request the Strategy sent: a submit, cancel or modify |
| `responses.csv` | Reply other than a fill: an accept, reject, cancel result or expiration |
| `fills.csv` | Fill |
| `states.csv` | Change of strategy mode, with PnL and drawdown (loss from peak PnL) |

[Outputs](config-schema.md#outputs) lists every field.

## Signal Viewer

[Signal Viewer](../core-workflow/signal-viewer.md) shows a simulation in your
browser: its Signals, order books, orders and fills over time. Pass a simulation's
output directory, or the name of a checked-in fixture:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py \
  kuru2_monusdc_20261204 \
  --port 8765
```

To look closely at one moment, first list the actions or fills:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py \
  kuru2_monusdc_20261204 \
  --list-actions \
  --list-limit 20

PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py \
  kuru2_monusdc_20261204 \
  --list-fills \
  --list-limit 20
```

Then open the time around one of them. `--around-fill` takes the order ID from the
list:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py \
  kuru2_monusdc_20261204 \
  --around-fill 203 \
  --before 1s \
  --after 250ms \
  --port 8765
```

Useful flags:

- `--refresh-cache`: rebuild the trace. Use it after changing market data, the
  strategy JSON, or viewer options.
- `--print-config`: show what the viewer would use, without starting it.
- `--actions-csv`, `--fills-csv`: read these files instead of the simulation's own.
- `--source-from-cloud --colo fal`: download the recordings it needs first. A
  **colo** is a location that records its own copy of the data, such as `fal`.
  - This uses `/data/market_data/fal`, whatever data directory the simulation used.
    For another directory, add `--market-data-root /custom/fal`.
  - Data reaches each colo at slightly different times, so a colo other than the
    simulation's can show different Signal values. Each has its own trace cache.
- `--catalog-root`: where downloaded manifests (lists of recorded files) are kept,
  instead of `MARKET_DATA_CATALOG_ROOT`. The colo's name is added unless the path
  already ends in it.

## Feed Replay

Step through an instrument's recording. After each matching update, this prints the
bids and asks in its order book. Use it to check what was recorded:

```sh
cargo run -q -p monte-market-data --bin feed_replay -- \
  --instrument KURU2.MONUSDC \
  --date 2026-10-19 \
  --start-time 14:45:00 \
  --stop-time 14:46:00 \
  --type bbo \
  --market-data-root tests/fixtures/market_data
```

`--type` chooses which updates to show. Repeat it, or separate values with commas.
Without it, every update is shown:

| `--type` | Shows |
| --- | --- |
| `trade` or `trades` | Trades |
| `bbo` or `bbo_quantity` | Changes to the price or quantity of the best bid or offer (BBO) |
| `bbo_price` | Changes to the price of the best bid or offer |
| `all` | Everything |

With `--delays` instead, it prints how long messages took to arrive, and
`--latency-csv PATH` saves them for a backtest. See
[Measure Feed Delay](../core-workflow/feed-replay.md#measure-feed-delay).

## Market Data Maintenance

Recorders save market data as **segments**, files of up to 15 minutes for one
instrument. On a deployed host, services index and upload them automatically. Use
these commands to fill in missing history, or to do a step by hand.

`fal` in the examples is a colo. Commands with a `plan` form, or an `--execute`
flag, only show what they would do until you use `run` or add `--execute`.

### Backfill and recorders

A backfill records a past time range. [Data Backfill](../operations/data-backfill/README.md)
says which venues have history, and which tool to use for each.

Backfill a minute of US stock data from Databento, a market data vendor. Change
`run` to `plan` to see the steps first:

```sh
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange db \
  --start 2026-09-18T14:30:00Z \
  --end 2026-09-18T14:31:00Z \
  --market-data-root /data/market_data \
  --segment-seconds 900
```

- `--exchange db` is `EQUS.MINI`, Databento's combined feed of US exchanges.
- For one exchange, use `xnas`, `arcx`, `bats`, `xnys`, `iexg` or `edgx`, and set
  `DATABENTO_DATASET` to match. `DATABENTO_SCHEMA` optionally chooses the kind of
  data.
- Add `--skip-upload` and `--skip-catalog` to keep the result on this machine.

Backfill the retired Kuru venue. You only need this to reproduce the checked-in
Kuru fixtures:

```sh
PYTHONPATH=src python3 scripts/market_data/backfill.py plan \
  --exchange kuru \
  --start 2026-06-20T00:00:00Z \
  --end 2026-06-20T01:00:00Z \
  --market-data-root /data/market_data \
  --staging-root /data/market_data-staging \
  --seed-checkpoint /data/market_data/kuru/checkpoints/seed.checkpoint.json
```

Create test data for an on-chain venue, including the earlier data replay needs to
build the order book. See
[Fixtures](../operations/data-backfill/fixtures.md):

```sh
PYTHONPATH=src python3 scripts/market_data/fixture.py plan \
  --exchange kuru \
  --start 2026-06-20T00:00:00Z \
  --end 2026-06-20T00:15:00Z \
  --market-data-root tests/fixtures/market_data \
  --staging-root target/fixture-staging \
  --seed-checkpoint /path/to/seed.checkpoint.json \
  --skip-upload
```

### Segment index and catalog

The **segment index** is a Postgres table that lists every segment. The
**catalog** is a set of local files, called manifests, that list the segments for
each market and day. See [Segment Index](../architecture/segment-index.md).

Recorders announce each finished segment in a directory called the **spool**. On a
deployed host, a timer adds them to the index a minute after its last run finished.
To do it now:

```sh
sudo systemctl start monte-spool-ingest.service
```

Without that service, run the script yourself. **Never run it while the timer is
on:** only the service locks the spool, so the two could process it at once.

```sh
PYTHONPATH=src python3 scripts/market_data/metadata_db.py ingest-spool \
  --market-data-root /data/market_data/fal \
  --spool-root /data/monte-segment-spool \
  --colo fal \
  --table-name market_data_segments
```

Build the catalog from the files on disk. `--closed-only` skips files still being
written:

```sh
PYTHONPATH=src python3 scripts/market_data/catalog.py build \
  --market-data-root /data/market_data/fal \
  --catalog-root /data/monte-catalog/fal \
  --closed-only
```

### Upload and fetch

Segments are kept in object storage, such as an S3 bucket. `--remote` is an
[rclone](https://rclone.org/) remote and bucket name.

Upload the segments that the index lists as not uploaded yet:

```sh
PYTHONPATH=src python3 scripts/market_data/sync.py upload-db \
  --market-data-root /data/market_data/fal \
  --remote hetzner:your-bucket-name \
  --colo fal \
  --table-name market_data_segments \
  --verify-local-sha256 \
  --execute
```

Then write one UTC day's manifests from the index, so that other machines can find
the segments. `upload-manifests` compares checksums across the whole catalog and
uploads only new and changed manifests:

```sh
PYTHONPATH=src python3 scripts/market_data/metadata_db.py export-manifests \
  --market-data-root /data/market_data/fal \
  --catalog-root /data/monte-catalog/fal \
  --date 2026-06-20 \
  --colo fal \
  --table-name market_data_segments

PYTHONPATH=src python3 scripts/market_data/sync.py upload-manifests \
  --catalog-root /data/monte-catalog/fal \
  --remote hetzner:your-bucket-name \
  --colo fal \
  --execute
```

The older way uploads from the catalog, without the index:

```sh
PYTHONPATH=src python3 scripts/market_data/sync.py upload \
  --market-data-root /data/market_data/fal \
  --catalog-root /data/monte-catalog/fal \
  --remote hetzner:your-bucket-name \
  --colo fal \
  --execute
```

Download one market's segments for one day. A partition is
`<venue>/<symbol>/default/<date>`:

```sh
PYTHONPATH=src python3 scripts/market_data/sync.py fetch-partition \
  --market-data-root /data/market_data/fal \
  --catalog-root /data/monte-catalog/fal \
  --remote hetzner:your-bucket-name \
  --colo fal \
  --partition KURU2/MONUSDC/default/2026-11-10 \
  --execute
```

If the download leaves no local manifest, `fetch-partition --execute`
reports the missing manifest and exits with a nonzero status.

## Market Stats

[Market stats](../operations/market-stats.md) are hourly figures for a market, such
as volume and average spread. To compute one day by hand:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats.py \
  --instrument KURU2.MONUSDC \
  --date 2026-11-10 \
  --colo fal \
  --output target/market-stats/kuru2_monusdc_2026-11-10.csv \
  --format csv
```

For only the average spread of a fixed quantity, use the spread-only job. Most of its
flags are the same:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_spread.py --help
```

Save the CSV to Postgres, updating any rows already there for the same hours:

```sh
MARKET_STATS_DATABASE_URL="$DATABASE_URL" \
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats_db.py upsert \
  --csv target/market-stats/kuru2_monusdc_2026-11-10.csv
```

## Deployment

See [Deployment](../operations/deployment.md) for the whole process. These tools
prepare hosts and their services:

```sh
PYTHONPATH=src python3 scripts/deployment/hosts.py --help
PYTHONPATH=src python3 scripts/deployment/services.py --help
```

Pull and rebuild the release binaries on a host, as the service user (see
[Pull and rebuild](../operations/deployment.md#pull-and-rebuild)):

```sh
sudo -u monte -H /srv/monte/scripts/deployment/build-release.sh --pull
```

Check a live config without connecting to a venue. `--dry-run` builds the whole
Strategy; `--validate-only` only checks the config:

```sh
cargo run -q -p monte-runtime --bin monte_bot -- \
  --config /path/to/runtime-config.json \
  --strategy /path/to/strategy.json \
  --dry-run
```

Authorize a Strategy's key to trade on KURU2. Each Strategy has an **owner key**,
which controls its funds, and a **trading key**, which can only trade. This records
the owner's permission on chain, through Kuru Relay, the service that submits KURU2
orders:

```sh
kuru2_onboard \
  --secrets-env "$HOME/.config/monte/onboard.env" --submit --expiry-days "$DAYS"
```

- **Without `--submit`, it only checks and prints the plan.** Do that first.
- `--expiry-days` is how long the permission lasts. Choose it under your own
  account policy.
- The env file holds `RPC_URL`, `KURU2_OWNER_ADDRESS` and `STRATEGY_PRIVATE_KEY`,
  the trading key.
- Use a binary you have reviewed, on a machine you trust, and keep the owner key on
  a hardware wallet.

Follow the [owner signing procedure](../venues/order-entry/kuru2.md) for the full
steps.

## Related Docs

- [Config Schema](config-schema.md)
- [SignalSampling](../core-workflow/signal-sampling.md)
- [Signal Viewer](../core-workflow/signal-viewer.md)
- [Build A Strategy](../core-workflow/build-a-strategy.md)
- [Market Stats](../operations/market-stats.md)
- [Data Backfill](../operations/data-backfill/README.md)
