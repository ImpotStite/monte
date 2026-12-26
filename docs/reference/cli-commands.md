# CLI Commands

A lookup of common repo commands, grouped by task. Run from the repo root
unless noted; each command's `--help` is the source of truth for less common
flags.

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

| Variable | Used by | Meaning |
| --- | --- | --- |
| `PYTHONPATH=src` | Python scripts/tests | Makes the local `monte` package importable without installing it. |
| `MONTE_CARGO_PROFILE` | Python wrappers (`signal_sampling`, `strategy_simulation`, `candle_replay`) | Set to `release` for research runs (5–7× faster, identical output); leave unset (`dev`) for tests. |
| `MONTE_CARGO_MANIFEST_PATH` | Python wrappers, `build-release.sh` | Path to an extension repo's `Cargo.toml`; see [Extension Repo](../core-workflow/extension-repo.md). |
| `MONTE_SIGNAL_SAMPLING_BINARY`, `MONTE_STRATEGY_SIMULATION_BINARY`, `MONTE_CANDLE_REPLAY_BINARY` | Python wrappers | Prebuilt binary paths for signal sampling, strategy simulation and [candle replay](../core-workflow/candle-replay.md). |
| `MONTE_SIGNAL_MODULES` | `monte.signals.serde` | Comma-separated Python module names to auto-import for custom Signal deserialization. |
| `MARKET_DATA_ROOT` | replay, signal sampling, viewer, stats | Local root containing normalized historical market-data files. |
| `SIGNAL_SAMPLING_ROOT` | `SignalSamplingSpec(name=...)` | Root for named sampling runs when `output_path` is omitted. |
| `MONTE_PROFILE=1` | profiling builds | Enables runtime profile output when the binary was built with the `profiling` feature. |
| `RUST_LOG` | Rust binaries using logging | Optional log filtering. |
| `MONTE_CONTROL_REPO` | deployment helpers, research scripts | Your clone of the control repo, which holds the colos file and each host's configs; see [Control Hosts](../operations/host-roles.md#control-hosts). |
| `MONTE_RESEARCH_TARGET_HOST_CONFIG`, `MONTE_RESEARCH_SERVICES_CONFIG` | research scripts and examples | The host config of the host to run jobs on and a services config, relative to the control repo; see [Host Roles](../operations/host-roles.md#on-a-research-host-from-a-control-host). |

Cargo is fine while developing. For repeated work, build release binaries once
and call `target/release/<binary>` directly:

```sh
cargo build --release -p monte-signal-sampling --bin signal_sampling
cargo build --release -p monte-runtime --bin strategy_simulation
cargo build --release -p monte-runtime --bin candle_replay
```

## Fixture Checks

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

Regenerate a simulation fixture on purpose. This writes to the output paths in
the fixture's `simulation.json`; review the `actions.csv`, `responses.csv`,
`fills.csv`, `states.csv`, and summary JSON diffs. Single-case fixtures store stdout in
`result.json`; batch fixtures use `summary.json`.

```sh
cargo run -q -p monte-runtime --bin strategy_simulation -- \
  --config tests/fixtures/simulations/kuru2_monusdc_20261204/simulation.json \
  > tests/fixtures/simulations/kuru2_monusdc_20261204/result.json
```

## Signal Sampling

Run from a JSON spec:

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

Build a trace JSON for Signal Viewer:

```sh
MARKET_DATA_ROOT=tests/fixtures/market_data \
cargo run -q -p monte-signal-sampling --bin signal_sampling -- \
  --trace-json \
  --viewer-instrument KURU2.MONUSDC \
  --book-depth 50 \
  --spec /path/to/spec.json \
  --output-path target/signal-viewer-traces/trace.json
```

- Repeat `--viewer-instrument` to display more books.
- Override one book's depth with `--viewer-instrument-depth INSTRUMENT=DEPTH`.

With profiling (summary on stderr; CSV unchanged; see
[Profiling](../core-workflow/profiling.md)):

```sh
MONTE_PROFILE=1 cargo run -q \
  -p monte-signal-sampling \
  --features profiling \
  --bin signal_sampling -- \
  --spec /path/to/spec.json \
  --output-path target/samples/profiled.csv
```

## Strategy Simulation

Run one simulation config:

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

Outputs (each CSV only when the spec's `output` gives its path):

- `actions.csv`: strategy submit, cancel, modify, and IOC decisions.
- `responses.csv`: order acceptances, rejections, cancel responses, and
  expirations.
- `fills.csv`: fills, with the same columns as `responses.csv`.
- `states.csv`: one row per strategy mode change, with PnL, drawdown, and
  fair value validity.
- stdout JSON: single-case runs have top-level `num_actions`, `pnl`, `closed_usd`, and
  `instr_stats`; batch runs have a top-level `strategies` map keyed by case
  name. An `output` `summary_json` path also writes it to a file.

The Python `StrategySimulation` and `StrategySimulationBatch` helpers are
usually better for building configs; see
[Build A Strategy](../core-workflow/build-a-strategy.md).

## Signal Viewer

Open a checked-in simulation fixture or an output directory:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py \
  kuru2_monusdc_20261204 \
  --port 8765
```

List actions or fills before opening a focused trace:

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

Focus around a fill:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py \
  kuru2_monusdc_20261204 \
  --around-fill 203 \
  --before 1s \
  --after 250ms \
  --port 8765
```

Useful flags:

- `--refresh-cache`: rebuild the trace after changing market data, strategy
  JSON, or viewer options.
- `--source-from-cloud --colo fal`: fetch the required partitions of that colo's
  recordings before building the trace. Selecting a colo overrides the saved
  market data root and uses `/data/market_data/fal` in this example. To use a
  custom tree, pass `--market-data-root /custom/fal` with the matching colo.
  Relative market data paths start at the directory where you run the command.
  Each colo has its own trace cache. Choosing a different colo from the
  simulation can change packet arrival times and reconstructed signal values.
- `--catalog-root` overrides `MARKET_DATA_CATALOG_ROOT` for cached manifests.
  The viewer appends the selected colo unless the directory already ends in it.
- `--actions-csv`, `--fills-csv`: override simulation CSV paths.
- `--print-config`: show inferred inputs without starting the server.

See [Signal Viewer](../core-workflow/signal-viewer.md).

## Feed Replay

Print feed-owned books after matching updates:

```sh
cargo run -q -p monte-market-data --bin feed_replay -- \
  --instrument KURU2.MONUSDC \
  --date 2026-10-19 \
  --start-time 14:45:00 \
  --stop-time 14:46:00 \
  --type bbo \
  --market-data-root tests/fixtures/market_data
```

`--type` can be repeated or comma-separated: `trade`, `trades`, `bbo`,
`bbo_quantity`, `bbo_price`, or `all`. Omitted, it prints all matching
updates.

## Market Data Maintenance

See also [Data Backfill](../operations/data-backfill/README.md).

### Backfill and recorders

Plan a bounded Databento or Kuru backfill (change `plan` to
`run` to execute; add `--skip-upload` and `--skip-catalog` for local-only
work). Kuru is retired and nothing records it now; the example below is kept
because it reproduces the checked-in Kuru fixtures:

```sh
PYTHONPATH=src python3 scripts/market_data/backfill.py plan \
  --exchange kuru \
  --start 2026-06-20T00:00:00Z \
  --end 2026-06-20T01:00:00Z \
  --market-data-root /data/market_data \
  --staging-root /data/market_data-staging \
  --seed-checkpoint /data/market_data/kuru/checkpoints/seed.checkpoint.json
```

Databento backfill (timestamps only; no block, checkpoint, or RPC options —
use `--exchange db` for `EQUS.MINI`, or `--exchange xnas` / `arcx` / `bats` /
`xnys` / `iexg` / `edgx` with matching `DATABENTO_DATASET` and optional
`DATABENTO_SCHEMA` for single-exchange feeds):

```sh
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange db \
  --start 2026-09-18T14:30:00Z \
  --end 2026-09-18T14:31:00Z \
  --market-data-root /data/market_data \
  --segment-seconds 900
```

Create an on-chain fixture window with replay warmup (change `plan` to `run` to
execute):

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

Ingest finalized segment events now, on a deployed host:

```sh
sudo systemctl start monte-spool-ingest.service
```

- `monte-spool-ingest.timer` runs this service independently of uploads, one
  minute after each completed run.
- The installed script supplies the environment and locks the spool. Use the
  service whenever the timer is enabled.

Standalone ingest into Postgres. Do not run it concurrently with the ingestion
service: the direct CLI does not take the service script's spool lock.

```sh
PYTHONPATH=src python3 scripts/market_data/metadata_db.py ingest-spool \
  --market-data-root /data/market_data/fal \
  --spool-root /data/monte-segment-spool \
  --colo fal \
  --table-name market_data_segments
```

Build local catalog manifests:

```sh
PYTHONPATH=src python3 scripts/market_data/catalog.py build \
  --market-data-root /data/market_data/fal \
  --catalog-root /data/monte-catalog/fal \
  --closed-only
```

### Upload and fetch

Upload pending segments listed in Postgres:

```sh
PYTHONPATH=src python3 scripts/market_data/sync.py upload-db \
  --market-data-root /data/market_data/fal \
  --remote hetzner:your-bucket-name \
  --colo fal \
  --table-name market_data_segments \
  --verify-local-sha256 \
  --execute
```

Export uploaded rows for one UTC date as manifests, then upload them:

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

Legacy manifest-driven upload:

```sh
PYTHONPATH=src python3 scripts/market_data/sync.py upload \
  --market-data-root /data/market_data/fal \
  --catalog-root /data/monte-catalog/fal \
  --remote hetzner:your-bucket-name \
  --colo fal \
  --execute
```

Fetch one catalog partition:

```sh
PYTHONPATH=src python3 scripts/market_data/sync.py fetch-partition \
  --market-data-root /data/market_data/fal \
  --catalog-root /data/monte-catalog/fal \
  --remote hetzner:your-bucket-name \
  --colo fal \
  --partition KURU/MONUSDC/default/2026-06-20 \
  --execute
```

## Market Stats

Compute hourly market stats:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats.py \
  --instrument KURU2.MONUSDC \
  --date 2026-11-10 \
  --colo fal \
  --output target/market-stats/kuru2_monusdc_2026-11-10.csv \
  --format csv
```

To report only the average spread for a fixed quantity, use the spread-only job,
which takes the same shape:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_spread.py --help
```

Upsert one hourly stats CSV into Postgres:

```sh
MARKET_STATS_DATABASE_URL="$DATABASE_URL" \
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats_db.py upsert \
  --csv target/market-stats/kuru2_monusdc_2026-11-10.csv
```

See [Market Stats](../operations/market-stats.md).

## Deployment

Deployment helpers:

```sh
PYTHONPATH=src python3 scripts/deployment/hosts.py --help
PYTHONPATH=src python3 scripts/deployment/services.py --help
```

Pull and rebuild the release binaries on a host, as the service user (see
[Pull and rebuild](../operations/deployment.md#pull-and-rebuild)):

```sh
sudo -u monte -H /srv/monte/scripts/deployment/build-release.sh --pull
```

Check that a runtime config and strategy assemble into a strategy process
without connecting to a venue (`--validate-only` only parses the config):

```sh
cargo run -q -p monte-runtime --bin monte_bot -- \
  --config /path/to/runtime-config.json \
  --strategy /path/to/strategy.json \
  --dry-run
```

Onboard a KURU2 strategy's trading key for Kuru Relay (owner grant plus
EIP-7702 delegation, in one Relay request). The env file holds `RPC_URL`,
`KURU2_OWNER_ADDRESS` and `STRATEGY_PRIVATE_KEY`. Use a reviewed binary on
a trusted administration host and keep the owner key on a hardware wallet.
Without `--submit` the tool only checks and prints the plan. For a new grant,
choose a positive number of days under your account policy and follow the
[owner signing procedure](../venues/order-entry/kuru2.md).

```sh
kuru2_onboard \
  --secrets-env "$HOME/.config/monte/onboard.env" --submit --expiry-days "$DAYS"
```

## Related Docs

- [Config Schema](config-schema.md)
- [SignalSampling](../core-workflow/signal-sampling.md)
- [Signal Viewer](../core-workflow/signal-viewer.md)
- [Build A Strategy](../core-workflow/build-a-strategy.md)
- [Market Stats](../operations/market-stats.md)
- [Data Backfill](../operations/data-backfill/README.md)
