# Testing

- **Fixtures are the behavior spec.** A change to signals, venue parsers,
  actors, or strategies shows up as a fixture diff, and that diff is what a
  reviewer reads.
- **Run both suites before a PR, whatever the change touches.** The Python
  signal sampling and simulation tests build and run the Rust binaries, so a
  Rust-only change can break them. The Python suite needs Python 3.10+.
- **Never edit a fixture by hand, or regenerate one just to pass.**
  Regenerate it, then explain every changed row, column, and value;
  unexplained churn blocks the commit.
- **Normal test runs never modify checked-in fixtures.** A mismatch fails and
  leaves the working tree clean; regenerate intentionally with
  `REGENERATE_SIGNAL_FIXTURES=1` (signal sampling) or
  `REGENERATE_SIMULATION_FIXTURES=1` (simulation), then review
  `git diff tests/fixtures`.
- **Before changing a signal or venue parser,** make sure a signal sampling
  test shows the current behavior, adding one in an earlier commit if not.
- **Every input is checked in;** CI downloads no data, and tests that call
  live venue APIs or a chain are `#[ignore]`d.

Commands: [CLI Commands](../reference/cli-commands.md#fixture-checks).
Writing a signal sampling test:
[Write a New Signal](writing-a-new-signal.md).

## Contents

- [Suites](#suites)
- [Fixtures And Test Data](#fixtures-and-test-data)
- [Signal Sampling Tests](#signal-sampling-tests)
- [Simulation Tests](#simulation-tests)
- [Other Pinned Behavior](#other-pinned-behavior)
- [Making Test Data](#making-test-data)
- [Reviewing A Fixture Diff](#reviewing-a-fixture-diff)

## Suites

Run both before opening a PR, whatever the change touches:

```bash
scripts/test_rust.sh
scripts/test_python.sh
```

- `scripts/test_rust.sh` runs every Rust test, 16 at once or one per core if
  that is more, since the slowest mostly wait on timers and local sockets. This
  needs `cargo-nextest`: `cargo install cargo-nextest --locked`. Without it, the
  script uses `cargo test`, which is slower. It takes `cargo test` arguments, so
  `scripts/test_rust.sh -p monte-venues --lib` runs one crate.
- The Python suite needs Python 3.10 or newer; use `python3.12` where
  `python3` is older. A few tests also need numpy and pandas, and fail without
  them.
- Python signal sampling and simulation tests run the Rust binaries, so a
  Rust-only change can break them. `scripts/test_python.sh` builds those
  binaries once, then runs the tests. Running `unittest` directly also works,
  but takes about twice as long: each test then calls `cargo` itself.
- To install numpy and pandas, along with the `pytest` and `pytest-xdist`
  packages that run tests on every core, use
  `python3 -m venv .venv && .venv/bin/python -m pip install -r requirements-ci.txt`.
  The script finds `.venv` itself. Without `pytest-xdist` it runs one test at a
  time.
- To set up a new cloud sandbox, have your agent harness run
  `scripts/setup-sandbox.sh`. It installs the compilers, Rust, Python 3.12, and
  `.venv`. It supports Amazon Linux 2023 only; on other systems, install these
  yourself.
- To run only some tests, pass their files:
  `scripts/test_python.sh tests/test_strategy_simulation.py`.
- CI (`.github/workflows/tests.yml`) runs both suites on every PR and on
  pushes to `main`, as parallel jobs: Rust with
  `cargo nextest run --workspace --locked -j 16`, Python on 3.12 with
  `scripts/test_python.sh`.
  It downloads no data: every input is checked in.
- Rust tests that call live venue APIs or a chain are `#[ignore]`d. Run one
  with `cargo test -p <crate> -- --ignored <test path>`.

Narrower runs while iterating:

| What you changed | Fast command |
| --- | --- |
| Venue order entry (`crates/venues`) | `scripts/test_rust.sh -p monte-venues --lib` |
| Rust Signal or crate logic | `cargo test -p monte-signals` (or `-p <crate>`) |
| Signal or venue parser behavior | `PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*signal_sampling*.py'` |
| Actor, Strategy, or Simulator logic | `PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation` |
| Live bot fault handling, startup, or shutdown | Run a focused [deterministic simulation test](../architecture/deterministic-simulation-testing.md#test-a-change-locally) for the affected path. |
| Docs only (`*.md`) | `python3 scripts/docs/check_links.py` and `npm --prefix apps/docs run build` |
| **Before opening any code PR** | `cargo test --workspace` **and** `scripts/test_python.sh` |

More single-test commands are in
[CLI Commands](../reference/cli-commands.md#fixture-checks).

## Fixtures And Test Data

The glossary separates two things that share `tests/fixtures/`:

- **Fixture**: a checked-in expected output a test compares against: a
  sample table, or a simulation's actions, responses, states, and result.
- **Test data**: checked-in inputs a test reads: segments under
  `tests/fixtures/market_data/<venue>/` and raw venue messages
  (`tests/fixtures/kraken/messages*.jsonl`,
  `tests/fixtures/hellotrade/messages.jsonl`).

Test data from venues whose data may not be redistributed is synthetic. The
Binance, Bybit, OKX, Coinbase, Kraken, Hyperliquid, and Lighter segments
and the Kraken messages come from
`tests/fixtures/synthetic_market_data/`, the Databento segments from
`tests/fixtures/market_data/db/generate_synthetic.py`, the BULK segments
from `tests/fixtures/market_data/bulk/generate_synthetic.py`, the Bullet
segments from `tests/fixtures/market_data/bullet/generate_synthetic.py`, the
Upbit segment from `tests/fixtures/market_data/upbit/generate_synthetic.py`,
and the CryptoHFTData Parquet inputs from the in-test synthetic generator in
`crates/market_data_backfill/src/bin/cryptohftdata_backfill/tests.rs`. A new recording
from one of these venues goes through the generator (see its docstring);
never check in the recording itself.

Never edit a fixture by hand; regenerate it and review the diff. Never
regenerate a fixture to make a test pass without explaining every change.

## Signal Sampling Tests

`tests/test_*signal_sampling*.py`. Each runs signal sampling over test data
through the production API (`SignalSampling.run` in
`monte.signal_sampling`), which builds the `signal_sampling` binary
with cargo, and compares the sample table to a CSV fixture. Tests that
exercise a venue parser end to end (HelloTrade) first run that
venue's recorder over test data to produce segments.

Fixtures are named
`tests/fixtures/<venue>_<symbol>_<what>_<date>_<start>_<end>.csv`, with a
few in subdirectories (`hellotrade/`) that have their own READMEs.

What a signal sampling test must contain is in
[Write a New Signal](writing-a-new-signal.md): at least 200 rows, a sampler
that hits the interesting moments, and the book and trade context columns.
[Market Data Correctness](../architecture/market-data-correctness.md#fixture-requirements-for-new-feeds)
has the equivalent for a new feed.

### Regenerating

Every signal sampling test compares its output through
`assert_matches_fixture` in `tests/signal_sampling_fixture.py`. Normal runs
never modify checked-in fixtures: a mismatch fails naming the fixture and its
first differing line, leaving the working tree clean so a second run cannot
falsely pass against a rewritten file.

1. Run the tests. If a fixture fails because of an intended change, re-run with
   `REGENERATE_SIGNAL_FIXTURES=1` to rewrite it.
2. Review `git diff tests/fixtures`. Every changed row, column, and value
   must be explained by the change in hand.
3. Commit the fixtures with the change, and rerun without
   `REGENERATE_SIGNAL_FIXTURES`; the tests pass.

In CI the checkout holds the committed fixtures, so an output change that was
not committed fails the build. A new signal sampling test should compare its
output with `assert_matches_fixture` (pass `min_rows=200` to enforce the
minimum-row requirement), and write its initial fixture with
`REGENERATE_SIGNAL_FIXTURES=1`.

## Simulation Tests

`tests/test_strategy_simulation.py` runs strategy simulation
(`cargo run -p monte-runtime --bin strategy_simulation`) over
`tests/fixtures/market_data`. Each case is a directory under
`tests/fixtures/simulations/` holding its inputs (`simulation.json`,
`strategy.json`) and fixtures:

| File | Pins |
| --- | --- |
| `actions.csv` | Every order request the strategy sent, with the market and valuation it saw |
| `responses.csv` | Every simulated venue response but fills |
| `fills.csv` | Every simulated fill, with the position after each |
| `states.csv` | Each Strategy mode change, with PnL, high-water mark, drawdown, and valuation at that moment |
| `result.json` | Summary: `num_actions`, `pnl`, `closed_usd`, and per-instrument fills, volume, positions, and attempt/reject counts |

A batch case (several strategies over one window) has a `summary.json` and
one subdirectory per strategy instead.

- Regenerate with `REGENERATE_SIMULATION_FIXTURES=1`. The inline assertions
  on fill counts, positions, and PnL still run against the new numbers.
- Every result is checked for the PnL identity
  `closed_usd + sum(ending_position * ending_mark_price) == pnl` and for
  `pass_volume + aggr_volume == volume` (passive/maker + aggressive/taker).
- Run the simulation tests after any actor or strategy change. A change that
  makes any case's `pnl` reach -1000 or below needs calling out in review.

## Other Pinned Behavior

| Test | Pins |
| --- | --- |
| `every_update_round_trips_through_the_live_envelope` (`crates/market_data/src/live_publish.rs`) | Every `MarketDataUpdate` variant survives the live stream unchanged. A new field or variant needs a case with every optional field set. |
| `markets_recorded_before_the_rule_keep_their_names` (each resolver in `crates/venues`) | The instrument names already recorded for each venue. |
| Venue parser tests in `crates/market_data` | Parsing of checked-in raw messages and archives (Kraken, HelloTrade, Crystal). |
| `crates/market_data/tests/simple_strategy_replay.rs` | A small replay that drives orders from a valuation, end to end in Rust. |

Feed replay has unit tests only, no fixtures.

## Making Test Data

On-chain test data for the retired `KURU1` venue (via `--exchange kuru`) comes
from `scripts/market_data/fixture.py`, which writes the seed book snapshot from
the minute before the window and the events through 60 seconds after it, as
`SEGMENT_SECONDS=900` segments. Run it with `plan` first, then `run`; the full
example is in [Data Backfill](../operations/data-backfill/fixtures.md). Test
data for `KURU2` (the active Kuru protocol) and other on-chain venues
(`CRYSTAL`, `PENDLE`, `UNIV3`, `UNIV4`, `SLIPSTREAM`) is recorded directly by their
recorders under `tests/fixtures/market_data/<venue>/`. Keep windows short:
every segment is checked in.

## Reviewing A Fixture Diff

Review it as an independent reviewer would:

- Every changed row, column, timestamp, and value must follow from the
  intended change. Unrelated churn, missing rows, or extra rows block the
  commit until they are explained.
- Before changing a signal or venue parser, check the existing signal
  sampling tests show the current behavior. If they do not, add the missing
  test in an earlier commit, so the parser change's diff shows exactly what
  it changed.
- For simulation diffs, read actions, responses, states, and result together:
  a changed fill should explain the changed position, and the changed
  position the changed PnL.
