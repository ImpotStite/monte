#!/usr/bin/env bash
# Run the full local test suite matching CI:
#   1. Rust workspace tests (nextest if installed, else cargo test) + doctests
#   2. Profiling feature compilation check
#   3. Deterministic live-bot simulation_test scenarios + fixed seed sweep
#   4. Pre-build Rust binaries once and run Python tests without target/ lock contention
#   5. JS tests (crates/live_viewer, data-dashboard) and docs link check
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if [[ "${MONTE_CARGO_PROFILE:-dev}" != "dev" ]]; then
    echo "scripts/test.sh: MONTE_CARGO_PROFILE must be unset (or 'dev') for tests" >&2
    exit 1
fi

# Make room for the build; a failure here must not stop the tests.
python3 scripts/prune_target.py --if-below 25 || true

echo "==> Rust workspace tests"
if command -v cargo-nextest >/dev/null 2>&1; then
    cargo nextest run --workspace --locked
    cargo test --workspace --doc --locked
else
    cargo test --workspace --locked
fi

echo "==> Rust clippy"
cargo clippy --workspace --all-targets --locked -- -D warnings

echo "==> Profiling feature check"
cargo check --workspace --all-targets --features profiling --locked

echo "==> Live-bot deterministic simulation tests"
run_sim_test() {
    if command -v cargo-nextest >/dev/null 2>&1; then
        cargo nextest run --workspace --locked --run-ignored ignored-only \
            -E 'package(monte-runtime) and test(simulation_test)'
    else
        cargo test --workspace --locked --lib simulation_test -- --ignored
    fi
}
for plan in crates/runtime/src/bot/simulation_test/scenarios/*.json; do
    PLAN="$REPO_ROOT/$plan" CHECK_DETERMINISM=1 run_sim_test
done
SEEDS=1..21 CHECK_DETERMINISM=1 run_sim_test

echo "==> Building binaries for Python tests"
cargo build --workspace --locked \
    --bin signal_sampling \
    --bin strategy_simulation \
    --bin tardis_prefetch \
    --bin candle_replay \
    --bin hellotrade_recorder

echo "==> Python lint & tests"
export PYTHONPATH=src
export MONTE_SIGNAL_SAMPLING_BINARY="$REPO_ROOT/target/debug/signal_sampling"
export MONTE_STRATEGY_SIMULATION_BINARY="$REPO_ROOT/target/debug/strategy_simulation"
export MONTE_TARDIS_PREFETCH_BINARY="$REPO_ROOT/target/debug/tardis_prefetch"
export MONTE_CANDLE_REPLAY_BINARY="$REPO_ROOT/target/debug/candle_replay"
export MONTE_HELLOTRADE_RECORDER_BINARY="$REPO_ROOT/target/debug/hellotrade_recorder"

PYTHON="${PYTHON:-python3}"
if command -v ruff >/dev/null 2>&1; then
    ruff check src tests scripts
elif "$PYTHON" -m ruff --version >/dev/null 2>&1; then
    "$PYTHON" -m ruff check src tests scripts
fi

if "$PYTHON" -c "import pytest, xdist" >/dev/null 2>&1; then
    "$PYTHON" -m pytest -n auto --dist worksteal tests
else
    "$PYTHON" -m unittest discover -s tests
fi

echo "==> JavaScript tests"
for file in crates/live_viewer/src/ui/*.js; do node --check "$file"; done
node --test crates/live_viewer/tests/*.test.mjs
npm --prefix data-dashboard test

echo "==> Repository invariants & docs link check"
"$PYTHON" scripts/check_repo_invariants.py
"$PYTHON" scripts/docs/check_links.py
