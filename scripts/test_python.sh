#!/usr/bin/env bash
# Run the Python tests against Rust binaries built once up front.
#
#   scripts/test_python.sh                                    # the full suite
#   scripts/test_python.sh tests/test_strategy_simulation.py  # some test files
#   scripts/test_python.sh --build-only                       # only build the binaries
#
# Without the prebuilt paths, tests call `cargo` hundreds of times, and each call
# costs about 0.2s even when nothing needs compiling. A test that builds one
# package alone also recompiles the crates it shares with the workspace build, and
# blocks every other test that needs Cargo. This always runs the build first, so
# the tests never use a stale binary.
#
# Tests run on every core if pytest and pytest-xdist are installed, and one at a
# time with unittest otherwise. Set PYTHON to choose the interpreter.
#
# Do not run this alongside `cargo test`: they contend for target/, and Cargo can
# replace a binary while a test is using it.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if [[ "${MONTE_CARGO_PROFILE:-dev}" != "dev" ]]; then
    echo "scripts/test_python.sh: MONTE_CARGO_PROFILE must be unset (or 'dev') for tests" >&2
    exit 1
fi

# Find Python first, so a missing one fails before a long build.
is_supported() { "$1" -c 'import sys; sys.exit(sys.version_info < (3, 10))' >/dev/null 2>&1; }
has_xdist() { "$1" -c 'import pytest, xdist' >/dev/null 2>&1; }

if [[ "${1:-}" != "--build-only" ]]; then
    if [[ -z "${PYTHON:-}" ]]; then
        # Prefer an interpreter that can run the tests in parallel.
        for candidate in python3 .venv/bin/python python3.12 python3.13 python3.11 python3.10; do
            is_supported "$candidate" || continue
            PYTHON="${PYTHON:-$candidate}"
            if has_xdist "$candidate"; then
                PYTHON="$candidate"
                break
            fi
        done
    fi
    if [[ -z "${PYTHON:-}" ]] || ! is_supported "$PYTHON"; then
        echo "scripts/test_python.sh: needs Python 3.10 or newer; set PYTHON to its path" >&2
        exit 1
    fi
fi

# Make room for the build; a failure here must not stop the tests.
if [[ -z "${CI:-}" ]]; then
    python3 scripts/prune_target.py --if-below 25 || true
fi

echo "==> Building binaries for Python tests"
cargo build --workspace --locked \
    --bin signal_sampling \
    --bin strategy_simulation \
    --bin tardis_prefetch \
    --bin candle_replay \
    --bin recorder \
    --bin monte_signal_runner \
    --bin market_data_quality \
    --bin funding_sync

if [[ "${1:-}" == "--build-only" ]]; then
    exit 0
fi

TARGET_DIR="${CARGO_TARGET_DIR:-target}"
[[ "$TARGET_DIR" == /* ]] || TARGET_DIR="$REPO_ROOT/$TARGET_DIR"
export PYTHONPATH=src
export MONTE_SIGNAL_SAMPLING_BINARY="$TARGET_DIR/debug/signal_sampling"
export MONTE_STRATEGY_SIMULATION_BINARY="$TARGET_DIR/debug/strategy_simulation"
export MONTE_TARDIS_PREFETCH_BINARY="$TARGET_DIR/debug/tardis_prefetch"
export MONTE_CANDLE_REPLAY_BINARY="$TARGET_DIR/debug/candle_replay"
export MONTE_RECORDER_BINARY="$TARGET_DIR/debug/recorder"
export MONTE_SIGNAL_RUNNER_BINARY="$TARGET_DIR/debug/monte_signal_runner"

echo "==> Python tests"
if has_xdist "$PYTHON"; then
    [[ $# -gt 0 ]] || set -- tests
    exec "$PYTHON" -m pytest -n auto --dist worksteal "$@"
fi

echo "pytest and pytest-xdist are not installed, so tests run one at a time. To use every core:" >&2
echo "  $PYTHON -m venv .venv && .venv/bin/python -m pip install -r requirements-ci.txt" >&2
if [[ $# -gt 0 ]]; then
    exec "$PYTHON" -m unittest "$@"
fi
exec "$PYTHON" -m unittest discover -s tests
