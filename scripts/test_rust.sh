#!/usr/bin/env bash
# Run the Rust tests, many at once, since the slowest mostly wait.
#
#   scripts/test_rust.sh                          # the whole workspace
#   scripts/test_rust.sh -p monte-venues --lib    # any `cargo test` arguments
#
# With cargo-nextest installed, this runs 16 tests at once, or one per core if that
# is more, as CI does. nextest runs each test in its own process, so tests that set
# environment variables do not wait for each other. It cannot run doctests, so
# `cargo test` runs those after.
#
# Without it, or with `--doc` or arguments after `--`, this is `cargo test`, which
# runs one test per core. The monte-venues tests get 32 threads, since they mostly
# wait on timers and local sockets. Other crates keep the default: some of their
# tests check timing and fail when many share a process.
#
# RUST_TEST_THREADS, if set, applies to every crate.
set -euo pipefail

# Cargo calls this script again to run each test binary: see the export below.
if [[ "${1:-}" == "--run-binary" ]]; then
    shift
    case "$(basename "$1")" in
        monte_venues-*) export RUST_TEST_THREADS="${RUST_TEST_THREADS:-32}" ;;
    esac
    exec "$@"
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

# Make room for the build; a failure here must not stop the tests.
if [[ -z "${CI:-}" ]]; then
    python3 scripts/prune_target.py --if-below 25 || true
fi

[[ $# -gt 0 ]] || set -- --workspace

use_nextest=true
doctests=true   # only if the arguments just choose packages, as in `cargo test`
previous=
for arg in "$@"; do
    case "$arg" in
        -- | --doc) use_nextest=false ;;
        --workspace | --all | -p | --package | --exclude | -p?* | --package=* | --exclude=*) ;;
        *) [[ "$previous" =~ ^(-p|--package|--exclude)$ ]] || doctests=false ;;
    esac
    previous="$arg"
done

if $use_nextest && command -v cargo-nextest >/dev/null 2>&1; then
    threads="${RUST_TEST_THREADS:-}"
    if [[ -z "$threads" ]]; then
        threads="$(getconf _NPROCESSORS_ONLN)"
        ((threads >= 16)) || threads=16
    fi
    cargo nextest run --locked --no-fail-fast -j "$threads" "$@"
    if $doctests; then
        cargo test --locked --doc "$@"
    fi
    exit 0
fi
if $use_nextest; then
    echo "cargo-nextest is not installed, so the tests take longer. To install it:" >&2
    echo "  cargo install cargo-nextest --locked" >&2
fi

host="$(rustc -vV | sed -n 's/^host: //p' | tr 'a-z-' 'A-Z_')"
# Cargo splits this at spaces, so it does not work from a path containing one.
export "CARGO_TARGET_${host}_RUNNER=$REPO_ROOT/scripts/test_rust.sh --run-binary"

exec cargo test --locked "$@"
