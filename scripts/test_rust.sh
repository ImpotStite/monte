#!/usr/bin/env bash
# Run the Rust tests, with more threads for crates whose tests mostly wait.
#
#   scripts/test_rust.sh                          # the whole workspace
#   scripts/test_rust.sh -p monte-venues --lib    # any `cargo test` arguments
#
# `cargo test` runs one test per core. The monte-venues tests spend most of their
# time waiting on timers and local sockets, so running 32 at once is several times
# faster. Other crates keep the default: some of their tests check timing and
# fail when many run at once. RUST_TEST_THREADS, if set, applies to every crate.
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

host="$(rustc -vV | sed -n 's/^host: //p' | tr 'a-z-' 'A-Z_')"
# Cargo splits this at spaces, so it does not work from a path containing one.
export "CARGO_TARGET_${host}_RUNNER=$REPO_ROOT/scripts/test_rust.sh --run-binary"

[[ $# -gt 0 ]] || set -- --workspace
exec cargo test --locked "$@"
