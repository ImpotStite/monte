#!/usr/bin/env bash
# Install what a new cloud sandbox (Amazon Linux 2023) needs to build and test
# Monte. Have your agent harness run it when it sets up a new workspace. Safe to
# run again.
#
# It does not build Monte: that takes minutes, and not every task needs it.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

# The image's python3 is 3.9, which is too old for the tests.
sudo dnf install -y -q gcc gcc-c++ cmake openssl-devel perl-core python3.12

export PATH="${CARGO_HOME:-$HOME/.cargo}/bin:$PATH"
if ! command -v rustup >/dev/null; then
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs |
        sh -s -- -y --profile minimal --default-toolchain none
fi
# Installs the version in rust-toolchain.toml if it is missing.
rustc --version
rustup component add clippy rustfmt
# An agent's shell may have saved its PATH before Rust was installed, so link
# the tools into a directory that is already on it.
sudo ln -sf "${CARGO_HOME:-$HOME/.cargo}"/bin/* /usr/local/bin/

# scripts/test_python.sh finds .venv by itself.
[[ -e .venv ]] || python3.12 -m venv .venv
if ! .venv/bin/python -c 'import sys; sys.exit(sys.version_info < (3, 10))'; then
    # Do not replace it: it may hold packages someone installed for notebooks.
    echo "setup-sandbox.sh: .venv needs Python 3.10 or newer; delete it and run this again" >&2
    exit 1
fi
.venv/bin/python -m pip install -q --disable-pip-version-check -r requirements-ci.txt
