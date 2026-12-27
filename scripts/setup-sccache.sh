#!/usr/bin/env bash
# Install sccache (with S3 support), start its daemon against the shared Hetzner
# Object Storage cache, and configure ~/.cargo/config.toml so every later cargo
# command in this VM uses it without per-shell env vars.
#
# Incremental compilation stays on: without it, rebuilding the tests after an
# edit to monte-venues takes about four times as long. sccache cannot cache
# crates compiled incrementally, so it serves the third-party ones.
#
# The linker is left alone: Rust already links with LLD on x86_64 Linux, and
# changing linker flags recompiles every dependency once.
#
# Usage:
#   ./scripts/setup-sccache.sh
#
# Requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY in the environment.
# Without them, or if the cache is unreachable, Cargo keeps its defaults.
set -euo pipefail

SCCACHE_VERSION="${SCCACHE_VERSION:-v0.21.0}"
SCCACHE_BIN="${HOME}/.local/bin/sccache"
CARGO_CONFIG="${HOME}/.cargo/config.toml"

SCCACHE_BUCKET="${SCCACHE_BUCKET:-monte-artifacts}"
SCCACHE_ENDPOINT="${SCCACHE_ENDPOINT:-https://nbg1.your-objectstorage.com}"
SCCACHE_REGION="${SCCACHE_REGION:-nbg1}"
SCCACHE_S3_KEY_PREFIX="${SCCACHE_S3_KEY_PREFIX:-monte-x86_64-linux}"

if [[ "$(uname -s)" != "Linux" || "$(uname -m)" != "x86_64" ]]; then
    echo "scripts/setup-sccache.sh: only Linux x86_64 is supported" >&2
    exit 1
fi

CONFIG_MARKER="# Managed by monte scripts/setup-sccache.sh"

# Go back to Cargo's defaults, leaving alone a config this script did not write.
remove_cargo_config() {
    if grep -qxF "$CONFIG_MARKER" "$CARGO_CONFIG" 2>/dev/null; then
        rm "$CARGO_CONFIG"
    fi
}

if [[ -z "${AWS_ACCESS_KEY_ID:-}" || -z "${AWS_SECRET_ACCESS_KEY:-}" ]]; then
    echo "scripts/setup-sccache.sh: AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY not set; not enabling sccache" >&2
    remove_cargo_config
    exit 0
fi

if [[ ! -x "$SCCACHE_BIN" ]]; then
    echo "==> Installing sccache ${SCCACHE_VERSION} to ${SCCACHE_BIN}"
    mkdir -p "${HOME}/.local/bin"
    tmp_dir="$(mktemp -d)"
    curl -fsSL \
        "https://github.com/mozilla/sccache/releases/download/${SCCACHE_VERSION}/sccache-${SCCACHE_VERSION}-x86_64-unknown-linux-musl.tar.gz" \
        | tar -xz --strip-components=1 -C "$tmp_dir" \
            "sccache-${SCCACHE_VERSION}-x86_64-unknown-linux-musl/sccache"
    mv "${tmp_dir}/sccache" "$SCCACHE_BIN"
    chmod +x "$SCCACHE_BIN"
    rm -rf "$tmp_dir"
fi

"$SCCACHE_BIN" --stop-server >/dev/null 2>&1 || true
if SCCACHE_IDLE_TIMEOUT=0 \
    SCCACHE_BUCKET="$SCCACHE_BUCKET" \
    SCCACHE_ENDPOINT="$SCCACHE_ENDPOINT" \
    SCCACHE_REGION="$SCCACHE_REGION" \
    SCCACHE_S3_KEY_PREFIX="$SCCACHE_S3_KEY_PREFIX" \
    "$SCCACHE_BIN" --start-server; then
    mkdir -p "${HOME}/.cargo"
    cat > "$CARGO_CONFIG" <<EOF
${CONFIG_MARKER}
[build]
rustc-wrapper = "${SCCACHE_BIN}"
EOF
    echo "==> Configured ${CARGO_CONFIG} with sccache (s3://${SCCACHE_BUCKET}/${SCCACHE_S3_KEY_PREFIX}/)"
    "$SCCACHE_BIN" --show-stats | grep -E "Cache location|Version \(client\)"
else
    echo "scripts/setup-sccache.sh: sccache failed to connect to s3://${SCCACHE_BUCKET}; not enabling it" >&2
    remove_cargo_config
fi
