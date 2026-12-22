#!/bin/sh
# Build the release binaries that services run from target/release.
#
# Run as the service user, which owns the checkout and its Rust toolchain:
#
#   sudo -u monte -H /srv/monte/scripts/deployment/build-release.sh --pull
#
# --pull fast-forwards the checkout first. A build as root leaves files in
# target/ that the service user cannot replace, breaking every later build,
# so this refuses to run as root.
#
# --extension-manifest PATH (or MONTE_CARGO_MANIFEST_PATH) also builds the
# binaries from an extension repo's Cargo.toml and installs them into
# target/release (and into DIR/bin when staging), replacing the matching stock
# binaries (such as monte_bot, signal_sampling, and strategy_simulation).
#
# --stage DIR also copies the binaries it built into DIR/bin, writes their
# commit to DIR/COMMIT, and writes their SHA-256 checksums to DIR/SHA256SUMS,
# for scripts/deployment/ship-release.py to verify and install on another host.
# It refuses a checkout with uncommitted changes, since those binaries would
# match no commit the other host could check out.
#
# Everything runs inside main so that a pull which changes this file cannot
# change the script mid-run: sh has read all of it before main starts.
set -eu

PACKAGES="-p monte-market-data -p monte-market-data-recorder
    -p monte-market-data-backfill -p monte-signal-sampling
    -p monte-runtime -p monte-live-viewer"

usage() {
    echo "usage: build-release.sh [--pull] [--extension-manifest PATH] [--stage DIR]" >&2
    exit 2
}

resolve_cargo() {
    if [ -x "$HOME/.cargo/bin/cargo" ]; then
        printf '%s\n' "$HOME/.cargo/bin/cargo"
    elif [ -n "${CARGO_HOME:-}" ] && [ -x "$CARGO_HOME/bin/cargo" ]; then
        printf '%s\n' "$CARGO_HOME/bin/cargo"
    elif command -v cargo >/dev/null 2>&1; then
        command -v cargo
    else
        echo "build-release.sh: cargo not found in \$HOME/.cargo/bin, \$CARGO_HOME/bin, or PATH" >&2
        exit 1
    fi
}

sha256_files() {
    if command -v sha256sum >/dev/null 2>&1; then
        LC_ALL=C sha256sum "$@"
    elif command -v shasum >/dev/null 2>&1; then
        LC_ALL=C shasum -a 256 "$@"
    else
        echo "build-release.sh: neither sha256sum nor shasum found" >&2
        exit 1
    fi
}

main() {
    if [ "$(id -u)" -eq 0 ]; then
        echo "build-release.sh: refusing to build as root; run it as the service user (sudo -u monte -H ...)" >&2
        exit 1
    fi
    pull=false
    stage=
    extension_manifest=${MONTE_CARGO_MANIFEST_PATH:-}
    while [ $# -gt 0 ]; do
        case "$1" in
            --pull) pull=true ;;
            --extension-manifest) [ $# -ge 2 ] || usage; extension_manifest=$2; shift ;;
            --stage) [ $# -ge 2 ] || usage; stage=$2; shift ;;
            *) usage ;;
        esac
        shift
    done
    cd "$(dirname "$0")/../.."
    if $pull; then
        git pull --ff-only
    fi
    CARGO=$(resolve_cargo)
    # The fallbacks can find a cargo that ignores rust-toolchain.toml, such as
    # a distro one: say which built the binaries.
    echo "build-release.sh: building with $CARGO ($("$CARGO" --version))" >&2
    # Untracked files count only where the binaries are built from, the same
    # paths crates/build_git_commit.rs stamps -dirty for: cargo builds an
    # untracked src/bin/*.rs too.
    if [ -n "$stage" ] && {
        [ -n "$(git status --porcelain --untracked-files=no)" ] ||
            [ -n "$(git status --porcelain -- crates Cargo.toml Cargo.lock)" ]
    }; then
        echo "build-release.sh: refusing to stage a build of a checkout with uncommitted changes" >&2
        exit 1
    fi
    ext_root=
    if [ -n "$extension_manifest" ]; then
        ext_dir=$(dirname "$extension_manifest")
        if [ -d "$ext_dir" ]; then
            ext_root=$(git -C "$ext_dir" rev-parse --show-toplevel 2>/dev/null || true)
        fi
        if [ -n "$stage" ] && [ -n "$ext_root" ] && {
            [ -n "$(git -C "$ext_root" status --porcelain --untracked-files=no)" ] ||
                [ -n "$(git -C "$ext_dir" status --porcelain -- src build.rs Cargo.toml Cargo.lock)" ]
        }; then
            echo "build-release.sh: refusing to stage a build of an extension repo with uncommitted changes ($ext_root)" >&2
            exit 1
        fi
    fi
    # shellcheck disable=SC2086 # PACKAGES is a list of arguments.
    "$CARGO" build --release --locked $PACKAGES --bins
    if [ -n "$extension_manifest" ]; then
        build_extension_binaries "$extension_manifest"
    fi
    if [ -n "$stage" ]; then
        stage_binaries "$stage" "$extension_manifest" "$ext_root"
    fi
    git log -1 --format='built %h %s'
    if [ -n "$ext_root" ]; then
        git -C "$ext_root" log -1 --format='built extension %h %s'
    fi
}

# Build extension repo binaries and atomically place them into target/release
# so systemd units and local tools pick them up.
build_extension_binaries() {
    manifest=$1
    "$CARGO" build --release --manifest-path "$manifest" --bins
    mkdir -p target/release
    ext_list=$(mktemp)
    trap 'rm -f "$ext_list"' EXIT
    "$CARGO" build --release --manifest-path "$manifest" --bins \
        --message-format=json-render-diagnostics \
        | grep -o '"executable":"[^"]*"' | cut -d'"' -f4 | sort -u >"$ext_list"
    if [ ! -s "$ext_list" ]; then
        echo "build-release.sh: extension manifest $manifest produced no binaries" >&2
        exit 1
    fi
    while IFS= read -r exe; do
        name=$(basename "$exe")
        tmp="target/release/.${name}.ext.$$"
        cp -p "$exe" "$tmp"
        mv -f "$tmp" "target/release/$name"
    done <"$ext_list"
    rm -f "$ext_list"
    trap - EXIT
}

# Copy exactly the binaries this build produced, not every executable left in
# target/release by earlier builds. The build above is done, so this cargo run
# only reports its artifacts.
stage_binaries() {
    stage_dir=$1
    manifest=$2
    stage_ext_root=$3
    rm -rf "$stage_dir"
    mkdir -p "$stage_dir/bin"
    # shellcheck disable=SC2086
    "$CARGO" build --release --locked $PACKAGES --bins \
        --message-format=json-render-diagnostics \
        | grep -o '"executable":"[^"]*"' | cut -d'"' -f4 | sort -u >"$stage_dir/executables"
    if [ ! -s "$stage_dir/executables" ]; then
        echo "build-release.sh: cargo reported no binaries to stage" >&2
        exit 1
    fi
    while IFS= read -r exe; do
        cp -p "$exe" "$stage_dir/bin/"
    done <"$stage_dir/executables"
    if [ -n "$manifest" ]; then
        "$CARGO" build --release --manifest-path "$manifest" --bins \
            --message-format=json-render-diagnostics \
            | grep -o '"executable":"[^"]*"' | cut -d'"' -f4 | sort -u >"$stage_dir/extension_executables"
        while IFS= read -r exe; do
            cp -p "$exe" "$stage_dir/bin/"
        done <"$stage_dir/extension_executables"
        rm "$stage_dir/extension_executables"
    fi
    rm "$stage_dir/executables"
    git rev-parse HEAD >"$stage_dir/COMMIT"
    if [ -n "$stage_ext_root" ]; then
        git -C "$stage_ext_root" rev-parse HEAD >"$stage_dir/EXTENSION_COMMIT"
    fi
    (cd "$stage_dir" && sha256_files bin/* >SHA256SUMS)
    echo "staged $(ls "$stage_dir/bin" | wc -l | tr -d ' ') binaries in $stage_dir"
}

main "$@"
exit
