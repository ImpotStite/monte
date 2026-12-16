"""Cargo profile and custom binary resolution for Python wrappers.

`MONTE_CARGO_PROFILE` selects the Cargo profile: `dev` (the default) or
`release`, or any profile `Cargo.toml` defines. Tests and CI keep `dev`, which
compiles faster and keeps overflow checks and `debug_assert!`s. Research
replays on real data should set `release`, which runs the same code 5-7x faster
with identical output.

Downstream builds with private custom signals can point Python wrappers at
either:
- `MONTE_CARGO_MANIFEST_PATH`: a downstream `Cargo.toml` defining custom
  `signal_sampling`, `monte_signal_runner`, `strategy_simulation` or `candle_replay` binaries, or
- `MONTE_SIGNAL_SAMPLING_BINARY`, `MONTE_SIGNAL_RUNNER_BINARY`, `MONTE_STRATEGY_SIMULATION_BINARY` or
  `MONTE_CANDLE_REPLAY_BINARY` for a prebuilt binary.
"""

from __future__ import annotations

from collections.abc import Mapping
import os
from pathlib import Path

CARGO_PROFILE_ENV = "MONTE_CARGO_PROFILE"
CARGO_MANIFEST_PATH_ENV = "MONTE_CARGO_MANIFEST_PATH"
SIGNAL_SAMPLING_BINARY_ENV = "MONTE_SIGNAL_SAMPLING_BINARY"
SIGNAL_RUNNER_BINARY_ENV = "MONTE_SIGNAL_RUNNER_BINARY"
STRATEGY_SIMULATION_BINARY_ENV = "MONTE_STRATEGY_SIMULATION_BINARY"
CANDLE_REPLAY_BINARY_ENV = "MONTE_CANDLE_REPLAY_BINARY"
DEFAULT_CARGO_PROFILE = "dev"


def cargo_profile(env: Mapping[str, str] | None = None) -> str:
    """The profile `env` (default: the process environment) selects."""
    source = os.environ if env is None else env
    profile = source.get(CARGO_PROFILE_ENV, "").strip()
    return profile or DEFAULT_CARGO_PROFILE


def cargo_profile_args(env: Mapping[str, str] | None = None) -> list[str]:
    """Arguments for `cargo build` or `cargo run` that select the profile."""
    profile = cargo_profile(env)
    return [] if profile == DEFAULT_CARGO_PROFILE else ["--profile", profile]


def cargo_profile_dir(env: Mapping[str, str] | None = None) -> str:
    """The `target/` subdirectory the profile builds into."""
    profile = cargo_profile(env)
    return "debug" if profile == DEFAULT_CARGO_PROFILE else profile


def cargo_manifest_path(env: Mapping[str, str] | None = None) -> Path | None:
    """Custom Cargo.toml path from `MONTE_CARGO_MANIFEST_PATH`, if set."""
    source = os.environ if env is None else env
    raw = source.get(CARGO_MANIFEST_PATH_ENV, "").strip()
    if not raw:
        return None
    return Path(raw).expanduser().resolve()


def cargo_target_args(
    default_package: str,
    bin_name: str,
    env: Mapping[str, str] | None = None,
) -> list[str]:
    """Package/manifest and `--bin` flags for `cargo build` or `cargo run`."""
    manifest = cargo_manifest_path(env)
    if manifest is not None:
        return ["--manifest-path", str(manifest), "--bin", bin_name]
    return ["-p", default_package, "--bin", bin_name]


def prebuilt_binary_override(
    env_var: str,
    env: Mapping[str, str] | None = None,
) -> Path | None:
    """Prebuilt binary path from `env_var`, if set."""
    source = os.environ if env is None else env
    raw = source.get(env_var, "").strip()
    if not raw:
        return None
    return Path(raw).expanduser()
