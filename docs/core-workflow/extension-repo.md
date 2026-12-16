# Extension Repo

An **extension repo** is a private repository where you define your own Rust
Signals, Python Signal wrappers, fitting scripts, and strategy-building
procedures without modifying or pushing them back into `monte`. It can be the
same repository as your [control repo](../glossary.md#hosts) or a separate one.

An extension repo contains:

1. A standalone Cargo crate depending on `monte`'s crates by path, implementing
   your private Signals against `monte-signals`.
2. A `signal_registry()` function that starts from
   `SignalRegistry::with_builtins()` and registers your private Signals.
3. Thin `signal_sampling`, `strategy_simulation`, and `monte_bot` binary
   wrappers passing that `SignalRegistry` to Monte's library entrypoints.
4. Matching Python `Signal` subclasses decorated with `@register_signal_type`,
   alongside your fitting scripts and strategy builders.

A complete working starter lives in
[`examples/extension-repo/`](../../examples/extension-repo/).

## How Registration And Validation Stay In Sync

Every signal-running entrypoint (`monte_signal_sampling::run_cli`,
`monte_runtime::strategy_simulation::run_cli`, `monte_runtime::candle_replay::run_cli`,
and `monte_runtime::bot::run_cli`)
accepts `&SignalRegistry` and derives its config `ValidationRegistry` directly
from `registry.validation_registry()`. Registering a Signal once on your
`SignalRegistry` enables it for config validation, signal sampling, strategy
simulation, dry-run, shadow-live, and live trading.

`monte-signals` exports the same helpers built-in Signals use:

- `Signal`, `SignalContext`, `SignalUpdate`, `SignalValue`, `Dependency`,
  `BuildError`, `MutableSignalState`, `SignalConstructor`, `SignalRegistry`
- Parameter parsers: `required_id`, `required_string_param`,
  `required_f64_param`, `optional_f64_param`, `optional_bool_param`,
  `required_usize_param`, `optional_usize_param`, `required_f64_array_param`,
  `required_signal_id_param`, `required_signal_id_array_param`

See [Writing A New Signal](writing-a-new-signal.md) for callback semantics,
dependency resolution, dirty flags, and testing rules.

## 1. Set Up Your Extension Repo

Copy [`examples/extension-repo/`](../../examples/extension-repo/) into your
extension repo (beside your `monte` checkout, or inside `$MONTE_CONTROL_REPO`)
and point the `monte-*` path dependencies in `Cargo.toml` at your local `monte`
checkout:

```toml
[package]
name = "my-signals"
version = "0.1.0"
edition = "2024"
rust-version = "1.95"
publish = false

[workspace]

[dependencies]
anyhow = "1"
monte-config = { path = "../monte/crates/config" }
monte-core = { path = "../monte/crates/core" }
monte-feed = { path = "../monte/crates/feed" }
monte-runtime = { path = "../monte/crates/runtime" }
monte-signal-sampling = { path = "../monte/crates/signal_sampling" }
monte-signals = { path = "../monte/crates/signals" }
tikv-jemallocator = "0.6"
```

Register your private Signals in `src/lib.rs`:

```rust
use monte_signals::SignalRegistry;

pub fn signal_registry() -> SignalRegistry {
    let mut registry = SignalRegistry::with_builtins();
    registry.register("MySignal", build_my_signal);
    registry
}
```

Then wrap the three binaries in `src/bin/`, passing `ExtensionBuildInfo` so
each binary's startup line records both Monte's commit and your extension
repo's commit (`<binary> git_commit=<monte> ext=<crate>@<ext> exe=<path>`):

- `src/bin/signal_sampling.rs`: calls
  `monte_signal_sampling::run_cli_with_extension(env::args().skip(1), &my_signals::signal_registry(), my_signals::EXTENSION_BUILD_INFO)`
- `src/bin/strategy_simulation.rs`: calls
  `monte_runtime::strategy_simulation::run_cli_with_extension(env::args().skip(1), &my_signals::signal_registry(), my_signals::EXTENSION_BUILD_INFO)`
- `src/bin/monte_bot.rs`: calls
  `monte_runtime::bot::run_cli_with_extension(env::args().skip(1), &my_signals::signal_registry(), my_signals::EXTENSION_BUILD_INFO)`

For [candle replay](candle-replay.md), an optional `src/bin/candle_replay.rs`
calls `monte_runtime::candle_replay::run_cli(env::args_os().skip(1), &my_signals::signal_registry())`.
Only Signals that can run on completed candles are available.

`monte_runtime::MONTE_GIT_COMMIT` and `monte_signal_sampling::MONTE_GIT_COMMIT`
also expose Monte's stamped commit directly, so your `build.rs` only needs to
stamp your extension repo's own commit (see `examples/extension-repo/build.rs`).
`live_viewer` and the market-data recorders do not evaluate configured Signals,
so they do not need wrappers.

## 2. Register Python Wrappers

Subclass `monte.signals.Signal` in your extension repo's Python package and
decorate it with `@register_signal_type`:

```python
from dataclasses import dataclass
from monte.signals import Signal, register_signal_type


@register_signal_type
@dataclass(frozen=True)
class MySignal(Signal):
    def __init__(self, instrument: str, window_s: float) -> None:
        super().__init__(
            name="MySignal",
            params={"instrument": instrument, "window_s": window_s},
        )
```

When scripts or tools deserialize configs without importing your module
directly, set `MONTE_SIGNAL_MODULES` to a comma-separated list of importable
module paths (with your package on `PYTHONPATH`):

```sh
export PYTHONPATH=/path/to/monte/src:/path/to/my-extension-repo/python
export MONTE_SIGNAL_MODULES=my_signals
```

`deserialize_signal` and `deserialize_signal_closure` import those modules
lazily before looking up Signal types.

## 3. Run Signal Sampling And Strategy Simulations

Point Monte's Python wrappers at your extension repo's manifest or prebuilt
binaries:

| Environment variable | Effect |
| --- | --- |
| `MONTE_CARGO_MANIFEST_PATH` | Path to your extension repo's `Cargo.toml`. Python auto-builds and runs your `signal_sampling`, `strategy_simulation`, and `candle_replay` binaries (honoring `MONTE_CARGO_PROFILE`). |
| `MONTE_SIGNAL_SAMPLING_BINARY` | Path to a prebuilt `signal_sampling` binary (overrides auto-build). |
| `MONTE_STRATEGY_SIMULATION_BINARY` | Path to a prebuilt `strategy_simulation` binary (overrides auto-build). |
| `MONTE_CANDLE_REPLAY_BINARY` | Path to a prebuilt `candle_replay` binary. Set this if your extension manifest omits that binary and you want to replay candles. |
| `MONTE_SIGNAL_MODULES` | Comma-separated Python modules to auto-import for `deserialize_signal`. |

Example:

```sh
export MONTE_CARGO_MANIFEST_PATH=/path/to/my-extension-repo/Cargo.toml
export MONTE_CARGO_PROFILE=release
export MONTE_SIGNAL_MODULES=my_signals
export PYTHONPATH=/path/to/monte/src:/path/to/my-extension-repo/python
```

Your `monte` checkout stays completely clean (`git status` is untouched).

## 4. Build And Ship Releases

`scripts/deployment/build-release.sh` accepts `--extension-manifest PATH` (or
reads `MONTE_CARGO_MANIFEST_PATH`):

```sh
sudo -u monte -H /srv/monte/scripts/deployment/build-release.sh \
    --pull \
    --extension-manifest /srv/my-extension-repo/Cargo.toml
```

It builds the stock workspace binaries first, then builds your extension repo's
binaries and atomically installs them into `target/release/` (and into the
staged bundle when `--stage DIR` is passed), replacing `monte_bot`,
`signal_sampling`, and `strategy_simulation`.

For `scripts/deployment/hosts.py` and `scripts/deployment/ship-release.py`,
set `"extension_manifest"` in your build host's JSON config (or pass
`--extension-manifest` to `ship-release.py`). Only the build host needs the
extension repo checked out; target hosts receive the compiled binaries in the
release bundle.
