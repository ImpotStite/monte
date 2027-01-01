# Contributing to monte

Thank you for your interest in contributing! This guide covers how to set up your environment, run tests, review fixtures, and submit pull requests.

Before making substantial changes, also read [AGENTS.md](AGENTS.md) (our detailed engineering checklists for signals, parsers, market-data sources, trading venues, and actors) and the [Glossary](docs/glossary.md) so terminology stays consistent across code, configs, and docs.

---

## Licensing of Contributions

By submitting a pull request, you agree that your contributions are licensed under the [Apache License, Version 2.0](LICENSE) (as described in Section 5 of the license). No separate CLA is required.

---

## Development Setup

### Requirements

- **Rust:** `1.95+` (declared in [Cargo.toml](Cargo.toml))
- **Python:** `3.10+` (`3.12` is used in CI)
- **Node.js & npm:** used for the Data Dashboard, docs site, and LiveViewer UI tests

### Local Installation

```sh
git clone https://github.com/monad-xyz/monte.git
cd monte

python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[test]"
```

For notebooks and model fitting, install the research extras instead:

```sh
python -m pip install -e ".[research]"
```

### Nix (optional)

With Nix and flakes enabled, [flake.nix](flake.nix) provides everything above instead: the Rust release from [rust-toolchain.toml](rust-toolchain.toml) (with clippy, rustfmt, rust-analyzer), `cargo-nextest`, `cargo-deny`, Python 3.12 with the test dependencies, `ruff`, and Node.js. On Linux it links with mold, as CI does. The shell sets `PYTHONPATH` to `src`.

```sh
nix develop            # tests, lints, JS and docs
nix develop .#research # adds the research extras (numpy, scipy, scikit-learn, matplotlib, jupyter)
nix build              # release binaries in ./result/bin
nix flake check        # release build, clippy, and nextest (dev profile)
```

Run `nix flake update` to bump nixpkgs and the toolchain sources; change the Rust release in `rust-toolchain.toml` only.

---

## Running Tests

Before opening a pull request, run **both** the Rust and Python test suites, regardless of which language your change touches:

```sh
scripts/test_rust.sh
scripts/test_python.sh
```

The Rust script is much faster with [cargo-nextest](https://nexte.st), which CI also uses. Install it once with `cargo install cargo-nextest --locked`.

Why both? The Python signal sampling and strategy simulation tests compile and run the Rust `recorder` and `signal_sampling` binaries, so a Rust-only change can break Python fixture tests.

- Keep `MONTE_CARGO_PROFILE` unset (`dev`) when running tests so overflow checks and `debug_assert!`s stay active.
- Or run `./scripts/test.sh` to execute the full CI-equivalent suite (Rust tests, profiling feature check, deterministic live-bot simulation tests, prebuilt Python tests, JS tests, and docs link check).
- Changes that touch only Markdown (`*.md`) or non-doctest comments can skip running the suites locally (CI still runs them).
- Run `cargo fmt --all` before committing Rust changes; CI fails on unformatted code.
- To skip formatting-only commits in `git blame`, run `git config blame.ignoreRevsFile .git-blame-ignore-revs` once. GitHub does this automatically.
- CI runs `cargo fmt --all -- --check`, `cargo nextest run --workspace --locked -j 16`, doctests, `--features profiling` checks, deterministic live-bot `simulation_test`, the full Python and JS suites, docs link checks, and `cargo deny check advisories bans sources` on every pull request (see [.github/workflows/tests.yml](.github/workflows/tests.yml) and [.github/workflows/advisories.yml](.github/workflows/advisories.yml)).

---

## Fixtures Are the Behavior Spec

Signal sampling tests (`tests/test_*signal_sampling*.py`) and strategy simulation tests (`tests/test_strategy_simulation.py`) pin exact replay behavior against golden fixtures in `tests/fixtures/`.

- Normal test runs never rewrite checked-in fixtures. When a signal sampling or strategy simulation test detects a diff, re-run with `REGENERATE_SIGNAL_FIXTURES=1` or `REGENERATE_SIMULATION_FIXTURES=1` only if the change is intentional.
- Inspect every changed row, column, timestamp, and value with `git diff tests/fixtures` from the perspective of an independent reviewer.
- Unexplained fixture churn, missing rows, or unexpected extra rows block merging until understood.
- If you are modifying an existing signal or venue parser that lacks sufficient coverage, add signal sampling tests in a **separate preceding commit** before changing the behavior.

See [docs/core-workflow/testing.md](docs/core-workflow/testing.md) for full details.

---

## Adding New Components

We maintain detailed checklists in [AGENTS.md](AGENTS.md) for the most common extension points:

- **New Signal:** Add a signal sampling test (≥ 200 rows) with best bid/ask context and trade impulses. See [Writing a New Signal](docs/core-workflow/writing-a-new-signal.md) and the [adding-a-signal skill](skills/adding-a-signal/SKILL.md).
- **New Market Data Source:** Read [docs/architecture/recording.md](docs/architecture/recording.md) first and follow [docs/checklists/new-market-data-source.md](docs/checklists/new-market-data-source.md) (and see `skills/adding-a-market-data-source/`). To record or use Pyth Pro prices, see `skills/using-pyth-pro-market-data/`. Recorders must align to 15-minute UTC windows (`SEGMENT_SECONDS=900`), announce segments to `MARKET_DATA_SEGMENT_SPOOL`, publish via `LiveBatcher`, and register in `BASE_UNIT_VENUES` or `CONTRACT_SIZED_VENUES`.
- **New Trading Venue:** Follow [docs/checklists/new-trading-venue.md](docs/checklists/new-trading-venue.md): record the venue first, measure and configure its simulator queue model before enabling live trading, wire venue capabilities and default fees, time every request (`WorkerOutput::time`), test against a fake venue, and document it under `docs/venues/order-entry/`.
- **Venue Logic Changes:** Follow [docs/checklists/changing-venue-logic.md](docs/checklists/changing-venue-logic.md): back any claim about what a venue does with its docs, recorded data, or a real observation, and fix general problems in shared code.
- **Performance Optimizations:** Follow [docs/checklists/performance-optimization.md](docs/checklists/performance-optimization.md): profile the target fixture(s) before and after with identical commands/data/build mode, and include the before/after numbers in your PR description.

---

## Commit Messages & Pull Requests

- Use [Conventional Commits](https://www.conventionalcommits.org/) for the first line:
  `type(scope): concise summary`
  (e.g., `feat(signals): add book imbalance decay`, `fix(kuru2): handle empty book resync`).
- Common types: `feat`, `fix`, `docs`, `test`, `refactor`, `chore`, `perf`, `ci`, `build`.
- PR titles must be Conventional Commits too (`type(scope)!: summary`, with the
  types above or `revert`): release versions and notes are built from them.
  The PR Title check enforces this.
- Use bullet points in the commit body to explain *what* changed and *why* when not obvious.
- Keep production source files focused and modular (avoid growing single production Rust or Python files past ~1,000 LOC when they can be cleanly split; long test files are fine).
- Never include private keys, credentials, or production strategy IDs/configs/wallets in commits, comments, or PR descriptions.

---

## Getting Help

- Start with [docs/README.md](docs/README.md) and [docs/glossary.md](docs/glossary.md).
- Join the [Telegram group](https://t.me/monte_users) for questions and user discussion.
- Open a GitHub Issue for bugs or feature proposals, and include reproduction steps or a minimal config/fixture when possible.
