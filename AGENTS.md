# Repository Instructions

## Git Commit Messages

- When creating git commits, use Conventional Commits format for the first line:
  `type(scope): concise summary`
- Use common types such as `feat`, `fix`, `docs`, `test`, `refactor`, `chore`, `perf`, `ci`, and `build`.
- To choose the scope for a commit or PR title, follow
  [Choosing a commit scope](docs/checklists/choosing-a-commit-scope.md).
  `feat`, `fix`, and `perf` PR titles must have one.
- Include extra detail in the commit body when useful.
- Favor bullet points on subsequent lines.
- Explain both what changed and why when the context is not obvious.
- Bias toward brevity. Less-important changes should be more brief.

## Changelog

- Before updating `docs/changelog.md`, read and follow the
  [changelog checklist](docs/checklists/updating-the-changelog.md).

## Writing Documentation

- Write all documentation for a software engineer who knows crypto but is new
  to high-frequency and quant trading. Do not explain crypto basics, such as
  perpetuals, stablecoins, gas, nonces, or transaction receipts. Do explain the
  trading concepts and Monte terminology needed to follow the page.
- Start with what the reader is trying to do or understand and why it
  matters. Use a small, concrete example when it makes the behavior clearer.
- Define trading terms and expand unfamiliar acronyms on first use. Link to
  `docs/trading-primer.md` or `docs/glossary.md` for deeper background.
- Explain the common case before implementation details and exceptions.
  Keep summaries and tables accurate about defaults, overrides, and any
  conditions that change the outcome.

## Terminology

- Use the terms in `docs/glossary.md` in code, docs, config, and commit
  messages. Do not introduce a synonym for a term it defines; when touching
  code that uses a name the glossary lists as replaced, prefer the canonical
  term in new code.
- Signal sampling tests are `tests/test_*signal_sampling*.py`.

## Production Strategies

- Do not name or describe specific production strategies in docs, code
  comments, commit messages, or PR descriptions: no prod strategy IDs, their
  configs, wallets or accounts, or incidents tied to one. Describe the general
  case instead, such as "a Quoter in `modify` mode on KURU2" rather than
  "strategy N".

## Disk Space And Build Speed

- Before a `cargo` build or test, run
  `python3 scripts/prune_target.py --if-below 25`. When less than 25 GB is
  free, it deletes builds of older Monte versions, extra copies of current ones,
  and old test files in the temp directory. Claude Code does this through a
  hook, and `scripts/test_rust.sh` and `scripts/test_python.sh` do it
  themselves, so skip it there.
- Do not delete `target/debug/incremental` or set `CARGO_INCREMENTAL=0`
  locally: rebuilding the tests after an edit then takes about 4x as long.
- If space is still short, delete `target/perf`, then `target/release`, before
  `target/debug`. Keep `target/release` if services run from this checkout: they
  use its binaries.

## Rust Formatting

- Run `cargo fmt --all` before committing Rust changes. CI fails if
  `cargo fmt --all -- --check` finds a difference.
- If it rewrites files you did not touch, your branch predates the repo-wide
  format or `main` has drifted: find out which before committing them.

## Running Tests

- Before opening a PR, run the full Rust and Python suites sequentially (never
  in parallel), whatever the change touches:
  `scripts/test_rust.sh` first, then `scripts/test_python.sh`. The first runs
  16 or more tests at once if `cargo-nextest` is installed, since the slowest
  mostly wait; otherwise it uses `cargo test`, which is slower, and prints how to
  install it. The second builds the Rust binaries the tests use once, then
  runs the tests on every core if `pytest-xdist` is installed; otherwise it
  prints how to install it. Pass test files to run only those.
  The Python signal replay tests build and run the recorder and
  `signal_sampling` binaries, so a Rust-only change can break them, and
  running both suites concurrently contends on Cargo's `target/` lock (and on
  `rustup` toolchain auto-install on fresh environments).
- A change that touches only Markdown (`*.md`) and code comments can skip
  both: nothing builds or reads them, and CI still runs them. This does not
  cover a Rust doc comment's code block, which `cargo test` runs as a
  doctest, or a string such as a Python docstring that code reads.
- A change that touches only the docs site and static demos (`apps/docs/`,
  `docs/`, `demo/`, `.vercelignore`, and their JS build scripts) can also skip
  both locally; verify it with `npm --prefix apps/docs run build` instead (CI
  still runs the Rust and Python suites on every PR).
- The Python suite needs Python 3.10 or newer. Where `python3` is older, use a
  newer interpreter such as `python3.12`.
- CI runs both suites on every PR (`.github/workflows/tests.yml`).
- While iterating, run only the affected crate's tests, such as
  `scripts/test_rust.sh -p monte-venues --lib`.

## Python And Rust Module Size

- Try to avoid creating long Python or Rust files (>1000 LOC). If a file grows
  this large, consider whether it should be broken up into smaller modules that
  are logically organized.
- Do not split an existing oversized production file inside a feature PR (especially
  shared dispatch hubs) just to stay under the 1,000-LOC guideline. Do structural
  splits in their own standalone refactor PR so concurrent feature PRs do not
  collide on moved code; apply the guideline when designing new modules or during
  dedicated refactors.
- This applies to production code. Test files are expected to be much longer,
  and length alone is not a reason to split one: a long test file is usually
  just thorough coverage plus the fakes it drives, which is what we want. Split
  one only when there is a real reason, such as a harness a second module needs
  to share, and do it in its own commit rather than inside a feature change.

## New Signals

- When adding a new signal, read and follow
  `docs/core-workflow/writing-a-new-signal.md` before writing code.

## New Market Data Sources

- When adding a new market data source or recorder, read and follow
  `docs/checklists/new-market-data-source.md` before writing code.

## New Trading Venues

- When adding a new trading (order-entry) venue, read and follow
  `docs/checklists/new-trading-venue.md` before writing code.

## Venue Logic Changes

- Before changing or reviewing exchange-specific code (market data parsers,
  order entry adapters) or the order state machine, read and follow
  `docs/checklists/changing-venue-logic.md`.
- Do not change venue logic based on a guess about what the venue might do.
  Cite its docs, recorded data, or a real observation. Network failures, such
  as lost replies and disconnects, need no such evidence: always tolerate them.
- Fix the general problem in shared code where the rule holds across venues,
  rather than adding a special case to one adapter.

## Exchange Simulator

- Simulating strategies together in a batch must give each the same result as
  simulating it alone with the same settings. Treat any difference as a bug.
- When enabling a venue in strategy simulation, changing the exchange
  simulator's fill rules, or changing what batch cases share, read and follow
  `docs/checklists/simulator-invariants.md` before writing code. Use
  "Which checks apply?" to scope testing. A venue using an unchanged
  queue model can rely on shared tests for behavior they already cover.

## Markouts

- Markouts are a common way to compare and select strategies, configs, and
  fill rules. Mark every fill to the strategy's PnL mark: its
  `pnl_mark_signal`, or when unset the traded instrument's `Microprice` with
  `exclude_own_orders: true`. This holds live, in simulation analysis, and in
  one-off research scripts. A script with no strategy uses the `Microprice`.
- Only compare markouts that use the same mark, and name the mark wherever it
  is not that `Microprice`. Compare strategies with different PnL marks by
  rescoring their fills against one mark.
- Prefer leaving `pnl_mark_signal` unset. A midpoint of the traded book reads
  a fill on its thin side as a loss before the market moves, and a mark on
  another venue adds the price gap between the venues to every markout.
- Replayed books never show our own orders, so offline a plain `Microprice`
  gives the same value; set `exclude_own_orders` anyway, so the same code is
  right live.

## Signal And Venue Parser Changes

- Before modifying a signal or venue parser, check whether the repo already has
  sufficient signal sampling tests that show the current behavior.
- If coverage is not sufficient, add the missing signal sampling tests and commit
  them in an earlier commit before changing the signal or parser.
- After making the signal or parser change, inspect the signal sampling test
  diffs and ensure the behavior change is reflected in a way that makes sense.

## Actor And Strategy Logic Changes

- Whenever making an actor or strategy logic change, run all simulation fixture
  tests before finishing. At minimum, run:
  `PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation`.
- If the fixture outputs change, inspect the action, response, state, and result
  diffs from the perspective of an independent reviewer. Confirm the change is
  explained by the actor or strategy behavior change before committing.
- If a change causes any simulation test to become much worse, currently
  defined as new PnL <= -1000, especially point this out to the user.

## Research Runs

- When the operator wants to review an offline simulation in monte before
  running it, use `SimulationResearch(...).prepare_plan(simulation)` with a
  fresh subdirectory of `MONTE_SIMULATION_PLANS` outside the repository.
  State the actual recording window, assumptions and limitations. Leave
  findings out and let the operator start the run from Simulations.
  See [Prepare a recorded replay](apps/monte/README.md#prepare-a-recorded-replay).
- For strategy simulation results intended for review in monte, pass
  `research=SimulationResearch(...)` to the Python runner as shown in
  [Export a research review](apps/monte/README.md#export-a-research-review).
  Use a fresh local directory per run and the same hypothesis across trials.
  Record the actual phase, cutoff and baseline when known. Leave unknowns
  unspecified and keep sensitive information out of names and notes.
- Run signal sampling and strategy simulations over real market data with
  `MONTE_CARGO_PROFILE=release`, so the Python wrappers build and run
  release binaries: identical output, 5-7x faster.
- While optimizing, build only the binary you are measuring. The `perf` profile
  (`cargo build --profile perf -p monte-signal-sampling --bin signal_sampling`)
  rebuilds faster than `release` after an edit; confirm the result with
  `release`. A change to timeouts or event order needs only `dev` tests.
- Leave it unset (`dev`) for tests, locally and in CI: `dev` compiles faster
  and keeps overflow checks and `debug_assert!`s.
- Follow `docs/core-workflow/signal-research-best-practices.md` when
  researching or validating new Signals: evaluate on real recorded data (never
  synthetic fixtures), use at least 100k rows across multiple days with strict
  chronological train/test splits, separate contemporaneous from forward OOS
  R², and verify incremental lift over realistic baselines.

## Performance Optimization Workflow

- When optimizing offline (`signal_sampling` / `strategy_simulation`) or live
  tick-to-trade performance, read and follow
  `docs/checklists/performance-optimization.md`.

## Signal Sampling Test Diffs

- Signal sampling tests fail without modifying checked-in fixtures on normal
  runs. Re-run with `REGENERATE_SIGNAL_FIXTURES=1` when intentionally updating
  or creating fixtures, review the diffs with `git diff tests/fixtures`, and
  compare new tests' output with `assert_matches_fixture` from
  `tests/signal_sampling_fixture.py`.
- When changing or regenerating signal sampling tests, review the fixture diffs
  from the perspective of an independent reviewer.
- Confirm that every changed row, column, timestamp, and value is explained by
  the intended code or spec change.
- Treat unrelated fixture churn, suspicious missing rows, unexpected extra rows,
  or unexplained value changes as blockers to committing until they are
  understood and called out.

## Docs Preview

- To preview the VitePress docs site locally, run `./apps/docs/scripts/preview.sh`
  (or `npm --prefix apps/docs run preview`). Never run `vitepress dev` directly:
  `vitepress-plugin-mermaid` leaves CommonJS `fastdom` unbundled in Vite dev
  mode, causing a blank white screen.
