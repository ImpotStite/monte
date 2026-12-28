# Writing A New Signal

This guide walks through implementing a custom Rust Signal in this repository,
exposing it to Python, registering it for validation/deserialization, and
pinning its behavior with a signal sampling test.

> To add private Signals in your own **extension repo** without pushing them
> back into this repository, see [Extension Repo](extension-repo.md) and
> [`examples/extension-repo/`](../../examples/extension-repo/).

### Files you'll touch

| Step | Where |
| --- | --- |
| 1. Implement the `Signal` trait | `crates/signals/src/` |
| 2. Register in `SignalRegistry` & `ValidationRegistry` | `crates/signals/src/lib.rs` & `crates/config/src/validation.rs` |
| 3. Add the Python wrapper (deterministic ID) | `src/monte/signals/` |
| 4. Document parameters & behavior | `docs/signals/<name>.md`, [Signal Library](../signals/README.md), and `apps/docs/.vitepress/config.mts` |
| 5. Add Rust and Python unit tests + 200-row signal sampling test | `crates/signals/`, `tests/test_*signal_sampling*.py` |

Key rules:

- **Both composition and custom Rust Signals are first-class.** Composing
  library Signals is usually simpler when existing building blocks express the
  idea; write a stateless or stateful Rust Signal whenever custom logic, state,
  or callback timing is cleaner.
- **Implement `id()`, `dependencies()`, `resolve_dependencies()`, `value()`,
  and `is_valid()`.** Every other method defaults to no subscriptions and a
  no-op callback; override only what the behavior needs.
- **Read only Signals listed in `dependencies()`, and resolve every
  `Dependency`.** An unresolved one panics the first time a callback reads it.
  A dependency is not a feed subscription, and a feed subscription is not a
  dependency.
- **Return precise dirty flags;** wrong ones are the most common bug. An
  impulse may be dirty when its number repeats, and resets in
  `on_after_packet`.
- **Measure elapsed time from timestamps, never by counting callbacks,** or signal sampling and
  the strategy diverge.
- **Prefer a [factory for multiple outputs](#sharing-computation-across-outputs)**
  when separate Signals would repeat substantial work or maintain the same
  history.
- **Done means:** registered in `SignalRegistry` and `ValidationRegistry`, a
  Python wrapper with deterministic IDs, a dedicated page in
  `docs/signals/<name>.md` linked from [Signal Library](../signals/README.md),
  a sidebar entry, Rust and Python unit tests, and a signal sampling test of at least 200 rows with market
  context columns. Include the [efficiency comparison](#measuring-efficiency)
  in your report.

Read [Signals](../concepts/signals.md) first. Callback rules:
[Signal Callbacks](../concepts/signal-callbacks.md). Samplers and specs:
[Signal Sampling](signal-sampling.md).

## Contents

- [Setup](#setup)
- [When To Write One](#when-to-write-one)
- [Measuring Efficiency](#measuring-efficiency)
- [Rust Shape](#rust-shape)
- [Sharing Computation Across Outputs](#sharing-computation-across-outputs)
- [Dependencies](#dependencies)
- [Python Wrapper](#python-wrapper)
- [Practical Patterns](#practical-patterns)
- [Common Mistakes](#common-mistakes)
- [Documenting the Signal](#documenting-the-signal)
- [Checklist](#checklist)
- [Testing](#testing)

## Setup

Implementation tests run locally against checked-in data under
`tests/fixtures/market_data/`. To evaluate predictive power, tune parameters,
or select features, follow [Signal Research Best Practices](signal-research-best-practices.md).
Use real recorded data and `MONTE_CARGO_PROFILE=release` for research. Leave
that variable unset for tests.

- Rust 1.95 or newer (`rust-version` in `Cargo.toml`).
- Python 3.10 or newer (CI uses 3.12). The test suite needs only the standard
  library.

```sh
cargo test -p monte-signals          # Rust unit tests while iterating
PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*signal_sampling*.py'
```

Before a PR, run both full suites; see [Testing](testing.md#suites).

## When To Write One

The Signal infrastructure supports both composing existing building blocks and
writing new Signals in Rust. As a rule of thumb:

1. Compose existing Signals (`Expression`, `LinearCombination`, `Hold`,
   `Accumulator`, and the rest of the [Signal Library](../signals/README.md)) when
   the formula fits naturally.
2. Write a small stateless Rust Signal when an operation is reusable or clearer
   as a named component.
3. Write a stateful Rust Signal when the behavior needs custom packet, book,
   trade, or end-of-packet state or callback timing.

Whatever you write must have deterministic configuration, explicit
dependencies, and clear validity behavior. Its Python wrapper must produce
deterministic IDs from its parameters, so research and production configs
refer to the same component graph.

## Measuring Efficiency

For every new or changed Signal implementation, measure how much work it
adds or saves on a representative signal sampling replay. Choose a fixture
that exercises the relevant callbacks and runs past any warm-up.

1. **Before coding**, measure the existing implementation. For a new Signal,
   replay the same inputs with its dependencies in place and the new Signal
   omitted. Keep the sampler independent of the new Signal so both runs
   sample the same events.
2. **After implementation**, repeat on the same data, time window, sampler,
   and build settings. Follow the
   [offline measurement steps](../checklists/performance-optimization.md)
   with three separate release runs for each version, as described in
   [Profiling](profiling.md).

   - Count instructions with Callgrind without `--features profiling` and
     use `callgrind_annotate` to identify expensive functions.
   - Measure wall time outside Callgrind without `--features profiling`
     so the timing excludes the cost of collecting counters.
   - Collect the profile breakdown in a separate run with
     `--features profiling` and the built-in counters enabled.

3. **Report in the PR** the fixture, baseline, commands, and before-and-after
   replay totals for Callgrind instructions and wall time. Include the
   profile breakdown and the Signal's update count for each version.
   Count one update per callback invocation on that Signal, including early
   returns. A new Signal has zero updates in the baseline.

   Sum the callback counts for that Signal in the `signals` profile. For
   callbacks the profile omits, such as `on_now_changed`, `on_time_clock`,
   `on_time_clock_cleanup`, and `on_before_end_of_packet`, add temporary
   counters at callback entry in the profiling run only. Add those counts
   to the profile counts and list how you counted each callback. For
   example, count updates to `Now` each time it enters `on_now_changed`.

4. **Report the change in instructions per Signal update and nanoseconds
   per Signal update.** Subtract the baseline replay totals from the new
   totals, then divide each difference by the new Signal update count.
   For example, 2 million extra instructions and 3 ms of extra wall time
   over 10,000 updates add 200 instructions and 300 ns per update.
   If the new count is zero, use a fixture that exercises the Signal or
   explain why the change eliminates all callbacks and report the totals
   alone.

   These estimates include changes in dispatch, downstream work, and output.
   Explain the main costs, any change in callback frequency, and whether
   callbacks repeat work unnecessarily.

## Rust Shape

A Signal implements the `Signal` trait in
[`crates/signals/src/lib.rs`](../../crates/signals/src/lib.rs). At minimum:

- `id()`: the deterministic Signal ID from config.
- `dependencies()`: IDs of Signals it reads from `SignalContext`.
- `resolve_dependencies()`: resolves each stored `Dependency`, for a Signal
  that reads other Signals.
- `value()` and `is_valid()`: the current output slots.

Every other method has a default: no subscriptions, and callbacks that return
`SignalUpdate::none()` (except `on_multi_level_book_update`, which forwards to
`on_book_update`). Override only what the behavior needs (see
[Choosing The Right Callback](../concepts/signal-callbacks.md#choosing-the-right-callback)).

Most Signals also store parsed config fields, subscription lists, and the
current value and validity. The constructor has the signature
`fn build_<name>_signal(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError>`;
it reads the ID with `required_id(config)?` and validates every required
field. To use the `set_number_and_validity` helper shown below, implement
`MutableSignalState` (`value_mut()` and `valid_mut()`) for your struct, as
`ema.rs` does.

For a compact stateful example, see
[`crates/signals/src/signals/ema.rs`](../../crates/signals/src/signals/ema.rs).

## Sharing Computation Across Outputs

For a built-in Signal with several outputs, ask what happens when a caller
requests all of them together. If each output would maintain the same running
totals or sample the same history, use a factory. For a simple field lookup
like `CandleField`, a regular constructor is usually enough.

For example, [`BollingerBand`](../../crates/signals/src/signals/bollinger_band.rs)
updates one mean and variance for `middle`, `upper`, `lower`, and `percent_b`.
The factory key contains the Signal IDs for `input`, `clock`, `length`, and
`num_std`. The `output` selector belongs in each Signal's deterministic ID
but stays out of the factory key.

1. Implement `monte_signals::SignalFactory` and `Default`. Call `register_factory`
   on your extension registry or in `SignalRegistry::with_builtins()`, as in
   `registry.register_factory::<BollingerBandFactory>("BollingerBand")`.
   Each `SignalGraph` gets its own factory for that type.
2. In `build`, look up or create one shared object per combination of parameters
   that affect the calculation or its timing. Return a lightweight Signal that
   references it, keeps its own ID, value, and validity, and reports its own
   dirty flags.
3. Advance shared state once per relevant event. Use `monte_signals::PropagationGate` for
   dependency propagation or `ctx.feed_event_id()` for feed callbacks. Two
   identical trades can share a timestamp and still count as separate events.
   See [`TradePacketAccumulatorImpulse`](../../crates/signals/src/signals/trade_packet_accumulator_impulse.rs)
   for accumulation and packet cleanup.

Test each output alone and alongside its siblings on the same replay. Check
that values and validity agree and that different keys and graphs have
independent state. [Measure both cases](../checklists/performance-optimization.md)
because sharing can add overhead when only one output is requested.

## Dependencies

Use a Signal parameter when a value can change during replay or live trading.
For example, `EMA.length` accepts a Signal so callers can supply either a
dynamic length or a fixed `Constant(20)`. Use static configuration for choices
fixed when the graph is built, such as `BollingerBand.output`. Validate static
choices at construction and define what happens when a dynamic input becomes
invalid or falls outside its allowed range.

Collect Signal-ID parameters into the `dependencies()` list, and store each
one the Signal reads as a `Dependency`:

```rust
let input = required_signal_id_param(config, "input")?;
let clock = required_signal_id_param(config, "clock")?;
let length = required_signal_id_param(config, "length")?;
let dependencies = vec![input.clone(), clock.clone(), length.clone()];

// in the struct literal:
input: Dependency::new(input),
clock: Dependency::new(clock),
length: Dependency::new(length),
dependencies,
```

Resolve each one in `resolve_dependencies`:

```rust
fn resolve_dependencies(&mut self, ctx: &SignalContext) {
    self.input.resolve(ctx);
    self.clock.resolve(ctx);
    self.length.resolve(ctx);
}
```

Then read inputs in callbacks with:

- `ctx.valid_number(&self.input)`: the number, only when the dependency is
  valid.
- `ctx.dependency_snapshot(&self.input)`: the full `SignalValue`, for
  non-numeric values.
- `ctx.dependency_is_valid(&self.input)`: validity alone.

Most Signals publish numbers. One that publishes `SignalValue::Integer` or
`SignalValue::Text` must say so, because sampling to NumPy arrays picks each
column's storage before the run starts:

```rust
fn value_type(&self, _ctx: &SignalContext) -> ValueType {
    ValueType::Text
}
```

A Signal that copies an input's value, as `Hold` does, returns
`ctx.dependency_value_type(&self.input)`. The type is fixed for the run. If a valid
value has another type, `npy` sampling fails and names the column.

For a parameter holding a list of Signal IDs, as in `LinearCombination`, use
`required_signal_id_array_param`.

## Python Wrapper

Add a `Signal` subclass in the domain module under `src/monte/signals/`
(`book.py`, `trade.py`, `market_update.py`, or `component.py` for building
blocks), and export it from `src/monte/signals/__init__.py`:

```python
@dataclass(frozen=True)
class MySignal(Signal):
    def __init__(self, instrument: str, input: Signal, window_s: float) -> None:
        super().__init__(
            name="MySignal",  # exactly the string registered in Rust
            params={"instrument": instrument, "input": input, "window_s": window_s},
        )
```

- `name` becomes the config `type` and the ID prefix; config validation
  rejects an ID whose prefix differs from its type.
- Each `params` key must match a constructor keyword argument:
  `deserialize_signal` rebuilds the wrapper with `MySignal(**params)`.
- Pass Signal inputs as `Signal` objects. They serialize as ID references, and
  the spec includes their definitions automatically.
- Name the instrument parameter `instrument`. Signal sampling infers its
  `feeds` from that key; under any other name, override
  `required_instruments`, or the feed is silently left out of replay.
- The ID is `{name}:{first 16 hex of sha256(sorted params JSON)}`; see
  [Signal Library](../signals/README.md).

## Practical Patterns

### Source Book Signal

Reads book state directly.

```rust
fn book_update_subscriptions(&self) -> &[InstrumentId] {
    &self.book_update_subscriptions
}

fn on_book_update(&mut self, ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
    let next = compute_from_feed(ctx, &event.feed);
    self.set_number_and_validity(next)
}
```

The default `on_multi_level_book_update` calls `on_book_update` once with an
aggregate event, so the Signal recomputes once from the final book. Override
it only when the touched-level vector matters.

If the Signal reads past the best bid and ask, say how deep with
`book_reach()`. A feed can drop levels far from the market
([`max_book_depth_bps`](../concepts/strategies/config.md#max_book_depth_bps)),
and the Engine uses this to reject a config whose feed keeps too little.
Without it, the Engine assumes the Signal reads only the best level, and the
Signal can silently change value when levels are dropped.

```rust
fn book_reach(&self) -> BookReach {
    BookReach::bps(self.max_depth_bps) // None means no limit
}
```

### Source Trade Impulse

Treats each trade as an event.

```rust
fn trade_update_subscriptions(&self) -> &[InstrumentId] {
    &self.trade_update_subscriptions
}

fn after_packet_subscribed(&self) -> bool {
    true
}

fn on_trade_update(&mut self, _ctx: &SignalContext, event: &FeedTradeUpdate) -> SignalUpdate {
    let was_valid = self.is_valid;
    self.value = SignalValue::Number(event.update.size);
    self.is_valid = true;
    SignalUpdate {
        value_dirty: true,
        validity_changed: !was_valid,
    }
}

fn on_after_packet(&mut self, _ctx: &SignalContext) -> SignalUpdate {
    self.set_number_and_validity(Some(0.0))
}
```

The trade callback marks the value dirty even if the same size repeats; the
cleanup callback resets the impulse after consumers have observed it.

### Derived Signal

Reads other Signals' outputs.

```rust
fn dependencies(&self) -> &[SignalId] {
    &self.dependencies
}

fn resolve_dependencies(&mut self, ctx: &SignalContext) {
    self.input.resolve(ctx);
}

fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
    self.recompute(ctx)
}

fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
    self.recompute(ctx)
}
```

Share one helper between the two callbacks unless validity changes need
different handling (for example, invalidating output without changing a held
value).

After consumers read the packet, upstream impulse resets propagate through
`on_after_packet_signal_changed`. A stateless calculation such as twice a
trade impulse should recompute there too, or it can retain the last trade's
value into a quiet packet. A stateful average should usually ignore cleanup
so it does not count the reset as another sample. Test both the value seen by
consumers and the state after cleanup.

### Triggered Signal

When an upstream Signal is a trigger rather than a passive value, still list
it in `dependencies()` and check it explicitly in `on_signal_update`.

- `EMA` depends on `input` (value averaged), `clock` (trigger), and `length`
  (smoothing). It samples `input` on a dependency change only while `clock` is
  valid and nonzero.
- `TimeClock`
  ([`time_clock.rs`](../../crates/signals/src/signals/time_clock.rs)) is the
  usual clock: `1.0` on each clock interval, `0.0` after time-clock cleanup.
- Other triggers: a trade impulse (compute only on trade packets), an
  accumulator or end-of-packet Signal (packet-final computation), a hold
  trigger (copy another Signal only when active).

If the Signal does nothing at all while its trigger is off, also return the
trigger from `gating_clock()`:

```rust
fn gating_clock(&self) -> Option<&SignalId> {
    Some(self.clock.id())
}
```

The graph then skips the Signal until the trigger is on. This matters when many
averages share one slow clock: with a one-second `TimeClock`, every book change
between ticks would otherwise call each of them for nothing. Keep the check in
the callbacks too, because the trigger can turn off after the graph has
scheduled the Signal.

Leave `gating_clock()` out if the Signal reacts to anything while the trigger is
off. `BollingerBand` republishes when `num_std` changes between ticks, and
`Aggregate` must see its `sample_signal` turn off to know when it next turns on.
If you do return a trigger, add the Signal to the configurations in
[`dependents/tests.rs`](../../crates/signals/src/dependents/tests.rs), which
compare the graph's results with and without skipping.

### Packet-Final Signal

Updates once per packet from final dependency state, so end-of-packet
consumers see it. The right place for accumulators and end-of-packet
snapshots.

```rust
fn before_end_of_packet_subscribed(&self) -> bool {
    true
}

fn on_before_end_of_packet(&mut self, ctx: &SignalContext) -> SignalUpdate {
    self.recompute_from_packet_final_state(ctx)
}
```

## Common Mistakes

- **Wrong dirty flags.** The most common bug; see
  [Dirty Flags](../concepts/signal-callbacks.md#dirty-flags).
- **Depending on a Signal is not a feed subscription.** If you need the raw
  trade or book payload, subscribe to that feed.
- **Subscribing to a feed is not a dependency.** Never read a Signal from
  `SignalContext` unless it is in `dependencies()`.
- **Every `Dependency` needs resolving.** `resolve_dependencies()` defaults to
  doing nothing, so an unresolved `Dependency` panics the first time a
  callback reads it.
- **Context is a snapshot.** Use `self` for your own current state and
  `SignalContext` for other Signals' last refreshed outputs.
- **Validity changes need handling too.** If an input becomes invalid, a
  downstream Signal must usually invalidate or stop updating.
- **Impulses often dirty same-valued outputs.** Event identity can matter even
  when the number repeats.
- **Packet-final before end of packet; cleanup after packet.** Neutralizing
  impulses belongs in `on_after_packet`.
- **Elapsed time, not callback counts.** A value that changes per
  `on_now_changed` call diverges between signal sampling and the strategy; see
  [Event Time](../concepts/signal-callbacks.md#event-time).
- **Changes with no input behind them.** Strategies simulated in one batch
  share a Signal unless `sees_every_event()` says a packet or clock tick can
  change it without changing its inputs, as each new time does to `TimeLag`.
  The default covers `now_subscribed()`, `before_end_of_packet_subscribed()`
  and an `on_after_packet` that runs on every packet. Return `false` from it
  only if that cleanup does nothing when it runs twice, as when it resets an
  impulse to `0`.
- **Platform `libm` transcendentals.** Calling `f64`/`f32` methods such as
  `exp`, `exp_m1`, `ln`, `powf`, or trig/hyperbolic functions delegates to the
  OS C `libm`, which can round differently between Linux and macOS and break
  cross-platform determinism. Use the pure-Rust `libm` crate (`libm::exp`,
  `libm::expm1`, `libm::log`, `libm::pow`, etc.) instead; `crates/signals/clippy.toml`
  denies the std methods in CI.

## Documenting the Signal

Write `docs/signals/<kebab-case-name>.md` so a researcher can choose the
Signal, reproduce its output and validity from a sequence of events, and use
it in Python without reading Rust. Match the depth to the calculation.
See [Now](../signals/now.md) for a simple source and
[BollingerBand](../signals/bollinger-band.md) for multiple outputs.

- **Overview.** Explain what the Signal measures, when to use it, and how to
  interpret the result. List dependencies, feed subscriptions, and whether
  the output is an impulse. Explain why each dependency, feed subscription,
  and packet callback is needed, which events trigger computation, and
  which can skip it. For an impulse, explain when consumers see it and why
  it resets in `on_after_packet`. If the Signal reads an impulse, explain
  whether it should recompute or retain its state when that input resets.
- **Calculation.** Give the formula or precise algorithm for each output.
  Define variables, units, sign conventions, range, and any rounding or
  clamping that affects the result. For a direct field lookup, name the
  field and explain any conversion.
- **Parameters.** Use a table with the Python name, type, default or required
  status, and constraints. Include units and allowed selectors. Distinguish
  rejected configurations from values handled at runtime. If there are no
  parameters, say so.
- **Behavior and validity.** State the initial value and validity, warm-up,
  exact update trigger and timing, and what consumers see between updates.
  Explain invalidation, recovery, retained or discarded history, and resets.
  Cover relevant edge cases such as missing depth or a zero denominator.
- **Worked example.** For nontrivial calculations, walk through numbers a
  reader can check by hand. For example, an [EMA](../signals/ema.md) with
  length 3 starts invalid. A first clocked input of 100 seeds it at 100.
  An input of 104 between ticks leaves it at 100. If still 104 at the next
  tick, the output becomes `0.5 × 104 + 0.5 × 100 = 102`.
- **Python usage.** Include a runnable example with imports and realistic
  arguments. If a `FitSignal` wrapper exists, link to it and explain how its
  fitting parameters map to the Signal.
- **Related Signals.** Link to close alternatives and explain when to choose
  each, where applicable.

Add a row to the [Signal Library](../signals/README.md) and a link in the
appropriate sidebar group in `apps/docs/.vitepress/config.mts`. Run the
Python example with `PYTHONPATH=src`, build with
`npm --prefix apps/docs run build`, and verify that both links reach the page.

## Checklist

Before coding, justify the dependencies, subscriptions, and reset timing
using your example event sequence. [Measure the baseline](#measuring-efficiency).

1. Add the implementation under `crates/signals/src/signals/<name>.rs`, and
   declare it in `crates/signals/src/signals/mod.rs`:
   `mod <name>;` and `pub(crate) use <name>::build_<name>_signal;`.
   For [shared computation](#sharing-computation-across-outputs), re-export
   the factory type in place of the constructor.
2. Register the type name in both `SignalRegistry::with_builtins()`
   (`crates/signals/src/lib.rs`), which builds the Signal, and
   `ValidationRegistry::default()` (`crates/config/src/validation.rs`),
   which validates every signal sampling and strategy config.
   `every_built_in_signal_type_passes_config_validation` fails if they differ.
3. Parse every Signal-ID parameter into `dependencies()`, store each one the
   Signal reads as a `Dependency`, and resolve them in
   `resolve_dependencies()`.
4. Add feed or packet subscriptions only for callbacks the Signal needs.
5. Return precise `SignalUpdate` flags whenever value or validity changes.
6. Add a [Python wrapper](#python-wrapper) that emits deterministic config
   and IDs.
7. [Document the Signal](#documenting-the-signal), link it from the library
   and sidebar, and verify the example and docs build.
8. Add tests (below).
9. [Measure and report the implementation cost](#measuring-efficiency).

## Testing

- Calculate expected values and validity independently of the implementation.
  Turn the worked example into assertions and include a boundary or recovery
  case. A fixture records what the code produced, even when the code is wrong.
- Test the Python wrapper through its public import. Check that equivalent
  configurations have identical IDs and changing a meaningful parameter
  changes the ID. Round-trip the graph through `deserialize_signal_closure`
  and check nested dependencies and inferred instruments. Test invalid
  parameters at the layer responsible for rejecting them.
- Rust unit tests for value updates, validity-only changes, and callback
  timing: market-update callbacks, end-of-packet behavior, and after-packet
  cleanup, for whichever phases the Signal uses. Put them in a
  `#[cfg(test)] mod tests` at the bottom of your file, built with
  `crate::test_support::{signal_config, apply_book}` as in `ema.rs`.
- A signal sampling test, `tests/test_<name>_signal_sampling.py`. Start from
  `tests/test_now_signal_sampling.py`:
  - run with `env={"MARKET_DATA_ROOT": FIXTURES / "market_data"}` over a
    window already checked in there.
  - compare the output with `assert_matches_fixture` from
    `tests/signal_sampling_fixture.py`. Normal runs only compare. Set
    `REGENERATE_SIGNAL_FIXTURES=1` on the targeted test command to create or
    intentionally update a fixture. See [Testing](testing.md#regenerating).
  - at least 200 rows, sampled at interesting points in time; assert
    `len(rows) >= 200`.
  - `TradeSampler(instrument, intra_packet=True)` to inspect individual
    trades, or `EOPSignalSampler` for packet-final behavior. An `Expression`
    such as `signal > X` can sample only meaningful changes.
  - market context columns: `BookField(instrument, "bid", "price", 0)`,
    `BookField(instrument, "bid", "quantity", 0)`,
    `BookField(instrument, "ask", "quantity", 0)`,
    `BookField(instrument, "ask", "price", 0)`,
    `TradeAttrImpulse(instrument, "signed_quantity")`, and
    `TradeAttrImpulse(instrument, "price")`.
- Inspect new fixtures directly and review `git diff tests/fixtures` for
  existing ones. Account for every changed row, column, timestamp, and value.
  Resolve unexplained changes and rerun without regeneration.
- Before changing an existing Signal or venue parser, check its signal
  sampling coverage. If it is missing, add it and commit it before the
  behavior change.

See [Signal Sampling](signal-sampling.md) for samplers and specs.
