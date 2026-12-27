# Object Configuration

- **The JSON is the contract between Python and Rust.** Python builds
  immutable config objects and serializes them; Rust validates the JSON
  independently and constructs the Signals, Actors, and strategies.
- **Every referenceable object has a deterministic ID** derived from its
  parameters (`Midpoint:28a5...`): the same object with the same parameters
  gets the same ID. Rust uses the IDs as given and does not recompute them.
- **Objects refer to each other by ID, never inline,** so shared dependencies
  are defined once and Rust gets an explicit dependency graph. A referenced
  object must be in the matching top-level list, such as `signals`.
- **Startup rejects a broken Signal graph:** a missing reference, a duplicate
  Signal ID, or a dependency cycle stops the process before any packet.
- **A dependency is not a feed subscription.** Depending on a Signal gets a
  recompute when it changes, never its instrument's raw book callbacks.

Field-level schema: [Config schema](../reference/config-schema.md). Signal
order: [Packet lifecycle](packet-lifecycle.md#signal-order).

## Contents

- [Object Shape](#object-shape)
- [Object References](#object-references)
- [Startup](#startup)
- [Python Construction](#python-construction)

## Object Shape

Each configured object is a JSON object with:

- `id`: a deterministic key, when other objects may reference it.
- `type`: the object family Rust should instantiate.
- Family-specific parameters, defined per type.

```json
{
  "signals": [
    {
      "id": "PriceForSize:...",
      "type": "PriceForSize",
      "instrument": "COINBASE.MONUSD",
      "target_qty": 1000,
      "metric": "mean"
    }
  ]
}
```

## Object References

Objects refer to other objects by ID instead of embedding them inline. This
keeps the graph explicit, defines shared dependencies once, and gives Rust a
stable dependency graph to instantiate and sort topologically.

For example, an actor's valuation in generated strategy JSON lists its
dependency signal IDs:

```json
{
  "id": "LinearCombination:...",
  "type": "LinearCombination",
  "weights": [0.8, 0.2],
  "signals": [
    "PriceForSize:...",
    "Midpoint:..."
  ]
}
```

- Referenced objects must be in the matching top-level list, such as the
  strategy's generated `signals` list.
- Rust should reject missing references, duplicate IDs, and dependency cycles.

## Startup

How a Rust process turns the JSON into running components:

1. **Read the JSON files.** The strategy process takes runtime and strategy files
   separately and inserts the strategy into `RuntimeConfig` before validation
   (see [Config schema](../reference/config-schema.md)).
2. **Validate** object types, parameters, and references.
3. **Construct Feeds and signals.**
   `MarketDataEngine::from_signal_configs_and_feeds` creates one empty `Feed`
   per declared instrument and calls `SignalGraph::from_configs`, which builds
   each signal through `SignalRegistry`.
4. **Sort signal dependencies topologically** (`topological_order`): if `B`
   depends on `A`, `A` is visited first. Missing references and cycles are
   startup errors. See [Signal Order](packet-lifecycle.md#signal-order).
5. **Record subscriptions**, walking signals in topological order:
   - `book_update_subscriptions()` / `trade_update_subscriptions()`: feed
     callbacks for an instrument, pushed onto each `Feed`;
   - `before_end_of_packet_subscribed()` / `after_packet_subscribed()`: the
     packet-tail phases;
   - `time_clock_interval_ns()`: clock events of the clock with that interval;
   - `now_subscribed()`: advances of the event time `now_ns`.
6. **Construct the terminal consumer.**
7. **Open the packet source and output sinks.**
8. **Process packets and clock events.**

- **Feed subscriptions and signal dependencies are separate.** A signal that
  depends on `Midpoint(KURU2.MONUSDC)` gets no KURU2 book callbacks, only a
  recompute when `Midpoint` changes. See
  [Dependencies Vs Feed Subscriptions](../concepts/signals.md#dependencies-vs-feed-subscriptions).
- **Rust trusts the IDs.** It uses the deterministic IDs Python generated as
  references; it does not recompute the Python hash to verify them.

## Python Construction

- Python objects should be immutable.
- IDs should be deterministic functions of the parameters: the same object
  with the same parameters gets the same key.

### Signal sampling

```python
from monte.signal_sampling import BookSampler, TradeSampler, SignalSamplingSpec, SignalSampling
from monte.signals import PriceForSize

sizes = [1000, 5000, 10000]
pfss = [PriceForSize(instrument='COINBASE.MONUSD', target_qty=x, max_depth_bps=200) for x in sizes]

samplers = [
    BookSampler("COINBASE.MONUSD", bbo_price_only=True),  # BBO = best bid and ask
    TradeSampler("COINBASE.MONUSD", min_quantity=1000),
]

dc = SignalSamplingSpec(
    signals=pfss,
    output_signals=pfss,
    samplers=samplers,
    init_ts="2026-06-29T01:00:00Z",
    start_ts="2026-06-29T01:00:10Z",
    end_ts="2026-06-29T01:01:00Z",
    output_path="target/samples/depth.csv",
)
process = SignalSampling.run(dc)  # invokes the Rust binary
print(process.returncode)
# Read target/samples/depth.csv to load the output values.
```

- `init_ts`: the first requested replay timestamp.
- `start_ts`: the first timestamp eligible for CSV output, so signal sampling
  can warm Feeds and signals before writing rows.
- `lookaheads` (optional): each time a sampler fires, a lookahead creates one
  pending future snapshot and fills an extra output column for that row when
  its condition is met. The cell is blank if the condition is not met before
  sampling ends, or the snapshotted signal is invalid. Conditions:
  - fixed elapsed time: `TimeLookahead`;
  - instrument-scoped event clocks: `TradeCountLookahead`,
    `BBOPriceChangeLookahead`, `BBOQuantityChangeLookahead`;
  - cumulative trade volume: `VolumeLookahead`;
  - a monotonic signal threshold: `SignalLookahead`.

### Strategy

The numeric parameters below control Actor order pricing, inventory skew, and
strategy risk limits; see [Actors](../concepts/actors/README.md) and
[Strategies](../concepts/strategies/README.md) for what each field does.

```python
from monte.strategy import Quoter, Aggressor, Strategy
from monte.signals import PriceForSize, Midpoint, LinearCombination

instr = 'KURU2.MONUSDC'

weights = [0.8, 0.2]
signals = [PriceForSize(instrument='COINBASE.MONUSD', target_qty=10000, max_depth_bps=200), Midpoint(instrument='OKX.MONUSDT')]
fair_value = LinearCombination(weights=weights, signals=signals)

quoter = Quoter(
    valuation=fair_value,
    instrument=instr,
    quantity=1000,
    iterations_widen=50,
    iterations_max=100,
    baseline_edge_bps=2,
    prop_skew_entry=0.5,
    prop_skew_exit=0.25,
    prop_maintain=0.3,
)
aggressor = Aggressor(
    valuation=fair_value,
    instrument=instr,
    quantity=1000,
    iterations_max=100,
    baseline_edge_bps=1,
    prop_skew_entry=0.3,
    prop_skew_exit=0.15,
)

strategy = Strategy(
    actors=[quoter, aggressor],
    max_short_position=500_000,
    pnl_monitor_params={'drawdown_reduce': 500, 'drawdown_shutdown': 1500},
)
json_str = strategy.to_json()  # this can be run with the binary
```
