# Signals

Think of the `SignalGraph` as a **reactive DAG (like a spreadsheet)** of
streaming computations over market events. Each **Signal** node consumes market
data or other Signals and outputs a `(value, is_valid)` pair whenever its inputs
change. You wire Signals together in Python, serialize them to JSON, and Rust
runs the exact same graph in signal sampling, simulation, and live trading.

Key rules:

- **Compose in Python or implement in Rust:** build from library types such as
  `Midpoint`, `PriceForSize`, `LinearCombination`, and `Expression` when they
  express the idea, or write a custom Rust Signal when you need custom state.
- **Every Signal has a value and a validity flag.** Invalid means "do not
  use": an Actor whose valuation is invalid places no orders, and signal
  sampling writes a blank cell. Check `is_valid`, never the number.
- **Impulse Signals hold a value only for the packet that produced it,** then
  reset (for example, the size of the trade that just printed).
- **Two input styles:** a *source* Signal subscribes to raw book or trade updates;
  a *derived* Signal depends on other Signals' outputs and runs only when an
  input changed.
- **Order is guaranteed only through dependencies.** If one Signal must see
  another's new value, it has to depend on it.

Design rationale: [Why a Signal Graph?](why-signal-graph.md). Catalog and
recipes: [Signal Library](../signals/README.md) and
[Fit Signals](../signals/fit-signals.md). How the graph calls
them: [Signal Callbacks](signal-callbacks.md). Implementing one:
[Writing A New Signal](../core-workflow/writing-a-new-signal.md).

## Contents

- [Python Construction](#python-construction)
- [Validity](#validity)
- [Impulses](#impulses)
- [Dependencies Vs Feed Subscriptions](#dependencies-vs-feed-subscriptions)

## Python Construction

Signals are ordinary Python objects until they are serialized into a Strategy
or signal sampling spec. Nested Signals serialize as deterministic ID
references; the top-level spec includes the full Signal definitions. The
Python wrappers live under `src/monte/signals/`, and the Rust
implementations in the `signals` crate.

```python
from monte.signals import (
    BookField,
    Expression,
    LinearCombination,
    Midpoint,
    PriceForSize,
)

# Average execution price to fill 10k base units into the book (mean of bid/ask)
depth_price = PriceForSize(
    instrument="COINBASE.MONUSD",
    target_qty=10_000,
    metric="mean",
    max_depth_bps=200,
)
okx_midpoint = Midpoint("OKX.MONUSDT")

fair_value = LinearCombination(
    weights=[0.8, 0.2],
    signals=[depth_price, okx_midpoint],
)

kuru2_spread_bps = Expression(
    expression="10000 * (s0 - s1) / s1",
    signals=[
        BookField("KURU2.MONUSDC", side="ask", field="price"),
        BookField("KURU2.MONUSDC", side="bid", field="price"),
    ],
)
```

```mermaid
flowchart LR
    CB[COINBASE.MONUSD Feed] --> PFS["PriceForSize (10k)"]
    OKX[OKX.MONUSDT Feed] --> MID["Midpoint"]
    PFS --> LC["LinearCombination (fair_value)"]
    MID --> LC
    LC -->|"valid: quote; invalid: cancel"| Quoter["Quoter Actor"]
```

## Validity

Every Signal has two outputs:

| Output | Meaning |
| --- | --- |
| `value` | A `SignalValue`, usually a number. |
| `is_valid` | Whether consumers may use `value`. |

- **Actors must check validity.** Signal sampling writes a blank cell for an
  invalid Signal.
- **Read `is_valid`, not the number.** An invalid Signal may keep its old
  number internally.
- **Examples of invalidity:**
  - a book field when the requested level is missing.
  - fixed-notional depth (average price to fill a fixed quote value, e.g. $10k)
    when visible book size is insufficient.
  - a composed Signal when a required dependency is invalid.

## Impulses

An impulse Signal carries a value only within the packet that produced it.
`TradeAttrImpulse` and `TradePacketAccumulatorImpulse` are impulses.

- **They update during a packet,** so downstream consumers observe the packet
  value.
- **They reset in after-packet cleanup,** after the pre-reset end-of-packet
  phase.
- **Packet-final consumers read them before the reset.** `Accumulator`,
  signal sampling's `EOPSignalSampler` rows, and Actors'
  `on_end_of_packet_signal_changed` decisions all observe the pre-reset
  end-of-packet phase.

The phases are in
[Packet-Tail Callbacks](signal-callbacks.md#packet-tail-callbacks).

## Dependencies Vs Feed Subscriptions

> Subscribe to the raw event only when your Signal needs the raw event payload.
> Depend on other Signals when your Signal only needs their current output.

| | Feed subscription | Dependency |
| --- | --- | --- |
| Declared by | `book_update_subscriptions()`, `trade_update_subscriptions()` | `dependencies()` |
| Signal kind | **Source** Signal | **Derived** Signal |
| Called with | The raw book or trade update for those instruments | Nothing raw: it reads other Signals' outputs from `SignalContext` |

Dependencies are used to:

- validate that every referenced Signal exists.
- topologically sort the graph: if `B` depends on `A`, `A` is always visited
  before `B` within a propagation pass. Unrelated Signals run in Signal ID
  order; see [Signal Order](../architecture/packet-lifecycle.md#signal-order).
- schedule the dependent when an input returns dirty flags.

How the two interact:

- **They are independent.** Depending on `Midpoint(KURU2.MONUSDC)` does not
  deliver KURU2 book callbacks; the dependent is called after `Midpoint`
  returns a dirty `SignalUpdate`.
- **Shared subscriptions run in Signal order.** If `A` and `B` both subscribe
  to the same feed callback and `B` depends on `A`, `A` is called first.
  Otherwise they run in Signal ID order; see
  [Signal Order](../architecture/packet-lifecycle.md#signal-order).
- **A dependent runs only if its input changed.** If only `A` subscribes, `B`
  is not called in the feed-callback phase; it runs afterwards through
  `on_signal_update` or `on_signal_valid_update`, and only if `A` changed.
- **A trigger is still just a dependency.** For a clock, a trade impulse, or
  an accumulator that drives part of the graph, depend on it. Do not
  subscribe to a feed to notice that another Signal changed.
