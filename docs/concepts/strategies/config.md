# Strategy Config

- **Strict JSON parsing:** unknown keys are rejected at load time so typos fail
  immediately.
- **Python derives `signals` and `feeds`:** build configs with `Strategy(...)`
  in Python rather than hand-editing the JSON graph.
- **`feed_settings` sets per-instrument Engine feed policy**
  (`max_book_depth_bps`, `seeding_mode`, `trades_lead_the_book`,
  `caps_book_depth`) uniformly across `signal_sampling`, `strategy_simulation`,
  and `monte_bot`, and says which books a Strategy can quote without
  (`requires_book`).
- **`trading_hours` gates quoting** in a named IANA time zone (e.g., US
  equities market hours) while keeping feeds and signals running.

The keys of a generated Strategy JSON, feed settings, and a full
two-instrument example. Read [Strategies](README.md) first for what a
Strategy does; field-level schema is in
[Config Schema](../../reference/config-schema.md).

## Contents

- [Top-level keys](#top-level-keys)
- [Example: Two Instruments](#example-two-instruments)
- [Feed settings](#feed-settings)
- [Trading hours](#trading-hours)
- [Actor, Signal, and PnL monitor configs](#actor-signal-and-pnl-monitor-configs)

## Top-level keys

The generated Strategy JSON fully specifies the Strategy. Top-level keys:

| Key | Meaning |
| --- | --- |
| `actors` | List of Actor configs. |
| `signals` | Includes dependencies of Actor valuations, the PnL mark and the order reference price. |
| `feeds` | Generated feed subscriptions. |
| `feed_settings` | Optional instrument-to-settings map; see [Feed settings](#feed-settings). |
| `max_short_position` | Optional absolute maximum short exposure in base units, per instrument; see [Position Model](README.md#position-model). |
| `max_order_price_deviation_bps` | Optional per-instrument price collar around the order reference price, in basis points. |
| `order_reference_price` | Optional Signal ID or instrument-to-Signal-ID map for the price collar and maximum order notional. |
| `global_position_projectors` | Optional position conversion definitions. |
| `pnl_mark_signal` | Optional Signal ID, or instrument-to-Signal-ID map. Without it, each traded instrument is marked to its own `Microprice` with `exclude_own_orders: true`. See [Default PnL mark](README.md#default-pnl-mark). |
| `pnl_monitor_params` | [PnL monitor](README.md#pnl-monitor) parameters. |
| `trading_hours` | Optional daily window in which the Strategy may place orders; see [Trading hours](#trading-hours). |

A Strategy config, each Actor, and `pnl_monitor_params` take only their own
keys. Any other key, or a value of the wrong type, fails when the config
loads, naming the key and where it is: `max_short_postion` fails with
"unknown field `max_short_postion`" rather than running with no short limit.
An Actor takes only its `type`'s keys, so `post_only` on an Aggressor fails
too.

In Python, pass a Signal directly as `order_reference_price` or use a map
such as `order_reference_price={"KURU2.MONUSDC": reference}`. The Strategy
includes the Signal's dependencies and infers its feeds unless you supply
`feeds` explicitly. You can use the same Signal for `pnl_mark_signal` and
`order_reference_price`. Setting either field alone leaves the other unchanged.
See
[Build A Strategy](../../core-workflow/build-a-strategy.md#configure-actors-and-strategy)
for a full example.

## Order reference price

Choose a reliable price in the traded instrument's quote currency. For a
thin book, a liquid external market can provide a better reference. The
price collar checks the order price against this reference. The live
notional cap uses `quantity × max(order price, reference price)`.
The reference does not set an Actor's order price.

If a configured Signal is missing at evaluation time, invalid, nonnumeric,
nonfinite or nonpositive, the Strategy cancels working orders for that
instrument and blocks new ones until the reference recovers. When a reference
becomes usable or unusable at the end of a packet or during cleanup, the
Strategy rechecks that instrument at the next decision, even if its valuation
and traded book stay unchanged. Other trading and feed checks still apply.

All entries in `order_reference_price` for the same instrument must specify
the same Signal ID. Python and Rust reject conflicting entries that use
different names for a renamed venue. The Rust config loaders also check
repeated instrument keys in JSON, including in the bot's `--strategy` file.

Instruments without a configured reference use their own book's Microprice
excluding own resting orders, or the best available price on a one-sided
book. A configured Signal never falls back to that book.

## Example: Two Instruments

Both Quoters use the Coinbase midpoint for valuation, the PnL mark and the
order reference price. A single `order_reference_price` applies to both
instruments. Each has a 500 basis point (5%) price collar. This example
assumes USD and USDC trade at parity. The Quoters also share a
[global position projector](../actors/global-position.md).

- Simulate it with one `SimulatorConfig` per instrument.
- Run it live with one runtime `venues` entry per instrument. Venues share a
  signing key only where their nonces cannot collide; see
  [Several Venues](../../operations/live-strategies.md#several-venues).

```python
from monte.signals import Midpoint
from monte.strategy import LinearProjector, Quoter, Strategy

KURU2_INSTRUMENT = "KURU2.MONUSDC"
CRYSTAL_INSTRUMENT = "CRYSTAL.MONUSDC"
FIT_INSTRUMENT = "COINBASE.MONUSD"

fair_value = Midpoint(FIT_INSTRUMENT)

global_position_projector = LinearProjector(
    instruments=[KURU2_INSTRUMENT, CRYSTAL_INSTRUMENT],
    weights=[1, 1],
)

common_quoter_params = {
    "valuation": fair_value,
    "quantity": 1_000,
    "iterations_widen": 50,
    "iterations_max": 100,
    "global_iterations_widen": 5,
    "global_iterations_max": 10,
    "prop_skew_global_entry": 0.2,
    "prop_skew_global_exit": 0.1,
    "global_position_projector": global_position_projector,
    "prop_skew_entry": 0.1,
    "prop_skew_exit": 0,
    "prop_maintain": 0.1,
    "price_change_mode": "cancel_and_submit",
}

kuru2_quoter = Quoter(
    instrument=KURU2_INSTRUMENT,
    baseline_edge_bps=3,
    global_position_projector_output_index=0,
    **common_quoter_params,
)

crystal_quoter = Quoter(
    instrument=CRYSTAL_INSTRUMENT,
    baseline_edge_bps=5,
    global_position_projector_output_index=1,
    **common_quoter_params,
)

strategy = Strategy(
    actors=[kuru2_quoter, crystal_quoter],
    order_reference_price=fair_value,
    max_order_price_deviation_bps={
        KURU2_INSTRUMENT: 500,
        CRYSTAL_INSTRUMENT: 500,
    },
    pnl_mark_signal={
        KURU2_INSTRUMENT: fair_value,
        CRYSTAL_INSTRUMENT: fair_value,
    },
    pnl_monitor_params={
        "drawdown_reduce": 500,
        "drawdown_shutdown": 1_000,
        "pnl_mark_resume_delay_seconds": 0,
    },
    max_short_position=200_000,
)

strategy_json = strategy.to_dict()
```

## Feed settings

`feed_settings` maps an instrument to what its feed does with market data,
beyond subscribing to it. The feeds themselves stay generated.

```json
"feed_settings": {
  "COINBASE.ETHUSD": { "max_book_depth_bps": 200 }
}
```

### `max_book_depth_bps`

Venues that stream absolute level quantities (Binance, Bybit, Coinbase, Gate,
Kraken, Lighter, OKX), and SLIPSTREAM, UNIV3, and UNIV4 pools, whose drawn books run to 501
levels a side, can send far more book than a Strategy prices against.
Holding it is not free: every change near the BBO (top of book) shifts the
side, and every read of the book copies it.

- A Coinbase ETH-USD book runs to about 19,500 levels, the furthest beyond a
  hundred times the midpoint.
- A Binance book from the diff-depth recorder runs to thousands of levels. One
  recorded from the 20-level partial stream, until 2026-10-28, is too shallow
  for the cap to reach.

Rules:

- Levels further than `max_book_depth_bps` from the midpoint are dropped as
  they fall out of range. Default `200`; `0` keeps every level.
- Order-by-order venues keep every level regardless: their levels carry the
  venue order ids the simulator queues against.
- A side is left whole when it holds 20 levels or fewer, when the book is
  one-sided (no midpoint), or when the book is crossed (distance from the
  midpoint no longer grows steadily down a side).

**Raise it when the Strategy's Signals read deeper than it.**
`PriceForNotional`, `PriceForSize` and `PriceForRestingQuantity` walk the book
until they fill their target; one with a large `target_notional` and no
`max_depth_bps` walks as far as it needs, which no venue bounds. Reading past
the kept depth is not an error, it is a different answer.

For scale: on Coinbase ETH-USD, 25 bps of depth was about 170 levels, while a
Strategy marking a $250,000 notional on Coinbase MON-USD reaches past 400 bps.
Set it wider than the deepest read and confirm against the simulation fixtures,
which will show any price that moved.

`Strategy` and `SignalSamplingSpec` both take `feed_settings`, so a sample is
taken against the same book depth the Strategy prices against:

```python
Strategy(
    actors=[tight_quoter, depth_quoter],
    pnl_monitor_params={...},
    feed_settings={"COINBASE.ETHUSD": {"max_book_depth_bps": 200}},
)
```

### Feed policy overrides (live-to-replay parity)

`feed_settings.<instrument>` also accepts three Engine feed policy overrides so
offline `signal_sampling` and `strategy_simulation` replay with the same feed
semantics as live `monte_bot`:

| Field | Values | Meaning |
| --- | --- | --- |
| `seeding_mode` | `"default"`, `"immediate"`, `"wait_for_snapshot"` | Override how the feed becomes valid (`"immediate"` seeds on the first book update or non-empty snapshot; `"wait_for_snapshot"` requires a non-empty book snapshot). |
| `trades_lead_the_book` | `true` / `false` | Override `SourceExchange::trades_lead_the_book` (whether arriving trades adjust the local book). On ATLAS, omit to gate adjustments by sequence, set `false` to disable them, or `true` to apply them unconditionally. |
| `caps_book_depth` | `true` / `false` | Override `SourceExchange::caps_book_depth` (whether `max_book_depth_bps` trimming applies). |

Precedence and batch rules:

- **Live runs (`--live`, `--shadow-live`, `--live-sim`):** `runtime.json`
  `feed_overrides.<instrument>` merges field-by-field on top of `strategy.json`
  `feed_settings.<instrument>`, which overrides `SourceExchange` defaults.
- **Multi-case batch simulations:** every strategy case sharing a feed
  instrument must resolve to the same effective `seeding_mode`,
  `trades_lead_the_book`, and `caps_book_depth` policy because cases share one
  `MarketDataEngine`; conflicting policies fail before replay starts.
  `max_book_depth_bps` may differ: the shared book keeps the widest depth any
  case reading it asked for, counting a case that sets none as `200`.

### `archive_source` and `archive_channel`

When replaying feeds archived by `envelope_archiver` under
`MARKET_DATA_ROOT/external/`, `feed_settings` can also select which historical
archive a feed reads from:

- `archive_source`: `"native"` (built-in venue archive only) or `"external"`
  (canonical live-envelope archive under `MARKET_DATA_ROOT/external/`). Omit to
  use the default routing (`EXT*` instruments resolve from `external/`, built-in
  venues from their native archives).
- `archive_channel`: lowercase channel directory (`[a-z0-9_-]`, for example
  `"bbo"`) inside `MARKET_DATA_ROOT/external/<exchange>/<symbol>/<channel>/`.
  Valid only when `archive_source` is `"external"` (or omitted, which implies
  `"external"`).

See [External Feeds & Archiving](../../operations/external-feeds.md) for the
full external ingest, archiving, and replay workflow.

### `requires_book`

Whether the Strategy needs the feed's book. Default `true`: while the book is
unseeded or crossed the Strategy runs no Actor, and a newly crossed book
cancels every order ([Feed Validity](../../architecture/feed-validity.md)).

Set `false` for a book the Strategy can quote without:

- its own venue's book when it is the only maker there, which is empty
  before its first quote and again whenever it cancels them all;
- a reference book its Signals fall back from when it has none or it is
  crossed, such as consolidated equity quotes.

```json
"feed_settings": {
  "KURU2.MONUSDC": { "requires_book": false }
}
```

When an Actor trades that instrument, also set `pnl_mark_signal`. The
[default PnL mark](README.md#default-pnl-mark) reads the same book, so the
Strategy refuses to start without one.

Such a book never holds the Strategy back or cancels its orders for being
unseeded or crossed. An Actor quoting its instrument runs while it has no
levels, against an empty book, once the feed has shown some book, even a
snapshot with no levels; until then that Actor alone waits, so it never
quotes a book it has not seen. A stale or gapped feed still holds the
Strategy. See [A book the strategy does not
need](../../architecture/feed-validity.md#a-book-the-strategy-does-not-need).

Unlike the feed policy overrides above, cases in a batch simulation may set
`requires_book` differently for a shared feed: it decides what each Strategy
waits for, not how the shared `MarketDataEngine` builds the book.

A sample takes the setting but ignores it: signal sampling holds nothing for
feed validity.

## Trading hours

`trading_hours` confines order placement to a daily window of local
wall-clock time in an IANA time zone, so it follows daylight saving time:
09:00 in `America/New_York` is 14:00 UTC in winter and 13:00 UTC in summer.

```json
"trading_hours": {
  "time_zone": "America/New_York",
  "start": "09:30",
  "end": "16:00",
  "days": ["Mon", "Tue", "Wed", "Thu", "Fri"]
}
```

```python
from monte.strategy import Strategy, TradingHours

Strategy(
    actors=[quoter],
    pnl_monitor_params={...},
    trading_hours=TradingHours(
        "America/New_York", "09:30", "16:00",
        days=("Mon", "Tue", "Wed", "Thu", "Fri"),
    ),
)
```

Rules:

- `start` and `end` are 24-hour local times, `HH:MM` or `HH:MM:SS`. A window
  includes `start` and excludes `end`.
- An `end` at or before `start` closes the next day, so a window can run
  overnight; `days` then names the day it opens. `start` and `end` must
  differ.
- `days` is any of `Mon`..`Sun`; without it, every day has a window. There is
  no holiday calendar.
- A local time skipped by a spring-forward change resolves to the first time
  after the gap; one repeated by a fall-back change, to its first occurrence.
- Outside the window, `Normal` and `ReducePosition` become
  `NormalOutsideTradingHours` and `ReducePositionOutsideTradingHours`: resting
  orders are canceled and none are placed. Inside it, they trade as usual. See
  the [Strategy State Machine](README.md#strategy-state-machine).
- It applies in simulation too, against the replayed timestamps.

## Actor, Signal, and PnL monitor configs

Actor config:

- `id`: unique, generated by the Python helpers.
- `type`: `Quoter` or `Aggressor`.
- `valuation`: ID of the fair-value Signal.
- `instrument`, `quantity`, `iterations_max`, `baseline_edge_bps`,
  `prop_skew_entry`, `prop_skew_exit`: see
  [Actors](../actors/README.md#shared-parameters).
- Quoter only: `iterations_widen` and `prop_maintain` (required), and optional
  `prop_skew_entry_widen`, `prop_improve`,
  `price_change_mode`, `post_only`, `num_levels`, `level_spacing`,
  `bid_valuation`, `ask_valuation`; see [Actors](../actors/quoter.md).
- Aggressor only: optional `iterations_max_with_inflights`; see
  [Actors](../actors/aggressor.md).
- Either type: optional global-position parameters; see
  [Actors](../actors/global-position.md).

Signal config:

- `id`: `SignalName:<deterministic_identifier>`.
- `type`: the Signal family.
- Signal-specific parameters passed to Signal initialization.

`pnl_monitor_params`:

| Field | Meaning |
| --- | --- |
| `drawdown_reduce` | Drawdown, in the quote currency, that moves the Strategy to `ReducePosition`. |
| `drawdown_shutdown` | Drawdown, in the quote currency, that moves it to `Stopped`. |
| `pnl_mark_resume_delay_seconds` | Seconds the PnL mark must stay valid before a paused Strategy resumes placing non-cancel orders. Default `10`; `0` resumes immediately. |
