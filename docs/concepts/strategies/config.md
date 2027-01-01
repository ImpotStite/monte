# Strategy Config

A Strategy config is a JSON file that says what a Strategy trades, how it
prices, and when it must stop. The same file runs in simulation and live. You
normally write it in Python with `Strategy(...)`, which fills in the parts that
can be worked out for you.

This page covers every top-level key and the options that need more
explanation. Read [Strategies](README.md) first for how a Strategy behaves. For
exact types and validation, see the
[Config Schema](../../reference/config-schema.md).

## Contents

- [A small example](#a-small-example)
- [Top-level keys](#top-level-keys)
- [Order reference price](#order-reference-price)
- [Feed settings](#feed-settings)
- [Trading hours](#trading-hours)
- [Actor, Signal, and PnL monitor configs](#actor-signal-and-pnl-monitor-configs)
- [Example: Two Instruments](#example-two-instruments)

## A small example

This Strategy rests buy and sell orders for MON on KURU2, priced around the
midpoint of Coinbase's MON-USD book:

```python
from monte.signals import Midpoint
from monte.strategy import Quoter, Strategy

fair_value = Midpoint("COINBASE.MONUSD")

strategy = Strategy(
    actors=[
        Quoter(
            instrument="KURU2.MONUSDC",
            valuation=fair_value,
            quantity=1_000,
            baseline_edge_bps=3,
            iterations_widen=50,
            iterations_max=100,
            prop_skew_entry=0.1,
            prop_skew_exit=0,
            prop_maintain=0.1,
        )
    ],
    pnl_mark_signal=fair_value,
    max_short_position=200_000,
    pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1_000},
)

print(strategy.to_json())
```

It generates this JSON, with the Actor's other parameters left out here:

```json
{
  "actors": [
    {
      "id": "Quoter:70b6a628ca4b5c84",
      "type": "Quoter",
      "instrument": "KURU2.MONUSDC",
      "valuation": "Midpoint:28a51140ae0ab274"
    }
  ],
  "signals": [
    {
      "id": "Midpoint:28a51140ae0ab274",
      "type": "Midpoint",
      "instrument": "COINBASE.MONUSD"
    }
  ],
  "feeds": [
    { "instrument": "COINBASE.MONUSD" },
    { "instrument": "KURU2.MONUSDC" }
  ],
  "pnl_mark_signal": "Midpoint:28a51140ae0ab274",
  "max_short_position": 200000,
  "pnl_monitor_params": {
    "drawdown_reduce": 500,
    "drawdown_shutdown": 1000
  }
}
```

Python worked out `signals` and `feeds` from the Actor and the PnL mark, and
generated the IDs that connect them. That is why it is safer to change the
Python than to edit the JSON.

## Top-level keys

Only `pnl_monitor_params` must be in the JSON, though a Strategy with no Actors
never trades. In Python, `actors` is required too.

| Key | What it does | If left out |
| --- | --- | --- |
| `actors` | The [Actors](../actors/README.md) that decide which orders to place. | No Actors |
| `signals` | Every Signal the Strategy uses, including the ones other Signals depend on. | Python generates it |
| `feeds` | The instruments whose market data the Strategy reads. | Python generates it |
| `pnl_monitor_params` | The losses at which the Strategy reduces its position or stops. See [PnL monitor](#pnl-monitor). | Not allowed |
| `pnl_mark_signal` | The price used to value open positions: one Signal for every instrument, or one per instrument. | Each traded instrument's own `Microprice`; see [Default PnL mark](README.md#default-pnl-mark) |
| `max_short_position` | The furthest any one instrument's position may go below zero, in base units (MON in `KURU2.MONUSDC`). See [Short limit](README.md#short-limit). | No limit |
| `max_order_price_deviation_bps` | A price collar: the furthest an order's price may be from the [order reference price](#order-reference-price), in basis points (bps; 1 bp is 0.01%), per instrument. | No collar |
| `order_reference_price` | The Signal that order prices are checked against: one for every instrument, or one per instrument. See [Order reference price](#order-reference-price). | The instrument's own book |
| `global_position_projectors` | How to combine positions in several instruments into one, so Actors can react to the total. See [Global Position](../actors/global-position.md). | Each Actor sees only its own instrument |
| `feed_settings` | How each instrument's market data is handled. See [Feed settings](#feed-settings). | Defaults for each venue |
| `trading_hours` | The daily window in which the Strategy may place orders. See [Trading hours](#trading-hours). | Any time |

**Unknown keys are errors.** If `max_short_position` is misspelled as
`max_short_postion`, the config fails to load with "unknown field
`max_short_postion`" rather than running with no short limit. The same goes for
a value of the wrong type, and for the keys inside each Actor, `feed_settings`
and `pnl_monitor_params`. Each Actor takes only the keys for its `type`, so
`post_only` on an Aggressor fails too.

A starting position isn't part of the config. See
[Position Model](README.md#position-model).

## Order reference price

The order reference price guards against sending an order at a bad price, for
example when a valuation goes wrong. It never sets an Actor's price. It is
used in two checks:

- **Price collar:** with `max_order_price_deviation_bps`, an order priced too
  far from the reference is blocked. With a reference of $1.00 and a limit of
  500 bps (5%), a buy at $1.06 is blocked.
- **Live maximum order notional:** the order's value counts as
  `quantity × max(order price, reference price)`.

By default the reference is the instrument's own `Microprice` without the
Strategy's own orders, or the best available price if only one side of the book
has orders. On a thin book that price is easy to move, so choose a Signal from
a more liquid market, in the same quote currency:

```python
Strategy(
    ...,
    order_reference_price={"KURU2.MONUSDC": Midpoint("COINBASE.MONUSD")},
    max_order_price_deviation_bps={"KURU2.MONUSDC": 500},
)
```

Pass a single Signal instead of a map to use it for every traded instrument.
You can use the same Signal for `pnl_mark_signal`, but setting one doesn't set
the other.

**If the Signal you chose has no usable price, the Strategy stops quoting that
instrument.** It cancels the instrument's working orders and blocks new ones
until the Signal recovers. It never falls back to the instrument's own book. A
price is unusable if it is missing, invalid, not a finite number, or not above
zero.

Two details matter less often:

- When the reference becomes usable or unusable, the Strategy rechecks the
  instrument at its next decision, even if nothing else changed. Its other
  trading and feed checks still apply.
- A map can't give one instrument two different Signals, including through a
  venue's old and new names or a repeated JSON key. Such a config is rejected.

## Feed settings

A feed is one instrument's stream of market data, from which the Engine builds
an order book. `feed_settings` changes how it does that for one instrument:
how much of the book to keep, when to trust it, and which recording to replay.
Most Strategies need none of these. The usual reason to add one is a Signal
that reads deep into the book.

Settings go under the instrument they apply to, which must be one of the
Strategy's feeds:

```json
"feed_settings": {
  "COINBASE.ETHUSD": { "max_book_depth_bps": 500 },
  "KURU2.MONUSDC": { "requires_book": false }
}
```

In Python, pass the same mapping to `Strategy(feed_settings={...})`. To sample
Signals under the same settings, pass it to `SignalSamplingSpec` too.

These are all the keys. Each is optional, and any other key is rejected:

| Key | What it controls | Default | Applies to | Change it when |
| --- | --- | --- | --- | --- |
| [`max_book_depth_bps`](#max_book_depth_bps) | How far from the midpoint to keep book levels, in basis points | `200` on venues whose books are trimmed; no effect on others | Live and replay | A Signal reads deeper than 200 bps |
| [`caps_book_depth`](#caps_book_depth) | Whether that trimming happens at all | Per venue | Live and replay | Rarely; to keep every level, use `max_book_depth_bps: 0` |
| [`seeding_mode`](#seeding_mode) | When a new feed's book is complete enough to use | `"default"`: per venue | Live and simulation | A custom feed starts differently from the venue's own |
| [`trades_lead_the_book`](#trades_lead_the_book) | Whether a trade reduces the book before the venue's book update arrives | Per venue | Live and replay | A custom feed orders trades and book updates differently |
| [`requires_book`](#requires_book) | Whether the whole Strategy waits for this book | `true` | Live and simulation | The Strategy can quote without this book |
| [`max_feed_silence_seconds`](#max_feed_silence_seconds) | How long the feed may go without an update before the Strategy cancels its orders and waits | `30` off-chain, `90` on-chain | Live and simulation | The feed is busy enough for a shorter limit, or quiet enough to need a longer one |
| [`archive_source`](#archive_source-and-archive_channel) | Which kind of recording to replay | Per instrument | Replay only | You recorded the feed yourself |
| [`archive_channel`](#archive_source-and-archive_channel) | Which channel of an external recording to replay | None | Replay only | An external recording has several channels |

"Replay" means both signal sampling and simulation.

In live runs, `feed_overrides` in `runtime.json` takes precedence over
`seeding_mode`, `trades_lead_the_book`, `caps_book_depth` and
`max_feed_silence_seconds` here, one key at a time. Set them in `feed_settings`
when live and replay should match, and in `feed_overrides` for a change to one
deployment. See [Per-Feed Overrides And Custom
Feeds](../../operations/live-strategies.md#per-feed-overrides-and-custom-feeds).

### `max_book_depth_bps`

Some venues send far more book than a Strategy prices against. A Coinbase
ETH-USD book runs to about 19,500 levels, the furthest more than a hundred
times the midpoint. Keeping them all slows down every book update and read, so
the Engine drops levels further than `max_book_depth_bps` from the midpoint.
The default is `200`; `0` keeps every level.

**A Signal can't read deeper than the feed keeps.** Otherwise the same Signal
could have a different value, or none, depending on this setting. A config
that tries fails to load, with an error that names the Signal:

- **A depth in basis points**, such as `max_depth_bps` or `band_bps`, can't be
  greater than `max_book_depth_bps`.
- **`PriceForNotional` and `PriceForSize` without `max_depth_bps`** walk the book
  until they fill their target, however far that is, so they need every level.
- **A number of levels** can't be more than 20, the number that is never
  trimmed.
  With `exclude_own_orders`, a `BookField` skips levels that hold only your own
  orders, up to 15 of them, so its `level` can't be more than 4 (the fifth best).

To fix it, limit the Signal, raise `max_book_depth_bps`, or set it to `0`.
Prefer limiting the Signal: it keeps the book small, and a stray order far from
the market can't move the price. For example, both of these load:

```python
PriceForNotional("COINBASE.MONUSD", 250_000, max_depth_bps=500)
# with feed_settings={"COINBASE.MONUSD": {"max_book_depth_bps": 600}}

PriceForNotional("COINBASE.MONUSD", 250_000)
# with feed_settings={"COINBASE.MONUSD": {"max_book_depth_bps": 0}}
```

The first leaves some room on purpose. A Signal measures depth from the best
price and the feed from the midpoint, and a dropped level comes back only when
the venue sends it again. Without room, a sharp price move can leave the
deepest part of the read missing for a while.

Trimming has some limits:

- It applies only to venues with deep books, such as Binance, Coinbase and OKX,
  and to Uniswap and Slipstream pools. On other venues this setting does
  nothing. See
  [How Much Book The Engine Keeps](../market-data.md#how-much-book-the-engine-keeps)
  for venues.
- A side with 20 levels or fewer is never trimmed. Nor is a book with only one
  side, which has no midpoint, or a crossed book, whose best bid is above its
  best ask.

### `caps_book_depth`

`true` or `false` turns trimming on or off, replacing the venue's default. When
it is off, `max_book_depth_bps` has no effect.

To keep a whole book, prefer `max_book_depth_bps: 0`. Don't turn trimming on for
an order-by-order venue such as KURU2, whose book lists individual orders: the
levels it drops hold orders that later updates refer to.

### `seeding_mode`

A feed is **seeded** once its book is complete enough to use. Until then the
Strategy runs no Actor, unless the feed sets
[`requires_book: false`](#requires_book). Signals don't wait: they read
whatever the book holds so far.

| Value | The feed is seeded by |
| --- | --- |
| `"default"` | A book snapshot with levels in it. On ATLAS, Bybit, Coinbase, Lighter and OKX, 30 book updates also do. |
| `"immediate"` | The first book update or snapshot with levels in it. |
| `"wait_for_snapshot"` | Only a snapshot with levels in it. |

Use `"immediate"` for a feed that sends only the best bid and ask, where one
message is the whole book. On a deep book it is risky: the Strategy may price
against only the few levels that have changed so far. See
[Not yet seeded](../../architecture/feed-validity.md#not-yet-seeded).

### `trades_lead_the_book`

On some venues a trade arrives before the book update that removes the
quantity it took, so the book briefly shows quantity that is gone. With `true`,
the Engine removes it as soon as the trade arrives. With `false`, it waits for
the book update.

The defaults were measured from recorded data; see
[Per-Venue Decisions](../../analysis/leading-trades.md#per-venue-decisions). A
wrong `true` can remove the same quantity twice. On ATLAS, leaving the key out
adjusts the book only when sequence numbers show it doesn't include the trade
yet, while `true` always adjusts it.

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

Signal sampling accepts this setting but ignores it, because it holds nothing
back for feed validity.

### `max_feed_silence_seconds`

How long the feed may go without an update before the Strategy cancels every
order and waits for it to return. The default is 30 seconds off-chain and 90
seconds on-chain. If a reference feed stops, the market can move while the
Strategy still quotes around its last price.

A busy feed can use a much shorter limit:

```json
"feed_settings": {
  "BINANCE.BTCUSDTP": { "max_feed_silence_seconds": 2 }
}
```

Measure the feed's longest normal gap first. A limit shorter than that cancels
orders while nothing is wrong, and a thin market may need more than the
default.

Signal sampling accepts this setting but ignores it. See
[Silent feeds](../../architecture/feed-validity.md#silent-feeds) for what
counts as an update.

### `archive_source` and `archive_channel`

These choose which recording a replay reads. They don't affect live runs.

- `archive_source`: `"native"` reads the venue's own archive. `"external"`
  reads a feed you recorded with `envelope_archiver`, under
  `MARKET_DATA_ROOT/external/`. Without it, `EXT*` instruments read from
  `external/` and all others from their venue's archive.
- `archive_channel`: the channel directory to read, such as `"bbo"`, in
  `MARKET_DATA_ROOT/external/<exchange>/<symbol>/<channel>/`. Setting it
  implies `"external"`, and it can't be combined with `"native"`.

See [External Feeds & Archiving](../../operations/external-feeds.md) for
recording and replaying your own feeds.

### Feed settings in batch simulations

Cases in a batch simulation share one book per instrument. When their settings
for an instrument they share differ:

| Key | What happens |
| --- | --- |
| `max_book_depth_bps`, `seeding_mode`, `trades_lead_the_book`, `caps_book_depth` | The batch fails before replay starts. |
| `archive_source`, `archive_channel` | The batch fails before replay starts. |
| `max_feed_silence_seconds` | The batch fails before replay starts. To compare limits, run each one separately. |
| `requires_book` | Each case follows its own setting. It decides what a Strategy waits for, not how the book is built. |

A case that leaves out `max_book_depth_bps` keeps the default 200 bps, so it
conflicts with a case that sets another depth. Give every case the same depth,
or run them in separate batches.

## Trading hours

`trading_hours` limits order placement to a daily window, for example while US
stock markets are open. Outside it, the Strategy cancels its resting orders and
places none, but its feeds and Signals keep running, so it is ready when the
window opens. It keeps any position it holds.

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

This generates:

```json
"trading_hours": {
  "time_zone": "America/New_York",
  "start": "09:30",
  "end": "16:00",
  "days": ["Mon", "Tue", "Wed", "Thu", "Fri"]
}
```

| Key | Meaning |
| --- | --- |
| `time_zone` | Required. An IANA time zone name, such as `America/New_York`. |
| `start` | Required. When the window opens, as 24-hour local time: `HH:MM` or `HH:MM:SS`. |
| `end` | Required. When it closes, in the same format. The window doesn't include this moment, and it can't equal `start`. |
| `days` | Optional. The days the window opens, from `Mon` to `Sun`. Without it, every day. |

- **Overnight windows:** if `end` is earlier than `start`, the window closes the
  next day. `22:00` to `02:00` with `days: ["Fri"]` closes at 02:00 on Saturday.
- **Holidays:** there is no holiday calendar.
- **Daylight saving time:** the window follows local time, so 09:00 in New York
  is 14:00 UTC in winter and 13:00 UTC in summer. If the clocks skip a time, the
  first moment after the gap is used. If a time happens twice, the first one is.
- **Simulation:** the window applies to the replayed timestamps.
- **Status:** outside the window, the Strategy reports
  `NormalOutsideTradingHours` or `ReducePositionOutsideTradingHours`. See the
  [Strategy State Machine](README.md#strategy-state-machine).

## Actor, Signal, and PnL monitor configs

### Actors

Each entry in `actors` has an `id`, which Python generates, and a `type`:

- **[`Quoter`](../actors/quoter.md)** rests buy and sell orders around fair
  value.
- **[`Aggressor`](../actors/aggressor.md)** takes orders already in the book
  when they are priced well enough.

Their other parameters are listed on the Actor pages:

| Parameters | Where |
| --- | --- |
| Both types: `instrument`, `valuation`, `quantity`, `baseline_edge_bps`, `iterations_max`, `prop_skew_entry`, `prop_skew_exit` | [Shared Parameters](../actors/README.md#shared-parameters) |
| Quoter only, such as `iterations_widen`, `prop_maintain`, `price_change_mode`, `post_only` and `num_levels` | [Quoter](../actors/quoter.md#parameters) |
| Aggressor only: `iterations_max_with_inflights` and `global_reduce_only` | [Aggressor](../actors/aggressor.md#parameters) |
| Either type, to react to a combined position | [Global Position](../actors/global-position.md#parameters) |

#### An edge that follows volatility

For either Actor, `baseline_edge_bps` is a number for a fixed edge or a
[Signal](../actors/README.md#edge-from-a-signal) for one that changes. In JSON,
the Signal is given by its ID, as for `valuation`.

This Quoter samples squared one-second midpoint returns in basis points
on a one-second clock. The square root of their 60-period [EMA](../../signals/ema.md)
sets the edge on each side. `clamp` keeps it between 1 and 10 bps before skew.

```python
from monte.signals import EMA, Constant, Expression, Midpoint, TimeClock, TimeLag
from monte.strategy import Quoter

mid = Midpoint("COINBASE.MONUSD")
change = Expression("10000 * (s0 / s1 - 1)", [mid, TimeLag(mid, 1)])
mean_square = EMA(Expression("s0 * s0", [change]), TimeClock(1), Constant(60))
edge = Expression("clamp(sqrt(s0), 1, 10)", [mean_square])
quoter = Quoter(
    valuation=mid, instrument="KURU1.MONUSDC", quantity=1000, baseline_edge_bps=edge,
    iterations_widen=5, iterations_max=10,
    prop_skew_entry=0.5, prop_skew_exit=0.5, prop_maintain=0.2,
)
```

### Signals

Each entry in `signals` has:

- `id`: `SignalName:<hash>`, generated from the Signal's own parameters. Two
  identical Signals share an ID and are computed once.
- `type`: the kind of Signal, such as `Midpoint`.
- The Signal's own parameters. See the
  [Signal Library](../../signals/README.md).

### PnL monitor

The PnL monitor limits losses. It watches **drawdown**: how far PnL has fallen
from its highest point since launch, or since an operator last reset that high.
If PnL rises to $300 and then falls to -$200, the drawdown is $500.

| Key | Meaning |
| --- | --- |
| `drawdown_reduce` | Required. The drawdown, in the quote currency, at which the Strategy may only reduce its position. |
| `drawdown_shutdown` | Required. The drawdown, in the quote currency, at which it stops. It can't be less than `drawdown_reduce`. |
| `pnl_mark_resume_delay_seconds` | How long the PnL mark must stay valid before a Strategy that paused for an invalid mark places orders again. Default `10`; `0` resumes at once. |

**A drawdown threshold of `0` turns that check off**; it doesn't mean "allow no
loss". See [PnL Monitor](README.md#pnl-monitor) for how PnL is calculated.

## Example: Two Instruments

One Strategy can trade the same asset in two places. Here, one Quoter trades
MON on KURU2 and another on Crystal:

- **Both price from Coinbase.** Its midpoint is the valuation, the PnL mark and
  the order reference price for both instruments. This assumes that 1 USDC is
  worth 1 USD.
- **Each has a price collar** of 500 bps (5%).
- **They share a [global position projector](../actors/global-position.md)**,
  which adds the two positions together. If one Quoter buys, both become less
  eager to buy.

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

To simulate it, give one `SimulatorConfig` per instrument. To run it live, give
one entry per instrument in the runtime config's `venues`. Two venues can share
a signing key only if their transaction numbers (nonces) can't collide; see
[Several Venues](../../operations/live-strategies.md#several-venues).
