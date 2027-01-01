# Strategies

A **Strategy** is one self-contained trading unit: it wraps one or more
[Actors](../actors/README.md) (`Quoter` / `Aggressor`) and their valuation
Signals inside shared **position tracking**, a **PnL / drawdown circuit
breaker**, a **mode state machine**, and an **order manager**. Python compiles
it to JSON; Rust runs the exact same config live and in simulation.

> **New to market-making strategies?** Read
> [What Is Market Making?](../../trading-primer.md#3-what-is-market-making) first
> for how fair value, spread, inventory, and drawdown fit together.

Key rules:

- **One position per instrument, in base units,** never summed across
  instruments. Live, the starting position is read from the account; simulation
  starts flat unless its spec says otherwise.
- **`max_short_position` caps short exposure per instrument,** counting
  every sell that could still fill: no sell is sent that would push past it.
- **The built-in Actors (`Quoter` and `Aggressor`) trade around fair value:**
  sell above fair value, buy below it, and skew back toward flat as inventory
  grows, with PnL tracked in quote.
- **The PnL monitor tracks drawdown from the high-water mark,** counting
  realized PnL and marked inventory. Past `drawdown_reduce` the Strategy only
  reduces its position; past `drawdown_shutdown` it stops.
- **Its mode decides what it may do:** `Normal`, `ReducePosition`, paused
  variants while the PnL mark is invalid, outside-trading-hours variants
  outside its optional [trading hours](config.md#trading-hours), and
  `Stopped`, which only an operator can lift. Live starts in `Stopped` by
  default.
- **Every order goes through the order manager,** the same way live and in
  simulation. Repeated submit rejects block a side, then stop the Strategy.

Every config key: [Strategy Config](config.md). Pricing and sizing orders:
[Actors](../actors/README.md). The Python workflow:
[Build A Strategy](../../core-workflow/build-a-strategy.md).

## Contents

- [Position Model](#position-model)
- [PnL Monitor](#pnl-monitor)
- [Strategy State Machine](#strategy-state-machine)
- [Orders](#orders)

## Position Model

- **Base units, per instrument.** The Strategy tracks a position in base units
  per traded instrument, independent of account token balances.
- **Each Actor uses its own instrument's position,** plus an optional
  [projected global position](../actors/global-position.md).
- **The starting position belongs to the run,** not the Strategy config:
  - Live, it is read from the account: a perpetual's position, or on a spot
    venue the base balance less the venue's `target_base_quantity` (the
    pre-funded neutral base balance that counts as flat, since spot accounts
    cannot short). See
    [Position At Startup](../../operations/live-strategies.md#position-at-startup).
  - A simulation starts flat unless its spec's `starting_positions` says
    otherwise, e.g. `{"KURU2.MONUSDC": -50_000}` starts short 50,000 MON.
- **A spot account must still hold enough base tokens** to support selling.

### Keeping a stock of tokens

A Quoter steers its position back to zero. If a simulation starts long 10,000
`YT` through `starting_positions`, the Quoter sells them. To have it quote
around that stock instead, declare the stock as the balance held when flat,
as `target_base_quantity` does live:

```python
YT = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8"
StrategySimulation(
    ...,
    target_base_quantities={YT: 10_000},
)
```

- **Positions count from the stock.** This run holds 10,000 `YT` at position
  0. After selling 400 it holds 9,600, at position -400, and the Quoter buys
  back. Add `starting_positions={YT: 500}` to start with 10,500 instead.
- **Every result is the gain over holding the stock,** as live. `pnl` leaves
  out the stock's own price moves, and its
  [interest](../../venues/market-data/pendle.md#yield-and-maturity) and
  [holder rewards](../../venues/market-data/pendle.md#rewards-for-holding-pt-or-yt).
  For the stock's own return, simulate holding it: a Strategy that never
  trades, with the stock in `starting_positions`.
- **Selling from the stock gives up income.** At position -400, the run loses
  the interest after Pendle's fee and the holder rewards of 400 `YT`. Without
  the stock, it would be a real short, which pays the interest in full and
  loses no rewards.
- **Nothing stops the Strategy from selling more than it holds.** Set
  [`max_short_position`](#short-limit) to the stock, or less.
- **Orders and fills are the same as without the stock,** unless the change in
  interest trips a [drawdown limit](#pnl-monitor). Perpetuals hold no base
  tokens, so they cannot have a stock.

### Short limit

`max_short_position` is the Strategy-level short limit, per instrument,
counting working sell orders. It prevents combined sells across all Actors on
an instrument from exceeding the spot account's available base balance or the
allowed short exposure on a perpetual:

```text
ShortExposure = max(0, WorkingSellQuantity - Position)
```

- A new sell order must not make `ShortExposure > max_short_position`.
- `WorkingSellQuantity` is the unfilled base quantity of every sell in that
  instrument that could still fill, across all Actors:
  - resting sells, and sells whose submit is not yet acknowledged;
  - sells with a cancel pending, until the venue confirms the cancel. A cancel
    sent in the same cycle frees nothing, so in `cancel_and_submit` mode a
    replacement sell that needs the old one's room is dropped, and sent by a
    later decision once the cancel is confirmed;
  - IOC sells the venue has not answered yet, from any cycle, until their
    fill, expiry, or reject. This holds whatever the Aggressor's
    `iterations_max_with_inflights` is.
- A modify in flight counts once, as the larger of its two orders (see
  [Order Management](../order-management.md#what-actors-see)).

### Objective

The built-in `Quoter` and `Aggressor` Actors are designed around fair-value
trading and inventory management (accumulating quote while controlling base
exposure):

- **Sell base above fair value; buy base below it.**
- **Lean back toward flat.** Skew future orders by inventory: when long
  prefer selling, when short buying.
- **Control base exposure.** Position limits and skew keep inventory bounded
  while PnL is tracked in quote; directional or inventory-taking behavior can
  be expressed through the valuation Signal, asymmetric skew/limits, or custom
  Actor logic.

## PnL Monitor

The PnL monitor detects when the Strategy is losing money relative to its
high-water mark, counting both realized quote PnL and the marked value of open
base inventory.

### PnL calculation

- **PnL starts at zero** when the process launches.
- **Realized quote PnL** (`RealizedQuotePnL`) is cumulative net quote cash flow
  from fills (sells add quote, buys subtract quote, minus fees), offset by
  `PositionValue` so total PnL captures both cash flow and open inventory.
- **Funding** (`FundingQuote`) is funding settled on perpetual positions, in
  quote: received adds, paid subtracts. It is kept apart from fill cash flow
  (`StrategyState::apply_funding`). [Strategy simulation](../../operations/data-backfill/README.md#perpetual-funding)
  can replay settlements with `include_funding=True`. Live,
  [Arcus](../../venues/order-entry/arcus.md#fills-and-fees),
  [Bybit](../../venues/order-entry/bybit.md#fills-and-fees) and
  [Hyperliquid](../../venues/order-entry/hyperliquid.md#fills-and-fees) report
  funding to the strategy.
- **Yield** (`YieldQuote`) is interest settled on Pendle Yield Tokens, in quote.
  Only strategy simulation counts it, with
  [`include_yield=True`](../../venues/market-data/pendle.md#yield-and-maturity).
- **Positions are marked** to each instrument's PnL mark: `pnl_mark_signal` if
  set, else the instrument's own `Microprice`. See
  [Default PnL mark](#default-pnl-mark).
- **Starting positions** are valued at the first valid marks (launch marks),
  so PnL is zero at launch and later mark changes still count.

```text
InitialPositionValue = sum over instruments of StartingPosition * LaunchMark
PositionValue        = sum over instruments of Position * Mark
PnL                  = RealizedQuotePnL + FundingQuote + YieldQuote
                       + PositionValue - InitialPositionValue

HighWaterMark = max(HighWaterMark, CurrentPnL)
Drawdown      = HighWaterMark - CurrentPnL
```

Examples:

- **No starting position and no fills:** `PnL = 0`.
- **Starting short 50,000 MON** with launch mark `5.00` and current mark
  `5.50`: the starting short has lost `25,000 USDC`.
- **Selling 1,000 MON at 5.60** with zero fee raises realized quote PnL by
  `5,600 USDC` and lowers the position by 1,000 MON.

The high-water mark is the maximum PnL since launch or since the operator last
reset it from the UI. A reset accepts the current PnL as the new reference for
drawdown.

### Default PnL mark

Leave `pnl_mark_signal` unset and each traded instrument is marked to its own
[`Microprice`](../../signals/microprice.md), the size-weighted price between
its best bid and ask, with `exclude_own_orders: true`.
[Markouts](../../core-workflow/post-trade-analysis.md#fill-edge-vs-markouts)
always use the PnL mark, whether it is this default or your own. An Actor's
valuation is never the default: a position marked to the model that opened it
hides that model's losses.

The default needs another trader's quote on both sides of the book. Without
one the mark is invalid, which pauses the Strategy and cancels its orders. Set
`pnl_mark_signal` to a reference price, such as the midpoint on a more liquid
venue, when you trade a thin or new market where you may be the only quote on
a side.

On a thin book this can also happen briefly while another trader is quoting.
The mark subtracts your order once the venue acknowledges it, which can be
before the feed's book shows it. If your order joins the only bid at 99.98,
with the same or a larger quantity, the mark removes that whole level and sees
no bid until the book catches up. If the Strategy evaluates its mark in that
gap, it pauses, cancels its orders, and resumes only after the mark has been
valid for `pnl_mark_resume_delay_seconds`.

The Strategy refuses to start with the default mark if an instrument it trades
or starts with a position in is missing from `feeds` or has
[`requires_book: false`](config.md#requires_book).

### Drawdown thresholds

Set in [`pnl_monitor_params`](config.md#actor-signal-and-pnl-monitor-configs):

- `drawdown >= drawdown_reduce` moves the Strategy to `ReducePosition`.
- `drawdown >= drawdown_shutdown` moves it to `Stopped`.
- Require `0 <= drawdown_reduce <= drawdown_shutdown`.
- A zero threshold disables that threshold; both zero disables drawdown
  controls. Set explicit thresholds for production.
- A simulation can [ignore both](../../core-workflow/build-a-strategy.md#compare-strategies-without-drawdown-limits)
  to compare Strategies over a whole replay.

## Strategy State Machine

`StrategyMode` is one of:

| Mode | Orders |
| --- | --- |
| `Normal` | May increase or reduce risk. |
| `ReducePosition` | Only risk-reducing: sells when long, buys when short. Sized down so it does not overshoot through flat. Moves to `Stopped` once flat. |
| `NormalPaused`, `ReducePositionPaused` | Cancels working orders; places none. For transient PnL mark invalidity. |
| `NormalOutsideTradingHours`, `ReducePositionOutsideTradingHours` | Cancels working orders; places none. Outside the Strategy's [trading hours](config.md#trading-hours). |
| `Stopped` | Cancels only: no new passive orders, no IOC orders, resting orders canceled. |

Transitions:

- **Drawdown:** see [Drawdown thresholds](#drawdown-thresholds). PnL recovery
  alone does not return `ReducePosition` to `Normal`.
- **Flat:** `ReducePosition` moves to `Stopped`, with reason `flat in
  ReducePosition`, at the first cycle where it has nothing left to reduce and
  no order that could still fill:
  - Every instrument is flat, not just the one an Actor trades: a strategy
    holding one leg of a hedge is not flat.
  - A position no reducing order can trade counts as flat: less than one step
    of the venue's size grid, or worth less than its minimum order at the
    PnL mark. The reason then names each leftover and why, such as
    `flat in ReducePosition: KURU1.MONUSDC position 1.5 is worth 7.50 at 5,
    under the minimum order (value 10)`. Such a
    leftover stays on the account: setting `ReducePosition` again stops at
    once, and only quoting in `Normal`, or a trade outside the strategy,
    removes it.
  - Its orders have all ended, cancels and IOCs included, so a late fill
    cannot move a strategy in `Stopped` mode off flat.
  - A venue can still void an earlier trade, which reopens the position it
    closed. The Strategy then returns to `ReducePosition` to close it again,
    but only if being flat is why it is in `Stopped`: a stop by an operator,
    drawdown, or shutdown stands.
  - This includes entering `ReducePosition` while already flat, by drawdown
    or by an operator. The paused and outside-trading-hours modes wait until
    they return to `ReducePosition`.
- **PnL mark invalid:** `Normal` -> `NormalPaused`, `ReducePosition` ->
  `ReducePositionPaused`.
- **PnL mark valid again:** the Strategy waits until it has stayed valid for
  `pnl_mark_resume_delay_seconds` (default 10; any invalid mark resets the
  wait), then returns to the prior active state and requotes.
  - This happens at the deadline itself, in replay and live alike: if no
    packet or clock tick runs a cycle then, one runs for it, with action
    trigger `pnl_mark_resume`.
- **Trading hours** (only with `trading_hours` set): when they close,
  `Normal` and `ReducePosition`, paused or not, move to
  `NormalOutsideTradingHours` and `ReducePositionOutsideTradingHours`. When
  they open, each returns to its active mode, or to its paused mode if the PnL
  mark has not been valid for the resume delay.
  - An operator setting `Normal` or `ReducePosition` outside them gets the
    outside variant at the next cycle; `Stopped` is unaffected.
  - Drawdown past `drawdown_reduce` outside them moves to
    `ReducePositionOutsideTradingHours`.
  - Like the PnL-mark resume, each boundary runs a cycle at its time, with
    action trigger `trading_hours`, unless a clock tick at the same time runs
    one first.
- **`Stopped` needs human review:** an operator must change the mode before
  the Strategy submits new orders.
- **Live starts in `Stopped`** unless `--initial-strategy-mode` says
  otherwise.

```mermaid
stateDiagram-v2
    [*] --> Normal
    Normal --> ReducePosition: drawdown >= drawdown_reduce
    Normal --> Stopped: drawdown >= drawdown_shutdown
    ReducePosition --> Stopped: drawdown >= drawdown_shutdown, or flat
    Normal --> NormalPaused: PnL mark invalid
    NormalPaused --> Normal: PnL mark valid for resume delay
    ReducePosition --> ReducePositionPaused: PnL mark invalid
    ReducePositionPaused --> ReducePosition: PnL mark valid for resume delay
    Normal --> NormalOutsideTradingHours: trading hours close
    NormalPaused --> NormalOutsideTradingHours: trading hours close
    NormalOutsideTradingHours --> Normal: trading hours open
    ReducePosition --> ReducePositionOutsideTradingHours: trading hours close
    ReducePositionOutsideTradingHours --> ReducePosition: trading hours open
    Stopped --> Normal: manual reset
```

## Orders

The order manager owns every order a Strategy sends, the same way in live
trading, shadow trading, and simulation:

```text
Actor --OrderIntent--> risk gates --> OrderManager --OrderRequest--> venue
Actor <--ActorOrderEvent-- OrderManager <--OrderEvent-- venue
```

- **Two IDs per order.** Our internal order ID, such as
  `Strategy:s|Quoter:q|buy|2`, which venues never see, and the venue order ID
  from the venue's acknowledgement.
- **An order is pending until the venue answers:** `PendingSubmit`, then
  `Resting`, then `PendingCancel`, ending `Filled`, `Canceled`, `Rejected`, or
  `Expired`.
- **A modify is a cancel plus a new order** with its own internal order ID.
- **Repeated submit rejects throttle, then stop, a strategy.** Three on one
  side in 10 s block that side for 30 s. A run of one kind of reject on a
  side with nothing accepted stops the strategy: 3 local checks, 50
  expected, 25 unexpected, or 10 of unknown outcome. So do six rejects other
  than expected ones for one Actor and instrument in 10 s.

Every state and transition, one cancel in flight, modifies, and the full
reject policy: [Order Management](../order-management.md).
