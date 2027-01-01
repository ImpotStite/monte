# Level Venues

- **Queue position is an estimate.** A level venue never says which order
  left a level, so a simulated order keeps the real quantity ahead of it
  instead of a place behind a named order. It joins behind the level's whole
  quantity, except on Pendle's limit order book with
  [`PendleFrontQueue`](#pendle-lob-apy-keyed-levels).
- **A trade at its price takes the quantity ahead first;** only the part past
  it fills the order.
- **A drop no trade explains is a cancel,** split between ahead of and behind
  our order according to `level_queue_model`: `PowerQueue` (default), whose
  share ahead is `(ahead / level) ^ cancel_ahead_exponent`, or
  `RiskAverseQueue`. A drop the size of an order that joined behind ours is
  that order leaving again, from behind.
- **A book message showing the other side through a resting order of ours
  fills it,** at its own price, from only what those levels hold. A crossed
  book message fills nothing, and on Lighter neither does one crossing an
  order whose cancel or modify is already in flight.
  [`fill_on_book_cross=False`](#turning-book-cross-fills-off) turns these
  fills off.
- **The book can lead its trades** on ATLAS, Coinbase, Extended, Gate,
  Hyperliquid spot and perpetuals, Kraken Futures, KuCoin futures, Polymarket
  and Upbit. If a delayed trade explains a drop within the venue's book
  lead, the simulator replaces the estimated cancellation with the trade
  so the drop counts only once. Kalshi uses the same rule with a provisional
  5 ms window.

Read [Simulator Fill Model](README.md) first for the order-by-order queue and
trade-through rules. Each venue's measurements:
[Level Venue Measurements](level-venue-measurements.md).

## Contents

- [What the model needs](#what-the-model-needs)
- [Queue estimate](#queue-estimate)
- [Cancels](#cancels)
- [Levels out of view](#levels-out-of-view)
- [Book messages that cross our orders](#book-messages-that-cross-our-orders)
- [Crossing and post-only](#crossing-and-post-only)
- [Trades and the levels they took](#trades-and-the-levels-they-took)
- [Off-book trades](#off-book-trades)
- [Books That Lead Their Trades](#books-that-lead-their-trades)
- [Pendle LOB (APY-Keyed Levels)](#pendle-lob-apy-keyed-levels)

## What the model needs

- **The quantities of the levels each book message covers.**
- **How the venue's trades are ordered against the book messages that show
  them.** When a trade arrives first, a level's change between two book
  messages is its trades plus its net cancels and joins. Venues whose book
  can show a trade first are handled in
  [Books That Lead Their Trades](#books-that-lead-their-trades).

A venue can send full images, individual changes, or both. For example,
Hyperliquid sends depth images and updates the best bid and offer (BBO)
between images on spot and perpetual markets.

| Kind | Venues | Each book message |
| --- | --- | --- |
| Images | Based (partial depth), Binance (20-level partial stream), HelloTrade, Hyperliquid, PENDLELOB (APY-keyed), QFEX, Upbit | Every level the venue shows |
| Changes | Arcus, ATLAS, Based (diff-depth stream), Binance (diff-depth stream), Bitget, Bullet, Bybit, CDC, Coinbase, Extended, Gate, Hyperliquid (spot and perpetual BBO), Kalshi, Kraken, Kraken Futures, KuCoin, Lighter, OKX, Polymarket, Travix | The new quantity of each level that moved, after the whole book once on subscribe. Bullet also sends a full snapshot on the first change ≥ 8 s after the previous snapshot; Based, Binance, Bitget, Bullet, Bybit, CDC, Extended, Gate, Kalshi, Kraken, Kraken Futures, KuCoin, Polymarket, and Travix also write a recorder image every minute. |

Binance's recorder has used the diff-depth stream since 2026-10-28; older
recordings are images. The simulator reads a Binance feed as images until its
first change arrives, and as changes from then on, when its minute image is
the whole book rather than one with an edge.

On a venue that sends changes, a level keeps the quantity its last change gave
it. A level a change leaves resting removes the levels on the other side that
it crosses, as the strategy's feed does
(`Feed::apply_multi_level_book_update_uncrossed`).

An empty snapshot on both sides signals a [lost book](../../architecture/feed-validity.md).
The simulator clears liquidity, pending trade adjustments and queue estimates.
Orders that remain open rejoin behind the visible quantity when the next
nonempty snapshot arrives. On feeds that can seed from level changes, each
side can also recover once a change restores resting liquidity on that side.
Until then, trades against the missing side cannot fill orders.

A recorder can also recover trades it missed while disconnected, as Lighter's
and Extended's do. For example, the book is lost at 12:00:00 and its new snapshot arrives at
12:00:50, followed by a trade from 12:00:25. An order sent at 12:00:51 did not
exist when that trade happened, and the new snapshot already shows the book
after it. So once a side recovers, the simulator ignores trades against it whose
venue time is before the recorder received the update that restored it. This
holds on receive time and on [venue time](../execution-and-simulator-semantics.md#venue-time).
Signals still see these trades when they arrive, as they do live. A trade with no
venue time is never ignored. The rule can also skip a genuine trade from about
the moment of recovery: one still on its way from the venue, or one from a venue
whose clock runs behind or counts whole seconds.

Trades missed during the loss fill no order, not even one that was already
resting when they happened and would have filled at the venue. The same goes for
missed trades that arrive before the new book. Leaving out such fills can
make PnL look better than it would have been, because a price that moves through
a resting order usually costs it money. It should be rare: a Quoter cancels its
orders once its valuation is invalid.

## Queue estimate

An order of ours keeps two numbers, neither of which ever includes our own
orders:

- the real quantity ahead of it, and
- the level's real quantity as last shown, less the trades at its price since.

How they move:

- **Joining:** behind the level's whole quantity. An order priced better than
  any level is at the front.
- **Trade at its price:** takes the quantity ahead first; the part past it
  fills the order. The earlier of two orders of ours at one price fills
  first.
- **Trade priced through orders of ours:** fills them best price first, up to
  the trade's quantity, as on any venue (see
  [Trade-throughs](README.md#trade-throughs)). It also leaves nothing ahead of
  them: the taker took what rested at those prices on the way, whether or not
  it had quantity left to fill ours.
- **Trade the visible book never showed:** changes neither number and fills
  nothing, except for orders priced better than a Retail Price Improvement
  (RPI) trade; see [Off-book trades](#off-book-trades).
- **Book message, level dropped:** the part trades since the last message do
  not explain was canceled; see [Cancels](#cancels).
- **Book message, level rose:** orders joined behind ours.
- **Only levels with an order of ours on them are looked at.**
- **A modify** is a new order at the back of its level, as on any venue.

## Cancels

The share of an unexplained cancel allocated ahead of our order is selected by
`level_queue_model`:

```python
SimulatorConfig(
    "BYBIT.BTCUSDTP",
    latency_model,
    level_queue_model=PowerQueue(cancel_ahead_exponent=1.5),
)
```

- **`PowerQueue` (default; `"power"` in JSON):** `(ahead / level) ^ k`, with
  `k` its `cancel_ahead_exponent` (default 2). Above 1, cancels come more from
  the back, because front-of-queue orders hold valuable fill priority and are
  canceled less often than newer orders near the back. With the default, a
  tenth of the level ahead takes a hundredth of a cancel, and half of it a
  quarter. `k = 1` spreads cancels evenly.
- **`RiskAverseQueue` (`"risk_averse"` in JSON):** conservative allocation
  (`share = 0`). Cancels come strictly from behind first; `ahead` shrinks only
  when the remaining displayed quantity drops below `ahead`. It has no
  parameters.
- **`PendleFrontQueue`** is for Pendle limit orders only and leaves nothing
  ahead to cancel: see [Pendle LOB](#pendle-lob-apy-keyed-levels).
- **Bounded by the queue:** for every model, the quantity canceled ahead is
  clamped to `[max(0, canceled - behind), min(canceled, ahead)]`: no more than
  was ahead, and at least whatever exceeded the quantity behind. A cancel with
  nothing behind ours was all ahead of it.
- **An order leaving again is from behind.** The simulator remembers the
  sizes of the latest eight rises of the level since ours joined: orders
  that joined behind it. A drop within 1% of one of them is taken as that
  order leaving again, so it leaves the quantity ahead of ours as it was.
  The 1% allows for the level's change netting other orders too. Joins are
  forgotten once they add up to more than the level holds behind ours.
  - **Why:** a market maker requoting between two prices leaves a level and
    comes back again and again, each time at the back. Its first exit may be
    from ahead of ours; every later one is from behind. Split by the share
    ahead instead, each round trip took a share of the queue ahead of ours,
    and a few moved it toward the front. On Lighter MON (2026-11-25), a
    246,000 MON order moved from our bid's price to the next one down and
    back four times in five seconds. Its first exit really was from ahead
    of ours, leaving 114,000 MON ahead; its next three, all from behind,
    took that to 64,000, and 80,000 MON then traded at our price and filled
    us. With the 114,000 still ahead, it would not have.
- **An approximation.** The venue removed whole orders, each either ahead of
  ours or behind it; the levels give no way to tell which, so the cancel is
  split by a fraction.

## Levels out of view

- **A level missing from a message that shows prices beyond it** emptied, and
  puts ours at the front.
- **An order beyond the deepest level shown** is out of view: its place is
  unknown until its level is shown, and then it joins the back. On a venue
  that sends changes, the deepest level shown is the deepest the book holds.
- **A level past an image's edge** did not empty. An image reaches only so
  deep, so the level holds what it last showed, less the trades since, until
  an image reaches it again:
  - An order of ours on it keeps the quantity it had ahead.
  - One joining there joins behind what the level last held, rather than
    resting out of view.
  - Read the other way, every BBO move pushing the deepest level out of the
    snapshot window would treat the far end of the book as canceled, and, on a
    venue whose book leads its trades, as traded.

## Book messages that cross our orders

A book message showing the other side at or through the price of a resting
order of ours fills it at its own price. On the venue, the order resting
there would have traded with ours on its way in rather than rest. No trade
prints for it, since the venue had no order of ours to trade with.

- **Only what those levels hold.** Each order of ours fills from the level
  nearest its price first, best-priced order first, so a level further
  through is left for an order that it crosses and the nearer ones do not.
- **Taken from those levels**, as an aggressive order of ours takes it, so a
  later message still showing it fills nothing more.
- **A crossed book fills nothing.** If the message's own best bid is at or
  above its best ask, it says nothing about which side is stale, and the real
  orders ahead of ours would have met the crossing order first.
- **On Lighter, not an order we were already canceling.** If a cancel or
  modify of ours was in flight when the book message came, the order is not
  filled.
  We were racing the other side's order, and the levels cannot say which got
  there first. Where the order that came to rest was post-only (maker-only,
  rejected if it would cross a resting order), as makers repricing onto our
  price usually are, the venue refused it on meeting ours. An order we were
  not trying to move would have rested there to meet it, and fills. On Lighter
  a post-only order pays no speed bump, where any other order waits 300 ms on
  a Standard account, so its makers' quotes are post-only. Other level venues
  keep the plain rule.
  - **Why:** on Lighter MON (2026-11-25), before this rule, 78% of a
    Quoter's simulated fills came from book messages with no trade printing,
    at about −8 bps markout, against +5 bps for the fills trades explained:
    makers moving their quotes onto ours as the book slid, while our cancels
    were on their way.

- **On PENDLELOB, nothing fills this way.** Pendle's contract never matches
  two makers. Their orders can rest crossed until a taker comes, and only its
  print fills one.

### Turning book cross fills off

These fills assume that the order on the other side would have traded with
ours. Had it been post-only, the venue would have refused it. Public data does
not say which orders are post-only, so check how much of a result depends on
the assumption:

- `instr_stats.<instrument>` in every summary reports `num_book_cross_fills`
  and `book_cross_volume` beside `num_fills` and `volume`. They count fills made
  before any trade reached the order. On venues whose
  [book can lead its trades](#books-that-lead-their-trades), the trade behind
  the move may print moments later, so they are an upper bound on the fills no
  trade explains.
- `fill_on_book_cross=False` turns the fills off. Orders then wait for a trade:

```python
from dataclasses import replace

from monte.strategy import ConstantReceive, SimulatorConfig

default = SimulatorConfig(
    "BULLET.SOLUSDCP",
    ConstantReceive(alo_submit_ms=50, non_alo_submit_ms=50, cancel_ms=50),
)
trades_only = replace(default, fill_on_book_cross=False)
```

Run both when the share is large. With the fills off, a result is optimistic
where some of those orders would have traded: our order stays at a price the
market has left, and only a trade can fill it. The switch applies to plain
level books; on CLMM pools, resting range orders still fill from the pool's
curve when a swap crosses them. For how far apart the two can be, see
[Bullet](level-venue-measurements.md#bullet).

## Crossing and post-only

- **An order crossing the levels** takes the best levels first, at their
  prices.
- **What our orders took stays taken**, whether by crossing on submit or by a
  book message filling them, while later messages still show it. It comes
  back only as far as a level grows past it.
- **A post-only order** crossing only liquidity ours already took is rejected
  with `post_only_would_cross_simulated_liquidity`.
- **On PENDLELOB, a limit order takes nothing,** post-only or not. Posting only
  signs an offer, so an order that crosses the book is accepted and rests until
  a taker's print fills it. Only an IOC, which stands for a call to the router,
  takes the levels.

## Trades and the levels they took

A trade also takes the levels priced better than it, and its quantity from
its own level, until the next book message shows them: the next image, or on
a venue that sends changes, the next change to that level.

- **A new order of ours** joins behind what is left.
- **A post-only order** is not rejected against liquidity a trade already
  took.
- **On a venue that sends changes,** if no book update reflects a trade within
  1 s, the simulator assumes the book had already shown it and restores the
  level to its last shown quantity. Changes follow their trades within 150 ms
  on Bybit, OKX, and Lighter, 4 ms on Kraken spot, and 600 ms on Coinbase.
- **On Bullet, an update can include a trade without naming its level.** Say a
  trade takes all 10 units at 100 and another maker adds 10 back before the
  next 100 ms update. The level's net change is zero, so the update leaves it
  out. The simulator therefore compares Bullet's chain times: an update at or
  after the trade's time ends the deduction at every level, named or not, and a
  new order of ours joins behind the 10. An update from before the trade can
  arrive after it, and leaves the deduction in place. Full snapshots follow the
  same rule. The recorder's own one-minute images only repeat the book it
  holds, so they leave every deduction in place. The recorder writes no
  row for an update with no changes at all, so the level then waits for the
  next update that has some, or for the 1 s limit.

## Off-book trades

Some trades fill orders the recorded book never showed. When the venue flags
them, the simulator leaves the visible levels alone. Whether such a trade can
fill our order, or move it up its queue, depends on its kind:

- **Retail Price Improvement (RPI) trades on Binance, Bitget, Bybit, KuCoin and
  OKX** fill our orders priced better than the trade, at our own prices, best price
  first and up to the trade's quantity. An RPI order is a market maker's quote that mainly
  retail traders can take. That taker could have taken our order too, and the
  venue would have matched our better price first. The trade also leaves
  nothing ahead of those orders, as any trade priced through them does.
- **An RPI trade at exactly our price** does not fill us or move our queue.
  [KuCoin](https://www.kucoin.com/support/48142946141511) and
  [OKX](https://www.okx.com/help/okx-retail-price-improvement-program-rpi) put
  ordinary orders ahead of RPI orders at the same price, so this can miss fills.
- **Block trades on Bybit and Kalshi** fill nothing and move no queue. Two parties negotiated
  them away from the book, so our order could not have taken part.

For example, the best bid is 99 and we bid 100. A retail trader sells 3 units to
an RPI bid at 99.5. With our bid in the real market, those units would have
come to us at 100, so the simulator fills up to 3 units of it.

Recordings made before the venue's flag was archived treat these trades as
ordinary ones. So do [Tardis backfills](../../venues/market-data/tardis.md#trades-and-book-alignment)
and [Gate](../../venues/market-data/gate.md#trades-and-book-alignment), which
has RPI trades but does not flag them.

## Books That Lead Their Trades

On venues with a [positive book lead](./level-venue-measurements.md#summary),
the book message that shows a trade can arrive before the trade. Counting
the drop as a cancellation and then applying the trade could remove the
same quantity from ahead of our order twice. To avoid this, the simulator
keeps unexplained drops for a short window called the **book lead**.

- **The drop counts as a cancel**, as anywhere, and an order of ours remembers
  how much of it came from ahead.
- **A trade at its price within the window that the drop explains** is the
  trade the book already showed:
  - For an order there at the drop, the trade took the front of the queue
    instead. The share counted as a cancel ahead goes back, and the trade
    takes the quantity ahead first and fills the order with whatever it gets
    past it.
  - An order that joined after the drop joined behind the level without it,
    so the trade moves it nowhere.
- **A delayed trade cannot fill or clear the queue of a better-priced order
  that joined after the drop.** If several drops can explain a print, the
  simulator uses the oldest eligible one first. Each part can reach only orders that
  were resting when that drop arrived. Any excess can reach current orders.
- **A trade the book fully showed** does not take its quantity from the level,
  or the levels priced better than it, again: the book already shows them.
  Only the part of a trade past the drop does.
- **Once the window passes,** a drop stays a cancel, and a later trade at the
  price is one the book has not shown.

For example, suppose our bid has 100 units ahead. Another 50 join behind
it, then the displayed size falls from 150 to 100 and finally to 25. A
delayed sell of 50 explains the first drop. All 50 traded against the 100
units that were ahead then, so our bid gets no fill. Using the final 25
units ahead would incorrectly give us a fill of 25.

If a trade explains only part of a drop, `power` restores the same fraction
of the quantity provisionally canceled ahead. With `risk_averse`, the
simulator takes the trade from the front and assigns the remaining
cancellation behind our order first. Suppose 50 of 100 units are ahead of
our bid. The book falls to 20, then a delayed sell of 40 arrives. The
other 40 units could all have canceled behind us, so 10 units remain ahead.
If a later update already limited the quantity ahead to 8, it stays at 8.

The book matches each trade once for all orders at that price. Each order
tracks how much was ahead at each reduction. A correction advances later
queue positions, while a later cancellation cannot change how much of an
earlier trade reached us. For trades matched by receive time, consecutive
drops can share a window. The last drop with the same eligible orders sets
the expiry for that group. A new order starts a separate group on the
next drop.

### Which reduction can a delayed trade explain?

Suppose a book shows five units at a price, then three. A delayed trade of
two units could explain that drop. If the exchange identifies the trade as
belonging to a later update, the drop stays a cancellation. The simulator
uses the following information within the [book lead](./level-venue-measurements.md#summary)
for each venue.

| Venue | How a trade matches a drop on the same side and at the same price |
| --- | --- |
| ATLAS | The trade sequence must be greater than the previous sequence observed at that price and at most the sequence of the reduction. A snapshot seeds the sequence for all prices. |
| Upbit | The trade time must be after the previous snapshot and at or before the snapshot showing the drop. |
| Hyperliquid spot and perpetuals | A best bid and offer (BBO) change and its trades share a block timestamp. Slower full depth images use receive time. |
| Kraken Futures | Timed changes and trades must have the same exchange timestamp. |
| Other venues with a book lead | The simulator uses the order in which it received the drops. |

For example, if an ATLAS level changed at sequences 100 and 110, a trade
at 107 can explain the second change. A trade at 111 cannot. All changes
at that price in one message share the same lower bound. If the price
disappears, the simulator remembers its sequence for one book lead window
in case the price returns without a sequence number. When the previous
observation is unknown, only the upper bound applies. A labelled
trade cannot use excess volume to explain another labelled batch.

On ATLAS, Upbit and Hyperliquid, a trade without its exchange identifier
can match drops in receipt order. A trade with an identifier can use an
untimed drop if no labelled batch matches. Kraken Futures keeps timed and
untimed trades separate. These rules only determine which changes explain
a trade. They do not reschedule the trade or the strategy's orders.

On [Kraken Futures](./level-venue-measurements.md#kraken-futures), the
simulator pairs prints and reductions by venue timestamp within the 53 ms
window. Reductions with the same venue timestamp share the first reduction's
order cutoff. When the venue timestamp is missing, the simulator groups
untimed reductions up to 6 ms apart. A timestamped trade matches only its
own batch. Both kinds of updates affect how much is ahead of us.
The simulator applies repeated changes to the same price in
wire order before checking for crosses. Prints that arrive first reduce
displayed depth until the matching deltas account for them.

A Kraken Futures trade through our price clears the depth ahead. A pending
reduction at or before that trade's venue time can no longer fill us if the
trade covered every resting order at our price. An order on the opposite
side or at another price has no effect on this decision. The simulator uses
venue time to identify the batch and keeps the book observations in arrival
order.

Suppose five units rest ahead of our bid. Three more join behind us.
The book falls from eight to five units and then to zero. If the sell of
five arrives before the sell of three, the first report consumes the five
units ahead. The delayed report can then fill three units of our bid.
The total fill is the same if the reports arrive in the opposite order.
The simulator reports fills as it learns about trades and does not backdate
them.

Kraken Futures simulations use the recorded native price tick when an
instrument has no explicit tick. An explicit tick must be a positive whole
multiple of the native tick. The simulator normalizes orders to the exchange’s
decimal precision before comparing prices. It uses the recorded
[Maker Protection](https://docs.kraken.com/exchange/guides/futures/maker-protection)
interval for IOC and GTC limits that cross on arrival. They match against the
book at release. A cancel during the hold removes only the remainder.
Resting and post-only orders skip the hold. Recordings without the field
assume zero delay.

## Pendle LOB (APY-Keyed Levels)

On `PENDLELOB`, makers rest off-chain orders at fixed implied APY rather than
fixed `accountingAsset` prices. As time to maturity `T` shrinks, Pendle's
Socket.IO server refreshes its cached clock roughly every three minutes and
shifts every `PT` price level upward (and every `YT` price level downward)
without any order cancel or replacement. On-chain `PendleLimitRouter`
`OrderFilledV2` prints execute at exact `block.timestamp`, which can sit up to
three minutes ahead of the Socket.IO clock and therefore print slightly above
the resting `PT` price shown in the last snapshot.

To preserve queue identity across clock refreshes and align on-chain fills with
their resting level, `QueueModel::PendleLob` transforms every level, resting
order, and trade into a canonical quantized implied-APY key before handing it
to the shared level-image queue engine:

- **Quantization and cached pricing clock:** implied APY is computed from
  `(price, expiry_ns - pricing_ts)` using `apy = price^(-YEAR / T) - 1` (using
  `1 - price` on `YT`) and rounded to the step of the recorded
  `precision_decimal` (`0.001%` = `0.1 bp` APY at the default `3`), the way
  Pendle does: down for makers who buy `YT`, up for makers who sell it.
- **Pricing clock:** Socket.IO does not send the time at which it priced an
  image. Most makers post a round APY, so the simulator looks for the whole
  second at which the prices land on round APYs, on each side of the book. If
  none stands out, it keeps the receive time and allows for a clock up to
  200 s older. The clock holds while the prices repeat, and a level Pendle
  reprices alone gets its own clock. With 6 decimals, a small level is rounded
  by more than a refresh moves it, so only larger levels or equal prices show
  that an image repeats.
- **Trade pricing and priority:** Replay schedules trades on receive time. The simulator uses the recorded block time to recover trade APY, falling back to receive time for older rows. Within a bucket, it projects resting limits to the trade clock. A print belongs to the level nearest its price once both are at the same time, allowing for the contract's rounding to a token unit on small trades. A level smaller than the print gets no wider margin than the print itself. Only marketable orders fill, best price first and FIFO at equal prices.
- **Queue depth and refreshes:** Each snapshot replaces the full book, including
  omitted levels beyond the deepest displayed price. Orders join behind public
  quantity at their exact price, or ahead of it as the next item describes. A
  print clears better depth and consumes up to its size at the printed price. A
  print outside an order’s limit leaves its queue unchanged. When the pricing
  clock changes, the simulator matches
  unchanged and projected prices first. If the remaining slice counts agree
  within a bucket, it pairs them in price order to allow for clock uncertainty.
- **Levels priced apart:** Pendle prices a large book in batches, so the
  simulator lets the levels of one image be priced up to 2 s apart.
- **Small trades with few decimals:** with 8 decimals or fewer, rounding moves a
  small trade deeper into the book, sometimes by several steps. Such a print
  belongs to the best level within the rounding that still holds its whole size,
  since a taker meets that level first.
- **A level whose makers change:** Pendle shows one level per step of APY, at the
  average price of its makers. When a maker joins or leaves, that price moves
  without any refresh. Our order then keeps its place in the level that took
  over its step, and does not go to the front.
- **Images older than a trade:** Pendle can send a level again up to 21 s after
  the block of the trade that took it. For 30 s after that block, the simulator
  keeps the traded quantity off a level until an image shows the drop. Each trade has its own 30 s. A maker
  who adds the same quantity in that time is counted late.
- **Place at one rate:** Pendle's contract fills whatever orders the taker
  passes, and Pendle publishes no rule for how its API picks between makers at
  the same rate. `level_queue_model` sets where our order joins: behind all the
  quantity its level shows with `PowerQueue` (the default) or `RiskAverseQueue`,
  or in front of it with `PendleFrontQueue` (`"pendle_front"` in JSON). In
  front, no cancel is ahead of our order, so there is nothing to split. Run
  `PowerQueue` and `PendleFrontQueue` to see how much the result depends on that
  place. The two runs are not strict bounds. Pendle shows one level per `0.001%`
  of APY, which can average makers at slightly different rates, and the
  simulator compares our rate with that average. An order in the same step at a
  slightly different rate can fill the same in both runs, even though its real
  place is unknown. Levels at better rates outside that step and our own older
  orders go first either way. When no makers quote round APYs, the simulator
  cannot tell when Pendle priced the book. It can then take a trade at our level
  as worse than our limit and miss the fill, most often for `PT` bids and `YT`
  asks. `PendleFrontQueue` shows this more, so it can understate fills there.
- **Monotonic canonical key:** the bucket maps to `1 / (1 + apy_q)` on `PT`
  and `apy_q / (1 + apy_q)` on `YT`, strictly preserving price ordering in
  `(0, 1)` on both sides while keeping `LevelBook` invariant across clock
  refreshes.
- **Exact-price depth and marketability:** the `Feed`, strategy orders, PnL
  marks, and fill reports stay in `accountingAsset` prices. Within each APY
  bucket, executable quantity is preserved per exact `accountingAsset` price
  slice. An IOC takes only the slices its exact price reaches, even within one
  APY bucket, and never consumes worse-priced slices at a better price. A resting
  order fixes an implied rate, so it fills at the price of that rate at the trade's
  block time, not at the submitted `order.price`. As maturity nears, that carries
  a `PT` bid and a `YT` ask past their submitted price, and the order manager
  accepts it. A `PT` ask and a `YT` bid never fill past theirs. Its price must be strictly between 0 and 1, also in a replacement.
  An IOC fills slice by slice, at each slice's exact `accountingAsset` price.
- **Expiry:** as soon as simulated time reaches or passes `expiry_ns` (`T <= 0`,
  parsed from the instrument ID), snapshots, trades, and pending submissions or
  replacements invalidate the book and clear simulated liquidity even without a
  new snapshot arriving.
- **Fees and clock:** makers pay nothing. Set `fees_bps` to the market's annual
  taker rate (`taker_per_year`), which the simulator scales by the time left
  (see [Pendle LOB](../../venues/market-data/pendle-lob.md#simulation)).
  Simulation runs on receive time only
  (`supports_venue_time` is `false`).
