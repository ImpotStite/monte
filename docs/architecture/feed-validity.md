# Feed Validity

Suppose a strategy offers to buy at $99 and sell at $101. Its connection
to the market goes quiet. If the market price falls to $95, someone can
still sell to the strategy at $99. **Stopping new orders alone leaves the
old orders exposed.**

Monte keeps a local view of each instrument's market data, called a **Feed**.
If any required feed becomes invalid, the strategy stops making new order
decisions across **all** its instruments. The strategy also tries to cancel
every open order if a feed goes stale, crosses, loses messages, or loses
a required book after the strategy has started quoting.
Waiting for the initial book alone does not trigger cancellations.

To understand the checks, follow the data from the trading venue to the strategy.

- The **order book** lists orders waiting to trade. The highest buy price
  is the **best bid** and the lowest sell price is the **best ask**.
  The quantities available at each price are the book's **depth**.
- A **recorder** subscribes to the venue and publishes numbered messages
  called **envelopes**. An envelope can carry a **packet** of updates
  sharing a timestamp, or no applicable updates.
- A **venue snapshot** or a recorder's **book snapshot** replaces the
  local book. A **delta** changes only part of it. A **trade** reports a
  completed transaction. Trades can keep arriving even when the book
  stops updating.

A valid feed has passed Monte's checks. It can still contain [undetected
errors](#what-does-not-make-a-feed-invalid).

## Contents

- [What invalid means](#what-invalid-means)
- [The cases](#the-cases)
  - [Not yet seeded](#not-yet-seeded)
  - [Stale](#stale)
    - [Silent feeds](#silent-feeds)
  - [Crossed](#crossed)
  - [Gapped](#gapped)
- [A market that matured](#a-market-that-matured)
- [A book the strategy does not need](#a-book-the-strategy-does-not-need)
- [Where validity shows](#where-validity-shows)
- [What does not make a feed invalid](#what-does-not-make-a-feed-invalid)

## What invalid means

An **Actor** is the part of a strategy that decides which orders to send
for one instrument. Before asking Actors for quotes, the strategy checks its feeds.
For a required book, `MarketDataEngine::feed_is_valid` requires a starting
book (the feed is **seeded**) and no stale, crossed, or gapped condition.
With [`requires_book: false`](#a-book-the-strategy-does-not-need), only
staleness and gaps block the strategy for that feed.

While any feed blocks the strategy, the following rules apply.

- The engine skips quote evaluation and handles cancellations itself.
- The strategy continues to estimate profit and loss (PnL) on positions
  it already holds, even if the underlying market data is stale.
- The strategy keeps its mode. On the first cycle after all requirements
  are met, it evaluates Actors without waiting for a change in a Signal
  (an input to an Actor's decision). This lets it resume quoting immediately
  if its mode and inputs allow it.
- A stale, crossed, or gapped feed triggers cancellation of open orders.
  After the first valid cycle, losing a required book also triggers
  cancellation (`unseeded_feed`). While a required book is missing or
  crossed, the engine retries eligible cancellations each cycle. It respects
  rate limits and skips cancellations already in flight.
- After the first valid cycle, Actors still receive their own order events
  during a hold so they can account for fills. The engine discards any
  order intents they return and cancels orders as they become eligible.
  That covers a submit acknowledged after the feed went invalid, which a venue
  that cancels by venue order ID could not cancel before.

## The cases

The table uses the default time limits for required books. **Several
conditions can apply at once.** For example, receiving a complete book
can satisfy the book requirement after a gap while the timer is still
running. The strategy waits for both.

| Condition | Applies to | What went wrong | What clears this condition |
| --- | --- | --- | --- |
| [Not yet seeded](#not-yet-seeded) | Live and replay | No starting book, or the recorder signaled that it lost the book | A nonempty venue or book snapshot, or 30 level updates on supported venues |
| [Stale](#stale) | Late data: live only. [Silence](#silent-feeds): live and replay | Data arrives over 30 s old, or the silence timer expires (30 s off-chain, 90 s on-chain) | A qualifying update less than 2 s old. Arcus, Aster, BULK, Bullet, Gum and Kalshi book feeds require a book update |
| [Crossed](#crossed) | Live and replay | The best bid exceeds the best ask | An update removes the crossing |
| [Gapped](#gapped) | Live only | The recorder's message sequence skips a number | At least 10 s **and** a qualifying book update. Arcus, Aster, BULK, Bullet, Gum and Kalshi require a nonempty full book. Scalar-only feeds need only the timer |

The live checks also run in shadow live. The runtime continues to process
updates during a hold so the book can catch up.

### Not yet seeded

A delta can tell us that 10 units are now available at $99 without saying
anything about orders already waiting at $100. Starting from deltas alone
can therefore make the gap between the best bid and ask (the **spread**)
look wider than it is. See [how each venue seeds](market-data-feeds.md#how-each-venue-seeds).

A [scalar-only feed](../signals/external-scalar.md#behavior-and-validity)
receives individual values instead of a book and can seed from a scalar
update. The rules below describe book feeds.

A book feed can seed in two ways.

- **A nonempty venue or book snapshot** replaces the book to the depth
  covered by the subscription. For example, Databento's `MBP-1` covers
  only the best bid and ask, while `MBP-10` covers ten price levels.
  Order-by-order feeds such as Kuru, KURU2, Crystal, and Databento MBO
  can wait about a minute for the recorder's book snapshot.
- **30 level updates** (`LEVEL_UPDATES_TO_SEED`) can also seed ATLAS,
  Coinbase, OKX, Lighter, and Bybit. The first four send a venue snapshot
  only on subscription. Older Bybit recordings lack the periodic book
  snapshots introduced on 2026-10-29.
  - Arcus, Aster, BULK, Bullet, Gum, Kalshi, and other venues where
    `SourceExchange::feed_waits_for_a_snapshot` is true wait for a full
    book even if many levels have changed.
  - A level update gives the quantity at one price. Counting updates
    measures activity, so even 30 updates can leave some prices missing.
    Individual order updates never count toward this threshold.

Once seeded, the live runtime skips recorder book snapshots while the
feed is **valid**, unless it needs to reseed after a publisher restart.
An invalid feed can accept a recorder book snapshot even if it was
already seeded. The runtime applies venue snapshots except on seeded
order-by-order feeds, where it drops unexpected venue snapshots and
reports an error once per feed.

A feed can lose its starting book.

- An accepted venue or book snapshot with no levels on either side
  leaves a required book unseeded. A one-sided book is enough to seed.
- Recorders including Aster, Binance diff-depth, BULK, CDC, Gate OBU, Kalshi,
  Kraken, KuCoin OBU, and Polymarket use empty books to signal that they
  lost track of the book. They withhold level updates for the affected market
  until they restore it.

Replay holds a strategy the same way, seeding from the newest archived book
snapshot at or before the start. A run whose feed never seeds fails rather
than reporting a flat result. A run that loses a book after trading, even
until the window ends, reports the result up to then with its orders
cancelled. Its `summary.json` lists each needed feed whose book was still
missing or [crossed](#crossed) at the end under `missing_books`, with when the
book was lost as `open_since_ns`. Check for it before comparing runs: a
24-hour run that lost its book after one minute has one minute of trading. The
field is omitted when there were none, and a book lost and recovered during the
run is not listed.

### Stale

There are two ways to go stale. Data can arrive too late, or
the feed can go [silent](#silent-feeds). The first check is live only, since
replayed data always arrives on time. By default, it trips
when data arrives more than 30 seconds old.

The [runtime config](../reference/config-schema.md#runtime-config) can set
`feed_overrides.<instrument>.stale_age_seconds`. Recovery requires data
younger than half that limit or 2 seconds, whichever is shorter. For
example, a 2-second limit requires data younger than 1 second to recover.
The examples below use the defaults.

- **Age** is wall clock minus the time the data describes: the recorder's
  receive time (the update's timestamp) or, for an on-chain venue, the block
  time the envelope carries.
- Why block time on chain: on-chain updates run on receive time too, but a
  block's data is as old as the block. A recorder fed old blocks by a lagging
  RPC node receives them late, so only block time shows them old. The age
  covers both a recorder behind the chain and a backlog between recorder and
  strategy. See [Timestamps](../concepts/timestamps.md) for why ordering and
  age read different clocks.

When a feed goes stale, the live runtime:

1. marks the feed invalid, so no Actor quotes;
2. cancels every open order, with action trigger `stale_feed`, because quotes
   left resting were priced from data the strategy can no longer see;
3. logs `live feed <instrument> stale: data arrived <age>s old ...` and writes
   it as an error to the strategy log.

Recovery:

- The stale update is still applied, so the book keeps catching up.
- Valid again only once an update arrives **under 2 seconds** old, not as
  soon as one is under 30: a recorder working through a backlog crosses 30
  seconds on its way down, and quoting then would price against data still
  most of 30 seconds behind.
- On Arcus, Aster, BULK, Bullet, Gum and Kalshi book feeds, a late trade can make the feed stale.
  Only a fresh book update can clear that hold. A
  [scalar-only feed](../signals/external-scalar.md#behavior-and-validity)
  on the same instrument ID can recover on a fresh scalar update.
- Why 2 seconds: an on-chain venue's block time is in whole seconds and the
  `default` channel carries finalized blocks (about 0.57 s after proposal),
  so its data arrives up to about 2 seconds old even when caught up. The
  proposed channel arrives about 0.55 s sooner; the limit is the same.
- Logs `live feed <instrument> fresh again: data arrived <age>s old (under
  2s)`, written as info to the strategy log.

See `FeedAgePolicy` in `crates/engine/src/live_feed_health/mod.rs`.

#### Silent feeds

Age measures only data that arrives, and a recorder that has died sends
nothing to measure: the book stops moving and the strategy would keep quoting
around it. So the live loop also checks on its own clock, and a feed goes
stale when its **silence timer** runs past the configured limit.

| Feed | Default limit | Why |
| --- | --- | --- |
| Off-chain | 30 s | Defaults to the arriving-data age limit. |
| On-chain | 90 s | Defaults to 60 s plus the age limit. A quiet market may publish only a recorder book snapshot each minute. |

In the committed fixture recordings, no off-chain venue feed goes longer than about
11 s without an envelope (Binance and Coinbase MON), and a quiet Crystal MON
market goes over 5 minutes without an update while its minute snapshots keep
coming; the silent-feed tests replay both.

- By default, any envelope resets the timer, even one that normalizes to
  no update (see [Gapped](#gapped)). An on-chain minute snapshot counts
  even when the runtime skips it on a seeded book.
- An off-chain recorder timestamps a minute image with the receipt time
  of the last venue book update it applied. Within a publisher session,
  off-chain packets with a repeated or older timestamp cannot reset
  silence or refresh feed age.
- **Arcus, Aster, BULK, Bullet, Gum and Kalshi book feeds** track depth independently of trades.
  The first envelope starts the timer. After that, only a book update with a newer
  timestamp resets it. Trades, scalar updates and empty envelopes cannot extend the
  deadline or advance the book timestamp. A scalar-only subscription on
  any of these venues follows the default rule.
- On these book feeds, the first depth packet in a session and any
  recorder book snapshot (on Arcus, BULK and Bullet, any book snapshot) with a newer timestamp start the timer from the depth receipt time,
  capped at the current time. This applies both on joining and after a
  gap. For example, if a minute image arrives with 29-second-old depth,
  only one second remains under the default 30-second limit.
- Recorders send no heartbeat on a market's subject. A `heartbeat` envelope
  names no instrument, so it could not keep a feed alive even if one were
  sent. Each recorder's instrument list, on `md.<venue>.instruments`, is
  shaped as a heartbeat for that reason: a consumer whose wildcard takes it
  in passes over it.
- Watching a feed starts with its first envelope; before that it is unseeded,
  which holds the strategy anyway.
- A strategy sets its own limit per feed with
  [`feed_settings.<instrument>.max_feed_silence_seconds`](../concepts/strategies/config.md#max_feed_silence_seconds),
  used live and in simulation. The runtime config can replace it for one live
  run with `feed_overrides`. An on-chain
  limit at or under a minute holds a quiet but healthy feed between its
  snapshots. An off-chain market that can go quiet for more than 30 s, such as
  a thinly traded one or Databento outside trading hours, needs a longer
  limit, or it holds the strategy while quiet. Pyth Pro keeps sending every
  tick while a market is closed, so it does not go silent, and those ticks
  carry no packet, so staleness never judges them; instead its normalizer
  clears the book when the market closes or its quote is more than 30 s old,
  which unseeds the feed (see
  [Pyth Pro](../venues/market-data/pyth.md#gaps-and-validity)).
- The check runs only when no message is waiting, so a packet already
  received counts before its feed is judged silent.
- An explicit silence limit overrides the age-based default without
  changing the arriving-data age check.

When a feed goes silent, the live runtime does what late data does: marks
the feed stale, cancels every open order with action trigger `stale_feed`,
and logs `live feed <instrument> stale: nothing arrived for <seconds>s (limit
<limit>s); ...` as an error to the strategy log. It recovers the same way
too, once a [qualifying update](#stale) arrives, logging `fresh again`. When that
data is an on-chain recorder's minute snapshot, which the runtime does not
apply, the strategy requotes in a cycle of its own (action trigger
`feed_hold_released`) rather than waiting for the next update.

**Strategy simulation** runs the same timer on replayed time, so a strategy
stops quoting around a book whose recording has a gap, as it would have live.
For example, if Binance updates stop at 10:00:00, the simulated strategy
cancels its orders at 10:00:30 and quotes again on the next Binance update.

- The limit is the strategy's own, so a simulation and a live run share it. A
  busy feed can use a much shorter limit than 30 s. Measure its longest normal
  gap first.
- An on-chain recorder's snapshot resets the timer and ends a hold, as live.
  Replay takes one to arrive at every UTC minute, so a limit of a minute or
  more, the 90 s default included, never runs out. A recorder that was down
  fills in the minutes it missed, so the recording does not show the outage,
  and a simulation does not hold for it as live would have.
- A feed replayed from an [external archive](../operations/external-feeds.md)
  gets no assumed snapshots, since its publisher may send none. Every recorded
  message counts as it would have live, and the on-chain 90 s default can run
  out.
- An off-chain envelope that carries no update resets the live timer but does
  not appear in replay, so replay can hold slightly sooner under a short limit.
- An off-chain recorder's minute image neither resets the timer nor ends a
  hold, as live. Its archived row carries the time it was written, so replay
  recognizes one as a book snapshot with no venue time on a feed whose book
  updates have one. It cannot recognize the images of Travix, whose book never
  has a venue time, or those before a feed's first book update. Those
  reset the timer and end a hold.
- A run can end while a feed is held. The hold counts up to the end of the run.
- `summary.json` lists each feed that was held under `silent_feeds`, with the
  number of `holds` and `held_seconds`. The field is omitted when there were none.
- In a batch, a silent feed holds only the cases that read it. Those cases must
  set the same limit for it.
- Signal sampling does not run this check.

### Crossed

Live and replay. A feed is crossed while its best bid is above its best ask,
as the strategy's own book sees it after a packet. For example,
a $101 bid and a $100 ask could trade immediately on a continuous matching
engine. Seeing both still resting can indicate a missing update.
A locked book (bid equals ask) is allowed live,
though the offline correctness invariant in
[Market Data Correctness](market-data-correctness.md) flags locked books during
feed validation.

A book with `requires_book: false` still reports its crossed state in strategy
status. Its crossings and recoveries produce no strategy or live loop log
entries.

When a required book crosses, the strategy takes the following steps.

1. treats the feed as invalid, so no Actor quotes;
2. tries to cancel every eligible order each cycle until recovery (`crossed_book`);
3. in live and shadow, logs `live feed <instrument> crossed at
   publisher_sequence <sequence>, publisher_session_id <session>: best bid
   <bid> above best ask <ask>; ...` and writes it as an error to the strategy
   log.

When that book uncrosses, the live loop logs
`live feed <instrument> uncrossed at publisher_sequence <sequence>,
publisher_session_id <session>` (info in the strategy log).

Reading the log lines:

- They name the live envelope whose updates crossed (or uncrossed) the book,
  as the envelope names itself, so the message can be found on the live
  stream or in the archive, where the recorder writes the same counter as
  `sequenceNumber` on every row the envelope carried.
- The pair brackets the envelopes to read back: the one that broke the book
  and the one that happened to correct it.
- The sequence counts from zero per publisher session, so it names an
  envelope only together with the session; crossings with different sessions
  came from different recorder processes.
- Either field is left out when the envelope did not carry it; both are left
  out in replay, which has no envelopes.

A feed rarely gets here, because both venue kinds uncross themselves in the
same update that would have crossed them, logging a `WARN` line: an
order-by-order feed removes the orders a trade or resting order crosses, a
level feed removes the levels a delta crosses (see [Removal of stale orders
and levels](market-update-types.md#removal-of-stale-orders-and-levels)). What
still reaches the hold:

- a trade on a level venue, which names no level and proves nothing;
- a level batch whose own levels cross, which says both sides at once and is
  deliberately applied and left crossed for this hold;
- a book a snapshot seeds crossed.

A later update, including an accepted recorder book snapshot, can
uncross the book.

### Gapped

Live only. A **publisher sequence gap** means the strategy saw a jump in
the recorder's message numbers, for example from 41 to 43. It cannot tell
whether message 42 was a trade or a change to the book. The recorder
numbers envelopes per instrument from zero in `publisher_sequence`.
The live stream uses Core NATS, which does not redeliver missed messages.

A **venue sequence gap** occurs one step earlier, between the venue and
the recorder. For example, Aster and Kalshi recorders can detect a missing
venue update and publish an empty book to mark the feed unseeded. The
strategy can receive that message without missing any publisher sequence
numbers.

When the strategy detects a publisher sequence gap, it takes three steps.

1. treats the feed as invalid, so no Actor quotes;
2. cancels every open order, with action trigger `feed_gap`;
3. logs `live feed <instrument> lost <n> messages: publisher_sequence went from
   <last> to <seen> on publisher_session_id <session>; ...` and writes it as
   an error to the strategy log.

Recovery:

- Every gap starts a 10-second hold (`FEED_GAP_HOLD_NS` in `monte_bot`).
  [Scalar-only feeds](../signals/external-scalar.md#behavior-and-validity)
  release the hold on that timer alone. This preserves the last value of
  each scalar key until the publisher updates or invalidates it.
- All other feeds also need an accepted book update. The envelope that
  detected the gap qualifies only if it carries a non-empty full book
  snapshot. Aster, BULK, Bullet, Gum and Kalshi keep this requirement until a nonempty venue
  snapshot or recorder minute image restores the full book. A delta at one
  price cannot repair a lost deletion at another. Other venues generally accept a book
  update on a subsequent consecutive sequence or on sequence zero of a
  new session. Kraken Futures requires a full book on restart. Trades, scalar updates and empty envelopes leave the
  book requirement in place.
- Repeated, regressing or missing publisher sequences cannot satisfy the
  book requirement. Neither can strictly older off-chain packets. Equal
  timestamps are fine when the publisher sequence advances.
- A Bitget minute image arriving on the gap envelope can repair the book
  even if a trade has a newer timestamp. The image must be at least as
  recent as the last book update. An image older than the trade leaves
  the feed on hold until a qualifying book update arrives and the timer expires.
- The live loop wakes at expiry if the book requirement is satisfied or
  the feed is scalar-only. Otherwise it waits for a qualifying update.
  [Staleness](#stale) independently keeps a feed invalid.
- On release the runtime logs `live feed <instrument> valid again after
  its 10s hold for lost messages` (info). The strategy requotes in a cycle
  of its own (action trigger `feed_hold_released`) once no packet is waiting.
- A gap that lands while a feed is already held is logged in its own right and
  pushes the hold out from when it arrived.

For example, suppose message 42 removed the last order at $99. Message
43 updates $101. Even if message 44 updates $102, the local book still
shows an order at $99 that no longer exists. On Arcus, Aster, BULK, Bullet, Gum and Kalshi the
strategy waits for a full replacement book. On venues that accept a
later delta, the error can survive the hold undetected if the book stays
fresh and uncrossed.

What counts:

- The sequence is counted per envelope, not per packet. An envelope whose
  updates normalize to nothing a strategy applies carries no packet (a
  Hyperliquid `bbo` that repeats the top of book) but still
  consumed a sequence, so the runtime takes every envelope and the packet is
  only what it may apply afterwards.
- So every recorder must publish each number it takes. A recorder that
  numbers a message and does not publish it leaves a hole that reads here as
  a loss; a message with nothing to normalize (a HelloTrade instrument or
  snapshot boundary, a Databento trade whose side cannot be inferred) is
  published as an envelope with no updates rather than skipped.
- Venue-agnostic: every recorder numbers envelopes the same way, so one check
  covers every feed.
- A repeated or lower sequence number within a session does not start a gap.
- A changed `publisher_session_id` restarts sequence tracking. This can
  happen on a recorder restart or an on-chain proposed channel
  [resync](../reference/market-data-spec/onchain-engine.md#proposed-channel).
  The runtime logs `publisher session changed from <old> to <new>` and
  accepts a new recorder book snapshot even if already seeded. On level
  feeds, a nonempty venue snapshot can reseed the book first.
- A new session starting at zero normally leaves orders in place. Kraken
  Futures holds the feed, and cancels open orders, until the book is restored
  even at sequence zero.
  The runtime logs the hold as an error, and
  `feed <instrument> has its book again after a restart` (info) when it ends.
  If the first observed sequence of a new session is above zero, the
  runtime reports a gap (`publisher_sequence began a new session at <seen>`).
- The runtime trusts publisher session IDs. On an unauthenticated NATS
  connection, anyone with publish access can forge a new session and
  replace a book.

#### Feeds read straight from a recorder

A feed with a
[`direct_socket`](../operations/live-strategies.md#reading-a-recorder-directly)
skips NATS. Publisher sequence gaps are handled as above. Two more events mean
messages were lost, without saying how many. Both cancel every open order:

- **The strategy fell too far behind:** the recorder overwrote messages it had
  not read. The strategy shuts down, because the cause is its own and could
  repeat. A strategy that falls too far behind NATS is disconnected and stops
  too.
- **The recorder's connection closed,** usually because it restarted. The
  strategy keeps running and waits, because many strategies may read one
  recorder and it is usually back in seconds.

While it waits, the feed is marked gapped (action trigger `feed_gap`) and its
book and scalars are discarded. The mark holds the whole strategy, even one with
[`requires_book: false`](#a-book-the-strategy-does-not-need) for that feed. That
setting is for a market that may really be empty, and here only the strategy's
copy of the book is. The mark clears once the book is known again, which takes
one of:

- a whole book with levels, from the venue or the recorder;
- a whole book without levels that the recorder marks as the market's real
  state. Recorders of on-chain venues send these, and Kalshi's does. Any other
  empty book doesn't count, because recorders also send one when they lose
  their own;
- enough level updates to seed the feed by its venue's usual rule.

Two kinds of feed have no book to wait for. A feed with only scalars waits for a
new value. A feed that never showed a book waits for any message. There is no
10-second hold in any case.

If a feed has been receiving again for two minutes and is still held, the
strategy logs an error. This happens when an off-chain market is really empty,
because its recorder can't say so. Restart the strategy to quote there: it then
accepts any empty book, as at every startup.

A signal that reads a scalar stays invalid until the recorder sends that scalar
again, which can take a while for one sent only when it changes.

For example, a Binance feed waits for its recorder's next whole book, at most a
minute away. A Coinbase recorder only gets a whole book when it subscribes. If
the strategy is not reading by then, the feed counts as seeded after 30 level
updates and lacks the levels that have not changed since. Starting a strategy
beside a running Coinbase recorder has the same effect.

With `"seeding_mode": "immediate"`, the first level update makes the feed valid
with only that level in its book. The next whole book, from the venue or the
recorder, then fills in the rest.

Through NATS, a recorder restart leaves orders resting, because the strategy
never stops listening and misses nothing the new run sends.

## A market that matured

A Pendle market ends at the maturity in its instrument ID, midnight UTC. Its
order book then sends nothing and its AMM book empties. Neither is a fault, so
from maturity on the feed blocks no strategy, live or in replay, whatever state
it was in. An Actor on another market keeps trading.

An Actor that depends on the matured market stops:

- One that trades it sends no more orders. The simulator ends the orders that
  rest there.
- One that trades another market, with a valuation, edge or order reference that
  reads the matured one, cancels its orders and sends no more. That market's
  last price says nothing about another one.

In replay, Signals and PnL marks keep the last book before maturity, and the
strategy ignores what the archive records after it. With
[`include_yield`](../venues/market-data/pendle.md#yield-and-maturity), the PnL
mark is the redemption value instead. A feed first heard after its maturity gets
no such treatment: it blocks the strategy like any other feed.

## A book the strategy does not need

Some books a strategy can quote without:

- **Its own venue's book, when it is the only maker there.** The book holds
  only the strategy's orders, so it is empty before the first quote and
  again whenever the strategy cancels them all. A recorder that publishes
  such a book as snapshots with no levels leaves the feed unseeded (see
  [Not yet seeded](#not-yet-seeded)), so holding the strategy for it would
  stop it for good: the quotes that would seed the book never go out.
- **A reference book its Signals fall back from** when it has none or it is
  crossed, such as consolidated equity quotes: empty outside trading hours,
  and crossed for a few milliseconds at times.

`requires_book: false` in the strategy's
[feed settings](../concepts/strategies/config.md#feed-settings) says so. For
that feed:

- Neither not yet seeded nor crossed holds the strategy back, nor cancels
  anything, and the feed is not listed as unseeded. Order events keep waking
  Actors.
- Its updates are still applied, and its Signals read the book as it is. A
  Signal that needs both sides is invalid while one is missing, and an Actor
  valued by it acts as on any invalid valuation.
- An Actor quoting its instrument runs while the book has no levels, against
  an empty book, once the feed has shown any book data, which a snapshot
  with no levels counts as. The first frame wakes the Actor even when its
  valuation is unchanged. Until then that Actor alone waits, so it never
  quotes a book it has not seen. Without the setting such an Actor is
  skipped, even on a seeded feed whose levels have all gone, except in a
  cancel-only mode.
- Stale and gapped still hold the strategy and cancel open orders: they say
  the feed stopped or lost messages, not what its book holds.
- The strategy status still reports the feed's own `valid`, `crossed`, and
  so on, so a feed can show invalid while the strategy quotes.

## Where validity shows

- **Strategy status** (`strategy.<id>.status`): `feeds_valid`, and a `feeds`
  list with `requires_book`, `valid`, `stale`, `crossed`, and `gapped` per instrument.
- **Viewer**: a held strategy is badged `crossed`, `stale`, `gapped`, or
  `unseeded`, naming the feeds holding it; an unseeded ladder (order-book view)
  is marked rather than shown as a thin book.
- **Strategy log** (the viewer's log pane and the strategy log file): going
  stale or crossing a required book is an `ERROR` line, recovering an `INFO`
  line, and a feed removing stale orders a `WARN` line. "Errors only" hides the
  `INFO` lines.
- **Live loop** (stdout, so journald): the status line names each feed
  holding the strategy in `waiting_for_feeds`. The log records when feed
  requirements are first met, when feeds go stale or required books cross,
  and when they recover.

## What does not make a feed invalid

Each of these leaves a feed valid though its book may be wrong or old. Each is
a known gap.

- **A recorder that stops publishing, until its limit runs out.** A
  [silent feed](#silent-feeds) can leave quotes resting until the
  configured silence limit expires.
- **A missed message the sequence does not show.**
  - A recorder that restarts drops whatever arrived while it was down without
    skipping a sequence (the new session numbers from zero). Venues that
    snapshot on subscribe repair themselves there, since the restart
    resubscribes; an order-by-order venue repairs at its new session's first
    recorder book snapshot, which an on-chain recorder publishes for every
    market as it starts. Until then the old book can remain valid.
  - A drop between the venue and recorder can leave publisher numbers
    consecutive. Detection depends on the venue. For example, Aster checks
    depth update IDs, Kalshi checks per-subscription sequence numbers, and
    Kraken verifies a checksum.
- **A wrong book that is not crossed.** A recorder that misparses an event, a
  KURU2 recorder whose book differs from the chain's (logged once per window,
  not repaired), or a missed message gives data that is fresh and wrong.
