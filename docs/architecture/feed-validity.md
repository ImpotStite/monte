# Feed Validity

- **While any feed in a strategy's config is invalid, the strategy evaluates
  no Actor and submits no order.** PnL is still marked, the strategy keeps its
  mode, and it requotes on the first cycle once every feed is valid again.
- **There are four cases:** not yet seeded (live and replay), stale (live:
  data more than 30 s old, or nothing at all for 30 s, 90 s on chain; valid
  again once data arrives under 2 s old), crossed (live and replay: best bid
  above best ask), and gapped (live: the publisher sequence skips, then a 10 s
  hold).
- **Stale, crossed, and gapped feeds cancel every open order;** an unseeded
  feed leaves resting orders alone.
- **A feed seeds from a snapshot, or from 30 level updates** on venues that
  send a snapshot only on subscribe (Coinbase, OKX, Lighter) and Bybit. After
  seeding, the live runtime ignores recorder book snapshots, except the first
  after a feed's publisher session changes, which re-seeds it.
- **A recorder that stops publishing goes stale on the wall clock;** a wrong
  book that does not cross stays valid.
- **A strategy can say it does not need a feed's book** (`requires_book:
  false`): it holds no Actor back unless stale or gapped, and an Actor on
  its instrument quotes it empty once it has shown any book at all.

How each venue's book is built: [Market Data Feeds](market-data-feeds.md).
Which clock age reads: [Timestamps](../concepts/timestamps.md).

## Contents

- [What invalid means](#what-invalid-means)
- [The cases](#the-cases)
  - [Not yet seeded](#not-yet-seeded)
  - [Stale](#stale)
    - [Silent feeds](#silent-feeds)
  - [Crossed](#crossed)
  - [Gapped](#gapped)
- [A book the strategy does not need](#a-book-the-strategy-does-not-need)
- [Where validity shows](#where-validity-shows)
- [What does not make a feed invalid](#what-does-not-make-a-feed-invalid)

## What invalid means

`MarketDataEngine::feed_is_valid` is the one place that decides: a feed is
valid when it is seeded, not stale, not gapped, and not crossed. While any
feed in a strategy's config is invalid (for a feed whose book the strategy
does not need, see [A book the strategy does not
need](#a-book-the-strategy-does-not-need)):

- No Actor is evaluated, so no Actor submits, modifies, or cancels an order.
- PnL is still marked, so an operator sees the current value of any position
  carried in (inventory already held when the feed went invalid).
- The strategy keeps its mode. When every feed is valid again, the first cycle
  evaluates every Actor rather than waiting for a Signal to move, so the
  strategy quotes straight away.
- Resting orders: left alone for an unseeded feed (a strategy has none before
  its feeds first seed); cancelled for a stale, crossed, or gapped feed.
- Once every feed has been valid, a feed going invalid also changes what order
  events do: an event no longer wakes the order's Actor, so a cancel or fill
  cannot prompt a requote; instead the strategy cancels every order it can.
  That covers a submit acknowledged after the feed went invalid, which a venue
  that cancels by venue order ID could not cancel before.

## The cases

| Case | Applies to | Becomes invalid when | Becomes valid when | Open orders |
| --- | --- | --- | --- | --- |
| [Not yet seeded](#not-yet-seeded) | Live and replay | At startup, always | A snapshot arrives, or 30 level updates do | None yet |
| [Stale](#stale) | Live only | Data arrives more than 30 s old, or [nothing arrives](#silent-feeds) for 30 s (90 s on chain) | Data arrives less than 2 s old | Cancelled |
| [Crossed](#crossed) | Live and replay | Its best bid is above its best ask | An update uncrosses it | Cancelled |
| [Gapped](#gapped) | Live only | Its publisher sequence skips | 10 s later | Cancelled |

Stale, crossed, and gapped apply the same way in shadow live. In each, updates
keep being applied to the book while the feed is invalid, and on recovery the
strategy requotes in the mode it was in.

### Not yet seeded

Every feed starts invalid. A book built from a few deltas lacks what was
already resting when the consumer connected, which is the depth nearest the
touch (best bid and ask), so it is too thin (missing liquidity) and usually too
wide (an artificially large bid-ask spread). Per-venue timing:
[How each venue seeds](market-data-feeds.md#how-each-venue-seeds).

A feed seeds in one of two ways:

- **A snapshot.** It replaces the book outright, however deep the
  subscription reaches (Databento's `MBP-1`/`CMBP-1` is the best bid and ask
  alone, `MBP-10` is 10 levels, and `MBO` is order-by-order). Either a venue
  snapshot, or a recorder's book snapshot for an order-by-order venue (Kuru,
  KURU2, Crystal, Databento MBO), which a live strategy waits up to
  about a minute for. After seeding, the live runtime ignores a recorder's
  later book snapshots. Venue snapshots are applied, except on a seeded
  order-by-order feed: its recorder sends its own, so a venue snapshot there
  came from elsewhere and is dropped, reported once per feed as an error.
- **`LEVEL_UPDATES_TO_SEED` (30) level updates**, only for venues that send a
  snapshot only on subscribe (Coinbase, OKX, Lighter), plus Bybit: its
  recorder has sent an image every minute since 2026-10-29, but a replay of an
  older recording would wait for one that never comes.
  - Every other venue has a whole book coming within the minute, so its feed
    waits rather than pricing against whatever levels happen to have moved.
    Binance's diff-depth stream, Bitget's `books50`/`books` stream, CDC's book
    stream, Gate's OBU stream, KuCoin's OBU stream, Kraken's `book` channel,
    and Polymarket's CLOB `market` stream send level updates
    and book images both, and seed only from the images
    (`SourceExchange::feed_waits_for_a_snapshot`).
  - Enough absolute level quantities fill in the book around the touch, but
    this measures activity, not completeness: a quiet market takes longer and
    arrives with less depth.
  - Order updates from an order-by-order venue never count; those feeds wait
    for a book snapshot.

Seeding is not a latch:

- A snapshot with no levels on either side means the recorder has lost the
  book, not that the book is empty. It leaves the feed unseeded until the next
  snapshot with levels.
- The Binance diff-depth, CDC, Gate OBU, KuCoin OBU, and Polymarket recorders
  send one when a diff goes missing or BBO verification fails, and drop level
  updates for that market until a fresh snapshot restores the book, so the feed
  is invalid while the book is unknown.
- The Kraken recorder sends no such marker. When a book message fails its
  checksum it publishes that pair's trades alone until the snapshot its
  resubscribe brings replaces the book, so a seeded feed stays seeded and
  holds a stale book for that gap. Three mismatches with no verified update
  between them end the recorder, so the feed goes stale after the silence
  timeout rather than unseeding immediately.
- A one-sided book is still a book, and seeds.

Replay holds a strategy the same way, seeding from the newest archived book
snapshot at or before the start. A run whose feed never seeds fails rather
than reporting a flat result.

### Stale

Live only. A feed goes stale when an update arrives more than 30 seconds old.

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

1. marks the feed invalid, so no Actor runs;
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
- Why 2 seconds: an on-chain venue's block time is in whole seconds and the
  `default` channel carries finalized blocks (about 0.57 s after proposal),
  so its data arrives up to about 2 seconds old even when caught up. The
  proposed channel arrives about 0.55 s sooner; the limit is the same.
- Logs `live feed <instrument> fresh again: data arrived <age>s old (under
  2s)`, written as info to the strategy log.

Limits: `STALE_FEED_AGE_NS` and `FRESH_FEED_AGE_NS` in `monte_bot`.

#### Silent feeds

Age measures only data that arrives, and a recorder that has died sends
nothing to measure: the book stops moving and the strategy would keep quoting
around it. So the live loop also checks on its own clock, and a feed goes
stale when **no envelope has arrived for it** for longer than its limit:

| Feed | Default limit | Why |
| --- | --- | --- |
| Off-chain venue (Binance, Bitget, Bybit, CDC, Coinbase, Extended, Gate, Kalshi, KuCoin, OKX, Kraken, Hyperliquid, Lighter, PENDLELOB, Polymarket, QFEX, Travix, Upbit, Databento, HelloTrade, Pyth Pro) | 30 s | Each recorder publishes every venue stream message it receives, and a venue stream keeps sending while its market trades. The same 30 s that makes arriving data stale. |
| On chain (Kuru, KURU2, Crystal, PENDLE, SLIPSTREAM, UNIV3, UNIV4) | 90 s | The recorder publishes only blocks that touch the market, so a quiet market can send no update for minutes. It also publishes the whole book every minute of block time, which is the signal a healthy quiet feed always sends: one minute, plus the same 30 s. |

In the committed fixture recordings, no off-chain venue feed goes longer than about
11 s without an envelope (Binance and Coinbase MON), and a quiet Crystal MON
market goes over 5 minutes without an update while its minute snapshots keep
coming; the silent-feed tests replay both.

- **Any envelope counts,** with or without a packet: a recorder publishes
  every envelope it numbers, even one that normalizes to no update (see
  [Gapped](#gapped)). So does an on-chain recorder's minute book snapshot,
  though the runtime does not apply it to a seeded book. One exception: an
  off-chain recorder's synthetic minute book image carries the receive time of
  the last venue book update applied to that book, so an off-chain envelope
  whose packet timestamp has not advanced past the last one seen in the
  current publisher session does not reset silence or feed age.
- Recorders send no heartbeat on a market's subject. A `heartbeat` envelope
  names no instrument, so it could not keep a feed alive even if one were
  sent. Each recorder's instrument list, on `md.<venue>.instruments`, is
  shaped as a heartbeat for that reason: a consumer whose wildcard takes it
  in passes over it.
- Watching a feed starts with its first envelope; before that it is unseeded,
  which holds the strategy anyway.
- A run can set its own limit per feed in the runtime JSON,
  `max_feed_silence_seconds` (see
  [Config Schema](../reference/config-schema.md#runtime-config)). An on-chain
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
- Limits: `OFFCHAIN_FEED_SILENCE_LIMIT_NS` and `ONCHAIN_FEED_SILENCE_LIMIT_NS`
  in `crates/runtime/src/bot/feed_silence.rs`.

When a feed goes silent, the live runtime does what late data does: marks
the feed stale, cancels every open order with action trigger `stale_feed`,
and logs `live feed <instrument> stale: nothing arrived for <seconds>s (limit
<limit>s); ...` as an error to the strategy log. It recovers the same way
too, once data arrives under 2 seconds old, logging `fresh again`. When that
data is an on-chain recorder's minute snapshot, which the runtime does not
apply, the strategy requotes in a cycle of its own (action trigger
`feed_hold_released`) rather than waiting for the next update.

### Crossed

Live and replay. A feed is crossed while its best bid is above its best ask,
as the strategy's own book sees it after a packet. No venue's book can cross,
so a crossed book is missing an update or holds one it should not, and cannot
be quoted against. A locked book (bid equals ask) is not held invalid live,
though the offline correctness invariant in
[Market Data Correctness](market-data-correctness.md) flags locked books during
feed validation.

A book with `requires_book: false` still reports its crossed state in strategy
status. Its crossings and recoveries produce no strategy or live loop log
entries.

When a required book crosses, the strategy takes the following steps.

1. treats the feed as invalid, so no Actor runs;
2. cancels every open order, with action trigger `crossed_book`;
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

Such a book stays crossed until an update happens to correct it, since the
live runtime does not resync from recorder snapshots after seeding.

### Gapped

Live only. Every recorder numbers the envelopes it publishes for an instrument
from zero, one up per envelope, in `publisher_sequence`. The live stream is
Core NATS, best effort with no redelivery, so a skipped sequence means
messages were dropped between recorder and strategy. The book is then missing
an update, and nothing resyncs it: the live runtime does not re-seed from
recorder snapshots once a feed is seeded.

When a feed skips a sequence, the strategy:

1. treats the feed as invalid, so no Actor runs;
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
  snapshot. Kalshi keeps this requirement until a nonempty venue snapshot
  or recorder minute image restores the full book. A delta at one price
  cannot repair a lost deletion at another. For other venues, any book
  update on the next consecutive sequence or on sequence zero of a new
  session qualifies. Trades, scalar updates and empty envelopes leave the
  book requirement in place.
- Repeated, regressing or missing publisher sequences cannot satisfy the
  book requirement. Neither can strictly older off-chain packets. Equal
  timestamps are fine when the publisher sequence advances.
- The live loop wakes at expiry if the book requirement is satisfied or
  the feed is scalar-only. Otherwise it waits for a qualifying update.
  [Staleness](#stale) independently keeps a feed invalid.
- On release the runtime logs `live feed <instrument> valid again after
  its 10s hold for lost messages` (info). The strategy requotes in a cycle
  of its own (action trigger `feed_hold_released`) once no packet is waiting.
- A gap that lands while a feed is already held is logged in its own right and
  pushes the hold out from when it arrived.
- The hold is a wait, not a repair. Most gaps are one message in a busy book,
  which later updates to the same levels supersede. What a gap leaves behind
  is a level whose removal was lost, and the next update that crosses it drops
  it (see [Removal of stale orders and
  levels](market-update-types.md#removal-of-stale-orders-and-levels)); the
  hold buys time for that before the strategy prices. A book still wrong after
  the hold shows up as [crossed](#crossed) or [stale](#stale).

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
- Not gaps: a sequence at or below the furthest seen (a repeat or reordering,
  which loses nothing), and a changed `publisher_session_id`: a recorder that
  restarted and began numbering again, or the on-chain proposed channel's
  [resync](../reference/market-data-spec/onchain-engine.md#proposed-channel).
  That restarts the tracking, and the feed re-seeds from the new session's
  first recorder book snapshot, applied even though the feed is seeded. The
  change is logged (`publisher session changed from <old> to <new>`) but does
  not hold the feed or cancel orders. Anyone who can publish to NATS can
  start a session too, so until NATS authentication is on, a forged session
  can replace a book this way, a risk accepted in exchange for not canceling
  resting orders on every recorder restart. A new
  session numbers from zero, so one whose first envelope here is past zero
  lost the ones before it, and is a gap like any other (logged as
  `publisher_sequence began a new session at <seen>`).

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
  [silent feed](#silent-feeds) is caught only after 30 s (90 s on chain),
  and quotes rest at their last prices until then.
- **A missed message the sequence does not show.**
  - A recorder that restarts drops whatever arrived while it was down without
    skipping a sequence (the new session numbers from zero). Venues that
    snapshot on subscribe repair themselves there, since the restart
    resubscribes; an order-by-order venue repairs at its new session's first
    recorder book snapshot, which an on-chain recorder publishes for every
    market as it starts. Until then the feed stays valid on the old book.
  - A drop between the venue and the recorder: outside Binance diff-depth
    (`U`/`u`), Bitget (`seq`/`pseq`), CDC (`pu`/`u`), Gate OBU (`U`/`u`),
    KuCoin OBU (`O`/`C`), Kraken (CRC32 checksum), and Polymarket (reported
    `best_bid`/`best_ask` verification), recorders do not check
    the venue's own sequence.
- **A wrong book that is not crossed.** A recorder that misparses an event, a
  KURU2 recorder whose book differs from the chain's (logged once per window,
  not repaired), or a missed message gives data that is fresh and wrong. Past
  the 10 s hold a gap buys, only a wrong book that crosses is caught, and a
  level or order it crosses is then dropped rather than held against.
