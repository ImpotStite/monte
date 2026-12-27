# Market Data Correctness

- **Correct means internally consistent, not perfect.** Venues throttle,
  batch, hide liquidity, and report trades before the book update; a correct
  parser respects source order and produces book, trade, and packet
  semantics that agree with each other.
- **A trade's side is the aggressor's.** A buy trades against asks, a sell
  against bids; a source that reports the maker side (the resting
  counterparty's side) is flipped in normalization. A flipped side is a common
  bug.
- **Events atomic in the source stay in one packet,** live as in replay, and
  replaying the same segments is deterministic. A recorder publishes the
  frames of one socket read as one envelope per market, the packet replay
  builds from their shared receive time.
- **A locked or crossed book is usually a parser bug.** Once both sides are
  initialized, `best_bid < best_ask` must hold; a venue that can publish one
  needs a documented exception.
- **A source gap must cause an explicit reset, reload, or failure,** never
  silent recovery.
- **The live stream must carry exactly what replay builds,** through
  `live_updates_from_market_data_updates`, never per-venue JSON, with a
  round-trip test case for every update shape.

How each venue maps onto updates: [Market Update Types](market-update-types.md).
Inspecting a book: [Feed Replay](../core-workflow/feed-replay.md). Before
accepting a new feed: the [Review Checklist](#review-checklist). Terminology:
[Glossary](../glossary.md) and
[Trading & Market-Making Primer](../trading-primer.md).

## Contents

- [Core Definition](#core-definition)
- [Hard Invariants](#hard-invariants)
- [Trade Direction Checks](#trade-direction-checks)
- [Statistical Sanity Checks](#statistical-sanity-checks)
- [Fixture Requirements For New Feeds](#fixture-requirements-for-new-feeds)
- [Suggested Automated Validator](#suggested-automated-validator)
- [Review Checklist](#review-checklist)

## Core Definition

A normalized feed is correct when:

- every source event that matters to public book or trade state is in the
  normalized stream, or deliberately excluded by documented feed semantics;
- applying the book updates from an initial snapshot gives the book state the
  source implies;
- `TradeUpdate.side` is the aggressor side (a buy trades against asks, a sell
  against bids); sources that report maker side are flipped in normalization;
- packets keep the venue's ordering boundary: events atomic in the source (one
  chain transaction, or one message with a trade and book change) stay in one
  `MarketDataPacket`, live and in replay;
- replaying the same segments through `MarketDataEngine` is deterministic.

## Hard Invariants

These are validation requirements, not a claim that every adapter enforces
them. A check fails validation unless the feed has a documented exception that
the validator records explicitly. Known exceptions:

- WebSocket archives can contain regressing event timestamps across streams.
- Lighter archives zero-price deleveraging records and Binance USD-M archives
  zero-price `X: NA` trades; the normalizer drops both, so they reach no
  consumer (`level_events::is_print`).
- HelloTrade reports trade corrections that replay cannot retract.

See [Live recording setup](../operations/recorder-setup/README.md).

### Numeric Fields

- Prices, quantities, sizes, and notionals are finite.
- Prices are strictly positive.
- Displayed book quantities are non-negative.
- Trade sizes are strictly positive.
- Price and quantity precision does not silently round source values across
  tick (minimum price increment) or lot (minimum quantity step) boundaries.

### Ordering

Prefer to preserve exchange semantics in the recorder. Keep the original
order, identifiers, timestamps and flags in both the archive and live stream
so a parser can interpret the same evidence now and after a correction.
For example, if the exchange lists trades 12, 11 and 10 newest first, keep
that sequence in the recording. If consumers need chronological order,
apply 10, 11 and 12 in the live and replay parsers so the market ends
on trade 12.

When feeds overlap, preserve each feed independently in the archive and
live stream. For example, a fast best bid and offer feed may report a new
best bid before a slower depth feed reports the same price and quantity.
Keep both messages with their source channels and any exchange sequence
numbers. Arbitrate between feeds in the shared live and replay parser,
where we decide which updates to apply to the book. Keeping both inputs
lets us test a different arbitration rule against the original messages.

Packet boundaries follow the socket read. Several messages for the same
market can share a packet. Preserve any message boundaries needed to
interpret the events, and never sort across those boundaries.

- Packet timestamps are monotonic per instrument.
- Update timestamps are monotonic within a packet stream (equal timestamps
  allowed when the source batches events).
- Sequence numbers, block numbers, transaction indexes, log indexes, and venue
  update ids never move backward within a feed. Check each feed separately
  because a slower feed can report an earlier update after a faster one.
- A detected source gap causes an explicit reset, snapshot reload, or
  validation failure. Silent gap recovery is not acceptable.

### Book State

After every book-affecting update:

- Bids are ordered highest to lowest; asks lowest to highest.
- A price appears at most once per side.
- Zero-quantity levels are removed, unless the representation needs a delete
  marker before applying the update.
- Aggregate quantity at each price is non-negative.
- An order-level book has no negative order quantity, no duplicate resting
  order id, and no level total that disagrees with its orders.
- Once both sides are initialized, the book is never locked
  (`best_bid == best_ask`) or crossed (`best_bid > best_ask`):
  `best_bid < best_ask`.

A locked or crossed book is usually a parser bug: side inversion,
absolute-vs-delta confusion, stale snapshot handling, wrong delete semantics,
or misordered packet application. If a venue can legitimately publish one,
document when, and have validation report the rate and examples.

### Packet Semantics

- All updates in a packet share the intended source boundary.
- Apply messages in arrival order. Within each message, apply updates in
  the order defined by the venue's semantics.
- End-of-packet state is what Signals, samplers, and simulation observe after
  every update in the packet is applied.
- Combined trade/order events keep both halves: the trade print and the book
  change.

### Live Stream

A live consumer must see exactly the updates replay does.

- Every normalized update reaches the live stream through
  `live_updates_from_market_data_updates` (the `MarketDataUpdate` serde form),
  built with the normalizer replay uses. Never per-venue JSON.
- `every_update_round_trips_through_the_live_envelope` requires each update,
  header and all, to come back exactly as it went in. A new update shape is
  not done until it has a case there with every optional field set.
- `recorded_packets_round_trip_through_the_live_envelope` checks every update
  in recorded Coinbase and Kuru packets using the full `MarketDataUpdate`
  wire format. Keep `serde_json`'s `float_roundtrip` enabled so decoding
  a serialized quantity recovers the original `f64`.
- Raw on-chain amounts wider than `u64` serialize as decimal strings
  (`decimal_string`), since a JSON number would round them.
- A consumer that cannot parse an envelope drops it, leaving a sequence gap
  that holds its feed invalid. Deploy consumers that read a changed update
  type before the recorders that write it.
- The on-chain proposed channel is the one exception: after an abandoned
  proposal it has published updates replay never builds, until its resync
  re-seeds the book (see
  [Proposed Channel](../reference/market-data-spec/onchain-engine.md#proposed-channel)).

Why: hand-written encoders and decoders lose whatever one side skips, with no
error. Before this rule, Crystal fills reached no live book, KURU2 and Crystal
order updates arrived as anonymous changes without their source event type or
blockchain attributes, and Perpl fills wrote the venue's order number over the
book key.

## Trade Direction Checks

Trade direction is a common normalization bug. Compare each trade with the
book immediately before it is applied, and run this before any local
[leading-trade adjustment](../concepts/market-data.md#adjusting-books-for-trades),
since the goal is to check the trade side against the book the parser
produced.

**Hard check**, where trade and book change are one source event:

- A buy removes or reduces ask liquidity; a sell, bid liquidity.
- The trade price matches the changed resting level, unless the source
  explicitly represents a sweep through several levels.
- Signed quantity agrees with side wherever derived: buys positive, sells
  negative.

**Heuristic check**, where trades and book arrive on separate streams:

- With both sides present, a buy prints (executes) at or above the best ask and
  a sell at or below the best bid.
- A buy at the bid or a sell at the ask is strong evidence of a flipped sign.
- Trades inside the spread (between best bid and best ask), far through the
  book (past multiple resting levels), or outside displayed depth are counted
  and sampled for inspection, not assumed wrong.
- Report mismatch rates by instrument and window. A few may be stream
  latency, hidden liquidity (unshown resting orders such as iceberg or
  non-displayed orders), aggregation, or throttled books; a systematic mismatch
  is a parser bug until proven otherwise.

## Statistical Sanity Checks

Not proofs, but they catch many broken integrations quickly:

- Active instruments have non-empty books soon after replay starts.
- Best bid, best ask, midpoint, spread, and top-of-book quantities are present
  for most active packets.
- Spreads are positive with plausible distributions for the venue and
  instrument.
- No unexplained extreme quote jumps, trade sizes, or volumes.
- Update rates are plausible for the source feed configuration.
- Trade prices are usually near the contemporaneous BBO.
- Daily or fixture-level volume is in the rough range the venue reports.
- Replaying a window twice gives identical counts, first/last timestamps, and
  invariant summaries.

Output summary statistics plus a few concrete examples with timestamps,
packet and update indexes, prices, quantities, and source ids where
available.

## Fixture Requirements For New Feeds

- At least one correctness fixture over an active window: trades, book
  updates, BBO moves, and at least one non-trivial transition (snapshot,
  resubscription, or sequence reset) if the venue has them.
- At least 200 sample rows or validation events per instrument.
- Enough context to understand each trade and book state: best bid price,
  best bid quantity, best ask quantity, best ask price, trade signed quantity,
  trade price.
- Use `TradeSampler` when trade-time behavior matters, or `EOPSignalSampler`
  around an expression such as `abs(signed_quantity) > X`, `spread <= 0`, or
  `trade_direction_mismatch > 0` when the interesting behavior is sparse.

## Suggested Automated Validator

Replay historical packets through the same normalization and
`MarketDataEngine` path as signal sampling and simulation. Per instrument and
window, emit:

- **Source coverage**: packet, update, trade, book update, and snapshot
  counts; first and last timestamp.
- **Invariant failures**: counts and first examples for invalid numbers,
  non-monotonic ordering, sequence gaps, duplicate levels, negative
  quantities, locked books, and crossed books.
- **Trade direction**: counts of buy-at-ask, sell-at-bid, inside-spread,
  through-book, outside-depth, and side-mismatch examples.
- **Book health**: time to first valid book, percent of packets with a valid
  BBO, and spread, midpoint-jump, and top-level quantity distributions.
- **Determinism**: whether a second replay gives the same counts and
  summaries.
- **Reproduction hints**: `feed_replay` command, market-data root,
  instrument, date, and timestamp range for each representative failure.

Hard failures block accepting the feed; warnings need an explanation in the
feed review.

## Review Checklist

Before accepting a new feed:

- [ ] Source side convention confirmed and mapped to aggressor side.
- [ ] Retail Price Improvement (RPI) trades checked for, handled as described in
      [RPI trades](../checklists/new-market-data-source.md#rpi-trades), and the
      answer recorded on the venue's market-data page, even if "none".
- [ ] All venue timestamps preserved and mapped to `receivedTimestampNs`,
      `timestampNs`, and `eventTimestampNs` (where reported separately), and
      added to the clock-field table in
      [Market Data Storage and Replay Specification](../reference/market-data-spec/README.md#clock-field-per-venue).
- [ ] Where the venue offers multiple feed or transport options, latency was
      measured and findings documented on the venue's market-data page.
- [ ] Book update kind confirmed: absolute quantities, deltas, order-level
      changes, or periodic snapshots.
- [ ] Snapshot and sequence-gap recovery behavior confirmed.
- [ ] Hard invariants run on an active fixture window.
- [ ] `feed_replay` run on a few seconds of data and output inspected against
      expectations: level books do not print `orders=[...]` while
      order-by-order books print real order IDs summing to `total`;
      `timestamp` and `venue_timestamp` are populated (where the venue
      provides them) and monotonic in nanoseconds; both sides populate
      promptly without locked/crossed books or lingering zero-quantity levels;
      `qty_before`/`qty_after` match book transitions; prices and quantities
      use the right quote/base units; `trade_side` matches aggressor direction
      against the book (and opposite-side reduction in the same packet for
      combined feeds); `update_type`, `source_event_type`, and venue-specific
      metadata fields are populated; and atomic events stay grouped in one
      packet. Include a few packets of `feed_replay` output when reporting back
      to the user on the integration.
- [ ] Locked/crossed examples, if any, inspected with `feed_replay`.
- [ ] Trade-direction mismatches inspected against the pre-trade book.
- [ ] Volume and update-rate statistics compared with source expectations.
- [ ] Replay determinism verified.
- [ ] Every update the recorder emits round-trips through the live stream
      exactly (see [Live Stream](#live-stream)).
- [ ] Signal sampling tests added or updated so the feed behavior is
      reviewable.
- [ ] Live frame parser avoids `serde_json::Value` DOM parsing on the hot path
      (uses single-pass routing, typed structs with borrowed strings, and
      deferred Avro construction inside `BackgroundAvroWriter::hold_with`).
- [ ] Profiled a 5-minute `signal_sampling` job on a live recording with
      standard Signals (`Midpoint`, `Microprice`, `TopOfBookImbalanceFitSignal`,
      `PriceForNotionalFitSignal`, `PassiveOFIImpulse`,
      `TradeFlowImbalanceFitSignal`, `EventWeightedEMATradePriceFitSignal`)
      using both callgrind (`Ir`) and wall-clock + `MONTE_PROFILE=1` counters,
      and remediated parser/replay hotspots (see
      [Profiling](../core-workflow/profiling.md)); for high-rate feeds, also
      spot-checked the live frame parser directly.
- [ ] Audited new recorder, parser, and replay code against existing venues
      for duplicated logic and refactored shared pieces into common helpers.

Background: [Market Data](../concepts/market-data.md),
[Market Update Types](market-update-types.md),
[Feed Replay](../core-workflow/feed-replay.md).
