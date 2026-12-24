# Market data feeds

- **The recorder holds the authoritative book; each consumer rebuilds its
  own** from the same messages with the same `MarketDataEngine`. Nothing
  downstream of the Engine maintains a book.
- **An order-keyed book (on-chain venues and Databento MBO) is correct only
  after a snapshot.** An order resting before the consumer connected is never
  described, so its later cancel is a no-op. A level book overwrites the
  quantity at each price and has no order identity.
- **Replay seeds from the newest archived snapshot before its start** (within
  15 minutes for Binance, Bybit, CDC, Gate, Kraken, KuCoin, and Polymarket), so
  the book is complete from the first packet. A missing on-chain snapshot
  stream fails open: the book starts empty with no signal that it did.
- **Live, how soon a book is complete depends on the venue's stream:** within
  milliseconds on a snapshot stream, within 60 seconds on order-keyed,
  Binance, Bybit, CDC, Gate, Kraken, KuCoin, and Polymarket feeds. Coinbase,
  OKX, and Lighter send a
  snapshot only on subscribe, so their feeds count as seeded after
  `LEVEL_UPDATES_TO_SEED` level updates, never proven complete.
- **Core NATS is at-most-once.** A dropped message, an unparseable envelope,
  or a consumer bug desynchronizes a book, and on an order-keyed book can
  leave a phantom order. The viewer applies each recorder book snapshot.
  A live strategy skips periodic recorder images while its feed is valid
  in the same publisher session. It still applies venue snapshots on level
  feeds. See [Two kinds of snapshot](#two-kinds-of-snapshot).

What each venue sends: [Market Data](../concepts/market-data.md). When a feed
may be traded on: [Feed Validity](feed-validity.md). Update taxonomy:
[Market Update Types](market-update-types.md). Subjects and the publisher
queue: [Live Deployment Design](live-deployment-design.md).

## Contents

- [Who consumes a feed](#who-consumes-a-feed)
- [Two book models](#two-book-models)
- [Two kinds of snapshot](#two-kinds-of-snapshot)
- [Initializing a feed](#initializing-a-feed)
  - [How each venue seeds](#how-each-venue-seeds)
- [Maintaining a feed](#maintaining-a-feed)
- [When a book goes wrong](#when-a-book-goes-wrong)
- [Not implemented yet](#not-implemented-yet)
- [Reference measurements](#reference-measurements)

## Who consumes a feed

A recorder owns the venue connection, keeps the authoritative book in memory,
and fans out to segments and the live stream (JSON on NATS):

```text
venue / chain
  -> recorder          (authoritative book)
       -> segments (Avro)
       -> NATS  md.<exchange>.<instrument>.<channel>
            -> strategy        MarketDataEngine
            -> viewer          MarketDataEngine
```

- Both live consumers run the same `MarketDataEngine` and rebuild the book
  from the same messages.
- The strategy subscribes to its config's instruments; the viewer subscribes
  to the instrument of each open ladder (the UI's vertical order-book display)
  on the `default` channel and rebuilds its feed.
- Nothing downstream of the Engine maintains a book: a browser ladder reads
  the viewer process's reconstruction over SSE.

## Two book models

| Model | Venues | Maintained by |
| --- | --- | --- |
| Order keyed | Kuru (retired), KURU2, Crystal, Databento MBO (`XNAS.DBMBO.*`, `ARCX.DBMBO.*`, `BATS.DBMBO.*`, `XNYS.DBMBO.*`, `EDGX.DBMBO.*`) | `set_order_quantity(price, order_id, qty)` |
| Level | Binance, Bybit, CDC, OKX, Lighter, Coinbase, Gate, Gum, Kraken, KuCoin, Hyperliquid, PENDLELOB, Polymarket, QFEX, Travix, Upbit, Databento (`MBP-1`, `CMBP-1`, `MBP-10`), HelloTrade, Pyth Pro, PENDLE, SLIPSTREAM, UNIV3, UNIV4 | `set_level_quantity(price, qty)` |

Kuru (the first protocol) is retired: its recorder no longer runs, so it
publishes nothing live, and KURU2 replaced it. Its rows stay here because its
archived segments still replay exactly as they did.

- **Order keyed**: the on-chain venues (built on the shared `OnchainVenue`
  engine in `crates/market_data/src/onchain/`) and Databento MBO
  (Market-By-Order). Each resting order is tracked, so a level holds a list of
  orders. An update names its order; a removal sets that order's quantity to
  zero.
- **Level**: the venue sends the aggregate quantity now resting at a price
  (e.g. Databento MBP, Market-By-Price), and the consumer overwrites what it
  held. No order identity.

This decides everything below: an order-keyed consumer can only remove an
order it already knows about.

## Two kinds of snapshot

Both kinds carry a `BookSnapshot` payload. The live runtime uses the
**source event type** to decide whether to apply it. The same level feed can
send both kinds.

| Live update | How to publish it | What a live strategy does |
| --- | --- | --- |
| Recorder book snapshot | For a periodic image built from the recorder's local book, use `MarketDataUpdate::recorder_book_snapshot` (`GenericSourceEventType::RecorderBookSnapshot`). Some order-by-order venues have their own `OrderBookSnapshot` type. | Accepts it to seed a feed or reseed after a publisher restart. Skips it while the feed is valid in the same session. |
| Venue snapshot | For a level book supplied by the venue, including an initial or recovery image built from a REST snapshot and bridging diffs, use `MarketDataUpdate::book_snapshot` (`GenericSourceEventType::BookSnapshot`). | Replaces the level book even when the feed is valid. A seeded order-by-order feed rejects unexpected venue snapshots. |

Use `MarketDataUpdate::is_recorder_book_snapshot()` to recognize both generic
and venue-specific recorder book snapshots. An **empty invalidation marker**
on a level feed must reach a consumer that still considers its book valid.
Send it as an ordinary empty `BookSnapshot`. Marking it as
`RecorderBookSnapshot` would let that consumer skip it.

For example, Binance diff depth publishes its initial and recovery books as
venue snapshots. It marks periodic live images as `RecorderBookSnapshot`.
Binance partial depth sends venue snapshots on every update. Some older
level recorders still encode their periodic images as venue snapshots, so
consumers apply those images even on valid feeds.

Live book snapshots travel **in band** on the instrument's NATS subject,
in order with its deltas. Off-chain synthetic images carry the receive time
of the last venue book update applied to the book, so a timer cannot refresh
a stale feed. See [Feed Validity](feed-validity.md).

When trades arrive independently of depth, consumers should track book
freshness separately. A trade can arrive just before the silence deadline
or after the book has gone stale. Process the trade without resetting the
deadline or clearing the stale hold. A late subscriber might see a fresh
trade first, followed by a minute image of old depth. Check the age of that
image against the wall clock using its last venue book receipt. Using
the trade timestamp as the book watermark can bypass the age check.

Archive layout and replay tagging depend on the venue. Order-by-order
recorders write a separate snapshot stream with one segment per window.
Level recorders can write periodic images in the events stream at image
creation time. Replay uses these images to seed near the requested start
and can retain the ordinary `BookSnapshot` type.

## Initializing a feed

Incremental updates only describe changes. An order resting before a consumer
connected is never described: its add was missed, and its later cancel is a
no-op.

- An order-keyed feed is only correct once it has applied a snapshot. A book
  snapshot carries each level's orders, not just its total, because a
  consumer rebuilding by `(price, order_id)` cannot maintain a level it only
  knows the size of. A venue whose levels are genuinely aggregate publishes
  them as before.
- `on_book_snapshot` replaces the whole feed rather than merging:

  ```rust
  let mut feed = Feed::from_levels(instrument.clone(), snapshot.bids, snapshot.asks)
      .with_curves(snapshot.curves.as_deref())
      .with_max_book_depth_bps(max_book_depth_bps)
      .with_level_updates_seed(level_updates_seed(&instrument));
  self.signal_graph.apply_feed_subscriptions(&mut feed);
  *self.feeds.at_mut(index) = feed;
  ```

- A consumer that starts mid-minute builds a partial book from deltas until
  the next book snapshot replaces it. Until then the book has only orders
  created since it started: too thin (missing resting liquidity), and usually
  too wide (an artificially large bid-ask spread), because the levels nearest
  the touch (best bid and ask) are the ones already resting.

### Joining REST snapshots to incremental depth

When a recorder buffers diffs during a REST request, the first diff that
links the snapshot to the stream establishes continuity. If it arrives
twice, the second copy still refers to the same predecessor. Suppress the
duplicate before checking the next link. Preserve the first bridge even
when its final ID equals the snapshot ID if the venue requires that link.
Use the same rules at startup and when rebuilding after a gap.

Per-market backoff alone cannot enforce a shared REST quota. Budget the
weight of all initial snapshots and retries together, reserve capacity for
other endpoints, and account for other processes sharing the quota. On a
throttle response, defer new requests across the affected markets for
`Retry-After` while continuing to buffer WebSocket updates.

### How each venue seeds

How quickly a feed reaches a complete book, and whether it ever does, depends
on which stream the recorder reads.

| | Venue publishes | Replay | Prod strategy |
| --- | --- | --- | --- |
| **Order-keyed**<br>Kuru (retired), KURU2, Crystal, Databento MBO (`XNAS.DBMBO.*`, `ARCX.DBMBO.*`, `BATS.DBMBO.*`, `XNYS.DBMBO.*`, `EDGX.DBMBO.*`) | Per-order events carrying order ids. Recording derives the book and archives a **snapshot stream, one segment per window, one book snapshot per minute** | Seeds from the **last archived snapshot at or before the replay start**, then applies events after that snapshot's position. The book is complete from the first packet. Fails open if an on-chain snapshot stream is missing for the window: the book then starts empty with no signal that it did | A complete book **within 60 seconds**. Recording publishes a book snapshot at startup, when a market joins, and on every minute boundary; the first one seeds the feed and the live runtime ignores the rest, until a recorder restart starts a new publisher session |
| **Level, incremental**<br>Coinbase, OKX, Lighter, and Bybit before 2026-10-29 | Absolute level replacements — `(side, price, new_size)`, where `0` removes the level. No order ids and no before-quantity. **One snapshot, sent on subscribe only** | No snapshot to seed from, so the book accumulates by attrition and is valid after `LEVEL_UPDATES_TO_SEED` level updates. Replay carries neither a `qty_before` nor a level index, as live does | Valid after the same count. On the fixture feeds that is **under a second**; a quiet market takes longer, and arrives with less depth |
| **Level, diff stream**<br>Binance | Absolute level replacements every 100 ms (`<symbol>@depth@100ms`), sequenced by update id against a REST snapshot. The recorder archives and publishes the snapshot, the diffs that continue it, an empty book after a lost diff, and **an image of its whole book every minute** | Seeds from the **newest archived snapshot within 15 minutes before the start**, then applies the events after it. The book is complete from the first packet | A complete book **within 60 seconds**. The feed waits for a book image rather than seeding from level updates |
| **Level, sequenced OBU**<br>CDC, Gate, KuCoin | Absolute level replacements (`book.<instrument_name>.50` `SNAPSHOT_AND_UPDATE` at 10 ms on CDC; `spot.obu`/`futures.obu` at depth 50 every 20 ms on Gate; UTA `obu` `increment@10ms` at depth 500 on KuCoin), sequenced (`pu`/`u` on CDC, `U`/`u` on Gate, `O`/`C` on KuCoin) against a full subscribe snapshot. The recorder maintains the book, emits an empty book on sequence gaps, and writes **an image of it every minute** | Seeds from the **newest archived snapshot within 15 minutes before the start**, then applies the events after it. The book is complete from the first packet | A complete book **within 60 seconds**. The feed waits for a book image rather than seeding from level updates |
| **Level, merged depths**<br>Bybit | Each of `orderbook.1`, `.50`, `.200` and `.1000`: a snapshot on subscribe, then absolute level replacements every 10, 20, 100 and 200 ms. The recorder merges them (see [Bybit's merged book](venue-book-messages.md#what-a-recorders-listeners-receive)) and archives and publishes the merged book whole when it starts, the level changes each message makes to it, and **an image of it every minute** | Seeds from the **newest archived snapshot within 15 minutes before the start**, then applies the events after it. A recording from before 2026-10-29 seeds only within 15 minutes of a subscribe, and otherwise builds its book as the incremental row | Valid after `LEVEL_UPDATES_TO_SEED` level updates, as the incremental row, since a recording from before 2026-10-29 has no image to wait for. The next image replaces the book, so it is complete **within 60 seconds** |
| **Level, checksummed**<br>Kraken | Absolute level replacements on `book` at depth 1000, each message carrying a CRC32 of the top ten levels a side. Kraken numbers no book message, so that checksum is the only check that none was lost. The recorder keeps the book, archives and publishes only a message its book matches the checksum of, resubscribes for a new snapshot when one does not, and archives **an image of its verified book every minute** | Seeds from the **newest archived snapshot within 15 minutes before the start**, then applies the events after it. The book is complete from the first packet, from the first recording on: the subscribe snapshot covers the minute before the first image | A complete book **within 60 seconds**. The feed waits for an image rather than seeding from level updates |
| **Level, BBO-verified**<br>Polymarket | Full `book` snapshot on subscribe and after trade matches, plus absolute level replacements (`price_change`) carrying the post-change `best_bid`/`best_ask` (no sequence numbers). Same-timestamp multi-frame sweeps are coalesced until the local book's BBO matches the reported BBO; on mismatch the recorder emits an empty book and resubscribes, and writes **an image of its verified book every minute** | Seeds from the **newest archived snapshot within 15 minutes before the start**, then applies the events after it. The book is complete from the first packet | A complete book **within 60 seconds** (or sooner on the next post-match `book` snapshot). The feed waits for an image rather than seeding from level updates |
| **Level, drawn on chain**<br>PENDLE, SLIPSTREAM, UNIV3, UNIV4 | Pool events: swaps, liquidity changes, v4 protocol fee changes, and Pendle implied-rate / `pyIndex` updates. Recording keeps each pool's state, draws its level book from the curve (one level per tick for CLMMs, or a 2-tier implied-APY grid for Pendle PT/YT, replaced by a dimensionless logit grid above 1000% spot implied APY), and archives the events and a **snapshot stream, one segment per window, one pool state per minute** | Seeds from the **last archived snapshot at or before the replay start** and draws the book from it, then applies events after that snapshot's chain position. The book is complete from the first packet | A complete book **within 60 seconds**: the recorder publishes the drawn book at startup and every minute, and the feed waits for it |
| **Level, snapshot stream**<br>Gum, Hyperliquid, PENDLELOB, QFEX, Upbit, Databento (`MBP-1`, `CMBP-1`, `MBP-10`), HelloTrade, Pyth Pro, and Binance's partial stream | A full book on every book image: Gum `orderbook` (up to 100 levels per side on every change), Hyperliquid `l2` (materialized into 20-level `L2Book` images every ~540 ms, with `bbo` top deltas in between; legacy `l2Book` before 2026-12-09), PENDLELOB Socket.IO `order-book` snapshots (full pure limit-order depth every few seconds), QFEX `level2` (top 20 every 500 ms), Upbit `orderbook` (top 30), HelloTrade `orderbook`, Binance `<symbol>@depth<N>@<interval>`, Databento `MBP-1`/`CMBP-1` (top of book) and `MBP-10` (top 10), Pyth Pro's best bid and ask at a nominal size (only on a fresh quote) | Every book image replays as a `BookSnapshot` (on Hyperliquid, `bbo` emits compact level updates once seeded), so the book is complete from the first image with no seeding step | A complete book on the first image (milliseconds on most streams, a few seconds on PENDLELOB) |

**Restarts.** A recorder subscribes when it starts. It exits when its
WebSocket closes and systemd restarts it 5 seconds later, so a dropped
connection also brings a new venue snapshot. On Coinbase, Lighter, and OKX
that is the only time one arrives: a listener that starts between restarts
never sees one and builds its book from level deltas alone.

Over the 45 minutes the simulation fixtures cover (recordings from before
Bybit's recorder merged depths; Binance's from its partial stream), the
incremental and merged-depth rows look like this in practice:

| Feed | Book updates | Of which snapshots |
| --- | ---: | ---: |
| `COINBASE.MONUSD` | 5,676 | 0 |
| `BYBIT.MONUSDT` | 36,277 | 0 |
| `BYBIT.MONUSDTP` | 11,158 | 0 |
| `BINANCE.MONUSDTP` | 5,315 | 5,315 |

Among the rows above, the pure incremental-delta row (Coinbase, OKX, Lighter,
and older Bybit recordings without minute images) settles for a 30-update
seeding proxy rather than a verified full book image (see
[Not yet seeded](feed-validity.md#not-yet-seeded)).

The order-keyed row assumes recording's own book is complete:

- Crystal can walk the chain for a book when the archive
  has none.
- KURU2 cannot: its contracts have no per-order view, so recording rebuilds
  the book from events alone. A fresh KURU2 archive must start at or before
  the markets' deployment (production `START_BLOCK` 113639000), where an empty
  book is the truth; every later run seeds from the archive's newest book
  snapshot. The recorder refuses to start empty anywhere later unless
  `ALLOW_EMPTY_BOOK_START=true`.
- Once per window, on recent blocks, the KURU2 recorder compares its top ten
  levels with the chain's aggregate `getL2Book` and logs any difference,
  which it cannot repair.

## Maintaining a feed

- After seeding, incremental updates maintain the book.
- The feed keeps the book from crossing using whatever evidence the venue
  sends, and the live runtime logs each removal; see
  [Removal of stale orders and levels](market-update-types.md#removal-of-stale-orders-and-levels).
  This limits stale depth but does not recover a missing source event.
- Each envelope carries `publisher_sequence` and `publisher_session_id`. The
  live strategy holds a feed invalid when the sequence skips (see
  [Gapped](feed-validity.md#gapped)); the viewer does not compare them.

## When a book goes wrong

Three things desynchronise a consumer's book from the publisher's:

1. **A dropped message.** Core NATS is at-most-once: a slow consumer, a
   reconnect, or a `nats-server` restart loses messages with no redelivery.
2. **An unparseable envelope.** Counted and skipped (`bad_envelopes` in the
   strategy's status line, a log line in the viewer). The update is lost even
   though it was delivered.
3. **A consumer-side defect.** No transport guarantee helps.

For an order-keyed book, any of these can leave a phantom order resting
forever: the add was applied and the cancel never was.

- **Viewer**: the next book snapshot replaces the feed wholesale, bounding
  the damage to 60 seconds, with no signal that it happened.
- A **live strategy** skips periodic recorder images while it considers the
  feed valid. An undetected error can therefore persist. See
  [Feed Validity](feed-validity.md) for the checks that trigger recovery.

For new incremental level feeds that skip periodic images while valid,
require a nonempty full image after a publisher sequence gap. For example,
if NATS loses a best-bid deletion, later ask updates leave the obsolete bid
in place even after the hold timer expires. Keep the feed invalid so it
accepts the next full image. The recorder may still have a correct book
and a continuous venue sequence, so waiting for a venue reconnect can
leave the consumer wrong indefinitely.

## Not implemented yet

Known gaps, in planned order.

**Late joins on subscribe-only streams.** Coinbase, OKX and Lighter publish
a venue snapshot only when their recorder subscribes. A consumer that joins later never
holds a book it can prove complete, only one that has seen enough level
updates to stand in for it. The fix is either a recorder republishing a
snapshot on a timer (as the order-keyed ones do every minute) or moving those
venues to a stream that is itself a snapshot (as Binance's partial-book depth
stream is). Either would let feed validity mean the same thing on every feed;
neither is worth its overhead yet. Bybit's recorder does republish every
minute, but its feed still seeds from level updates while its recordings from
before 2026-10-29, which carry no image, are replayed.

**A sequence gap does not guarantee a full resync.** A gap in
`publisher_sequence` starts a 10-second hold. Most book feeds can recover
on a subsequent qualifying update without waiting for a full book. A
publisher restart lets the new session's first recorder book snapshot
reseed the feed even if the old book was valid. On level feeds a nonempty
venue snapshot can also reseed it. See [Gapped](feed-validity.md#gapped).

**Durable transport: considered, not chosen.** Sequence gaps measure at zero
today, the live path is latency sensitive, and durability would not address
an unparseable envelope or a consumer defect. Still worthwhile: sizing
subscriber socket buffers and the server's per-connection `max_pending`,
against slow-consumer eviction under burst. Revisit if publisher and consumer
stop sharing a host.

## Reference measurements

Production host, ~130-second samples across every `md.>` subject, as a baseline
for the gaps above (message volume and `publisher_sequence` gap counts come
from separate sampling passes on the same host, so their totals differ).

| Measure | Value |
| --- | --- |
| Subjects | 84 |
| Messages (volume pass) | 119,931 (123 MB, ≈0.95 MB/s) |
| Envelopes checked for `publisher_sequence` (sequence pass) | 135,115 |
| Sequence gaps | 0 |
| Session changes | 0 |
| Subjects emitting `BookSnapshot` | 50 |
| Internal snapshots | 22 markets, 2 each (once per minute) |
| Binance snapshots | up to 10/s per market, ~95% of all snapshot messages |

Dominant update types over the window: `BookDelta` 648,275, `Trade` 38,958,
`BookSnapshot` 10,660, `KuruAddOrder` 3,445, `KuruCancelOrder` 3,434.
