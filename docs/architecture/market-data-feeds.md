# Market data feeds

- **The recorder holds the authoritative book; each consumer rebuilds its
  own** from the same messages with the same `MarketDataEngine`. Nothing
  downstream of the Engine maintains a book.
- **An order-keyed book is correct only after a snapshot.** An order resting
  before the consumer connected is never described, so its later cancel is a
  no-op. A level book overwrites the quantity at each price and has no order
  identity.
- **Most feeds have a complete book quickly.** Replay starts from an archived
  snapshot, and a live feed gets one within 60 seconds. Venues that send a
  snapshot only on subscribe are the exception: their feeds count as ready after
  30 level updates, but are never proven complete. See
  [How each venue seeds](#how-each-venue-seeds).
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
| Order keyed | The [order-by-order venues](venue-book-messages.md#when-a-whole-book-arrives), and [Kuru](../venues/market-data/kuru.md) (retired; its archive still replays) | `set_order_quantity(price, order_id, qty)` |
| Level | Every other venue, including pools drawn as levels | `set_level_quantity(price, qty)` |

- **Order keyed**: each resting order is tracked, so a level holds a list of
  orders. An update names its order; a removal sets that order's quantity to
  zero.
- **Level**: the venue sends the total quantity now resting at a price, and the
  consumer overwrites what it held. No order identity.

`SourceExchange::is_order_by_order` in `crates/feed/src/source_exchange.rs` says
which model a venue uses.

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

A feed is **seeded** once it has a starting book. Until then a strategy does not
trade on it. How soon that happens depends on when the venue's book images
arrive. Find the venue's group in
[When a whole book arrives](venue-book-messages.md#when-a-whole-book-arrives),
then read its row here:

| A book image arrives | Replay starts from | A live feed is complete |
| --- | --- | --- |
| **With every book message** | An archived image | On the first image: usually in under a second, or a few seconds on a slow feed |
| **Every minute** | The newest archived image in the 15 minutes before the start | Within 60 seconds |
| **Every minute, order by order** | The newest archived snapshot at or before the start | Within 60 seconds |
| **Every minute, drawn from a pool** | The newest archived pool state at or before the start, drawn as a book | Within 60 seconds |
| **Only when the recorder subscribes** | Nothing. The feed counts as seeded after 30 level updates (`LEVEL_UPDATES_TO_SEED`) | Never proven. It counts as seeded after the same 30 updates |

After the starting book, replay and live both apply the updates that follow it.

For example, a replay of a Binance market from 12:00:30 starts from the image
archived at 12:00:00 and applies 30 seconds of updates, so its first book is
complete. The same replay on Coinbase has no image to start from. Over 45
minutes of one recording, `COINBASE.MONUSD` had 5,676 book updates and no
snapshot. Its feed is ready after 30 of them, but levels that have not changed
yet are missing; see [Not yet seeded](feed-validity.md#not-yet-seeded).

[Bybit](../venues/market-data/bybit.md#gaps-and-validity) is an exception. It
sends an image every minute, but a live feed counts as seeded after 30 level
updates rather than waiting for one. Its recordings from before 2026-10-29 have
no minute images.

**When replay finds no snapshot:**

| Book | What happens |
| --- | --- |
| Drawn from a pool | Replay fails with an error once there is an event to apply |
| Order by order | Loading does not fail, but the feed starts empty and stays unseeded. Databento `MBO` instead uses the first snapshot after the start, if there is one |
| Levels | The feed waits for the next image, or for 30 level updates on venues that seed that way |

A strategy simulation whose feed never seeds fails instead of reporting a flat
result.

**After a lost connection,** the recorder subscribes again, which brings a new
venue snapshot. Some recorders
[reconnect in process](../operations/recorder-setup/README.md#reconnects). The
others exit, and systemd restarts them 5 seconds later (65 for Lighter). On a venue that sends a
snapshot only on subscribe, a new one arrives only then, or when the recorder
resubscribes because it detected missing messages.

**The recorder's own book must be complete too.** Most recorders can read a
starting book from the venue or the chain. [KURU2](../venues/market-data/kuru2.md#seeding)
cannot, so its first recording has to start when the market was deployed.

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

**Late joins on subscribe-only streams.** Some venues send a snapshot only when
the recorder subscribes (the last row of
[How each venue seeds](#how-each-venue-seeds)). A consumer that joins later never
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
