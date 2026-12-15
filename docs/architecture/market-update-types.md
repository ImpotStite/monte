# Market update types

- **Every venue's data becomes `MarketDataPacket`s:** ordered
  `MarketDataUpdate`s for one instrument and timestamp, each a common header
  plus a typed payload (snapshot, level, order, combined trade and order, or
  public trade). The Rust type in
  [market_data.rs](../../crates/feed/src/market_data.rs) and the venue Avro
  schema are the reference.
- **A trade's side is the aggressor's:** a buy consumes asks, a sell consumes
  bids. Coinbase archives keep the maker side (the resting counterparty's
  side), and replay and the live publisher convert it.
- **On-chain fills carry their book change** as one combined trade and order
  update, so a consumer never sees the fill twice.
- **A multi-level batch is applied whole before its one callback,** not one
  callback per level.
- **Every feed removes stale orders and levels from the evidence venues
  send,** since no venue publishes a **crossed** book (`best_bid > best_ask`).
  On order-by-order venues a trade or resting order at P removes orders
  crossing P; on level venues a delta that leaves a level resting removes
  levels crossing it. Comparisons are strict, so a **locked** book
  (`best_bid == best_ask`) is left alone, and each removal is logged as a
  `WARN`.
- **Order-by-order recorders apply the same rule to their book snapshots,**
  so a snapshot never restores an order consumers removed.

For contributors touching venue parsers or feeds. Callback order:
[Packet lifecycle](packet-lifecycle.md). Archive formats:
[Storage and replay specification](../reference/market-data-spec/README.md).

## Contents

- [Packet and update](#packet-and-update)
- [Shared book types](#shared-book-types)
- [Trades](#trades)
- [Source fields](#source-fields)
- [Venue mapping](#venue-mapping)
- [Removal of stale orders and levels](#removal-of-stale-orders-and-levels)
- [Consumer callbacks](#consumer-callbacks)

## Packet and update

- `MarketDataPacket`: ordered updates for one instrument and timestamp.
- `MarketDataUpdate`: a common header plus a typed payload. The header
  carries source provenance when the parser provides it.

```text
MarketDataUpdatePayload
  Snapshot
    BookSnapshot
  Level
    BookUpdate
    MultiLevelBookUpdate
  Order
    Add: Kuru or generic OrderBookUpdate (Crystal, KURU2, and Databento MBO use generic)
    Change: generic OrderBookUpdate (Crystal, KURU2, and Databento MBO use generic)
    Cancel: Kuru or generic OrderBookUpdate (Crystal, KURU2, and Databento MBO use generic)
  TradeOrder
    Kuru
    Kuru2
    Crystal
  PublicTrade
    TradeUpdate
  AccountTrade
    TradeUpdate
  OrderLifecycle
    no variants yet
```

`OrderLifecycle` is an empty enum: archived venue lifecycle events are not all
exposed to the Engine.

## Shared book types

| Type | Meaning |
| --- | --- |
| `BookSnapshot` | Replace the book with the supplied levels and orders. |
| `BookUpdate` | Set the aggregate quantity at one side and price. No order-level fields. |
| `MultiLevelBookUpdate` | Apply a batch of aggregate level changes. |
| `OrderBookUpdate` | Change one order and the affected aggregate level. Adds an order ID and remaining order quantity; can include the previous order location and queue sequence. |

The engine applies every level in a batch before the batch callback: one
multi-level source update produces one callback, not one per level.

## Trades

- `TradeUpdate.side` is the aggressor side: a buy consumes asks, a sell
  consumes bids.
- Coinbase archives keep the venue's maker side; the replay normalizer and the
  live publisher convert it to aggressor side.
- HelloTrade and unknown-side Databento records need direction inference; see
  [Live recording setup](../operations/recorder-setup/README.md).
- A `TradeOrderUpdate` carries both a book change and a trade. Kuru, KURU2,
  and Crystal use typed variants, so consumers can read the
  shared book or trade view without duplicating the event.

## Source fields

- The header records source venue and event type, and can carry receive time,
  writer sequence, source sequence, and message ID.
- Typed venue payloads keep more where implemented: raw prices and sizes,
  owner IDs, chain attributes.
- Do not infer a field from a proposed class hierarchy. The references are the
  Rust type and the venue Avro schema; see
  [Storage and replay specification](../reference/market-data-spec/README.md).

## Venue mapping

| Source | Engine behavior |
| --- | --- |
| Aggregate book snapshot | Replace the supplied book. |
| Aggregate level batch | Apply all changes, then dispatch one batch callback. |
| Hyperliquid BBO | Correct the top of the current aggregate book; live and replay both receive the corrected book as a snapshot. |
| Kuru creation or cancellation | Apply a typed order update. |
| Kuru trade | Apply a combined order and trade update. |
| Crystal `OrdersUpdated` entry | Apply an order place, cancel, or decrease. |
| Crystal `Fill` | Apply a combined order and trade update. |
| UNIV3, UNIV4, or SLIPSTREAM `Swap` | Apply a public trade, then a level batch of the levels the swap moved. Each level carries the curve range it covers. |
| UNIV4 `ModifyLiquidity` or `ProtocolFeeUpdated`, UNIV3 or SLIPSTREAM `Mint` or `Burn` | Apply a level batch of the levels it moved. |
| PENDLE `Swap` | Apply a public trade on the attributed instrument (`PT` or `YT`, never both), then a level batch of the redrawn levels on both instruments. |
| PENDLE `Mint`, `Burn`, `UpdateImpliedRate`, or `NewInterestIndex` | Apply a level batch of the redrawn levels. |
| KURU2 live or non-live book record | Apply an order place or removal. |
| KURU2 active trade record | Apply a combined order and trade update. |
| KURU2 passive trade record | Apply a public trade only. |
| KURU2 `PassiveBandUpdated` | Apply an order place, change, or removal on a synthetic passive order. |

Venue notes:

- **Kuru** is retired: its recorder no longer runs, so the `Kuru` payload
  variants appear only when replaying archived segments. KURU2 replaced it.
- **Crystal** decodes order-by-order events from `OrdersUpdated` and `Fill`
  logs (each carries the maker order id) and seeds replay from per-order
  snapshots built by walking the contract's FIFO order queues. The aggregate
  `Trade` log is dropped in favor of per-`Fill` trades.
- **KURU2** decodes packed `BookUpdatesPacked` and `TradesPacked` records and
  `PassiveBandUpdated` logs.
  - An active trade record carries the maker order's remaining size, so it
    reduces that order; a zero remainder removes the whole order, dust
    (sub-minimum leftover size) included. Its `TradeOrderUpdate::Kuru2` also
    carries the trade id, maker and taker account ids, and the maker fee.
  - Passive-band depth (KURU2's built-in on-chain AMM liquidity alongside the
    order book) is one synthetic order per band and side,
    `passive-bid-<lowPrice>` and `passive-ask-<lowPrice>`, recomputed from
    each band update, so a passive fill only prints the trade.
  - `minSizeAfterBlock` stale-size caps are not modelled.

## Removal of stale orders and levels

No venue publishes a **crossed** book (`best_bid > best_ask`; by contrast, a
**locked** book has `best_bid == best_ask` and is left alone by the strict
comparisons below), so anything resting through the other side is something a
consumer missed the removal of. On an order-by-order venue a
missed cancel would otherwise persist forever: the venue never resends its
book, and the recorder's minute book snapshots come from its own state. Both
venue kinds repair this from the evidence they send: order-by-order venues
from trades and resting orders, level venues from their own level deltas.

The repair leaves the book slightly wrong in the meantime. It does not
recover the missing event or prove an archive complete, and a stale order can
linger until a later trade or resting order crosses its price. In practice
that is minor: the book heals on that update, and the missed order could not
have traded at the observed prices anyway. Raw archived events and existing
book snapshots and statistics do not change.

### From orders and trades, on order-by-order venues

On Kuru, KURU2, Crystal, and Databento MBO (`XNAS.DBMBO.*`, `ARCX.DBMBO.*`, `BATS.DBMBO.*`, `XNYS.DBMBO.*`, `EDGX.DBMBO.*`), a trade or
a resting order proves no order crossing its price is still on the book, since
the venue would have matched it. Every consumer's feed removes those orders as
it applies the update (`Feed::remove_stale_orders`, called from
`MarketDataEngine`), so signal sampling, simulation, and live trading remove
the same orders:

| Update at price P | Remove |
| --- | --- |
| Trade (either side) | Bids above P and asks below P |
| An ask left resting (placed, moved, resized, or partly filled) | Bids above P |
| A bid left resting | Asks below P |

- Example: a trade or new ask at 100 removes bids at 101 and 102 and keeps
  bids at 100 and below; a trade or new bid at 100 removes asks at 98 and 99
  and keeps asks at 100 and above.
- Every order at each affected price goes.
- For a fill carrying its maker's book change, P is the maker's resting price,
  not the print (the reported trade execution price), so a fill whose print
  differs from the resting price does not remove the maker's own order. A bare
  trade has only its print.
- Comparisons are strict: orders at P stay, and a locked book is left alone.
- A cancel or a full fill leaves nothing resting and removes nothing.
- A fill's trade price is applied with the maker's book change, so the book
  cycle for the fill already shows the repaired book. A trade without a book
  change (a KURU2 passive fill, or a fill on an order the recorder does not
  know) that removes stale orders is followed by a synthetic book cycle
  carrying the removal. A synthetic book cycle only ever follows a trade that
  changed the book.
- The exchange simulator keeps its own book for queue positions and applies
  the same rule, so a stale order cannot reject a simulated post-only order (a
  maker-only limit order rejected if it would cross the opposite side) or take
  a fill after the feed dropped it.

No update is published for a removal; each consumer works it out from the
same updates. The live runtime prints each removal and writes it to the
strategy log as a `WARN` line, which the viewer's log pane shows (and "Errors
only" keeps):

```text
feed KURU2.MONUSDC removed 1 stale bid (20 at 0.0215) crossed by a trade at 0.0213
```

### From level deltas, on level venues

A level venue (Binance, Bitget, Bybit, CDC, Coinbase, Gate, Kraken, KuCoin,
Lighter, OKX, PENDLE, Polymarket, Upbit, non-MBO Databento, Hyperliquid,
HelloTrade, SLIPSTREAM, UNIV3, UNIV4) sends an absolute
quantity per price and never a crossing book, so a delta that leaves a level
resting proves the other side does not rest through it:

| Delta leaving a level resting at price P | Remove |
| --- | --- |
| An ask | Bid levels above P |
| A bid | Ask levels below P |

- Comparisons are strict, so a locked book is left alone; a delta that leaves
  its level empty proves nothing.
- Whole levels go, not orders, since an aggregate level names none.
- **A batch is judged as a whole.** A batch is one venue message, and the
  venue's book does not cross, so a batch that raises a bid through an ask
  carries that ask's removal too. The batch is applied in full and only then
  judged, so the rule only catches what the batch cannot explain (a level
  whose removal never arrived). This makes the result independent of the
  order the venue listed changes in, and keeps a routine market move from
  being reported as a missed removal. Whether a level rests is read back from
  the book, since a later delta in the batch may have emptied a level an
  earlier one filled.
- **A stale level never removes a fresh one.** Evidence only comes from levels
  the batch itself rests, so what goes is the level the move left behind.
- **Exception: a batch whose own levels cross** (no venue sends one; it says
  both sides at once). Removing on it would take the levels the batch just
  rested, nearest the touch (best bid and ask), where a strategy prices, and
  leave a book that no longer crosses, so the
  [crossed-book hold](feed-validity.md#crossed) would not catch it. Such a
  batch is applied and left crossed, so the hold does catch it.
- A trade on a level venue proves nothing about which side is stale, and a
  book a snapshot seeds crossed is left to the crossed-book hold. (Separately,
  on venues whose trades lead the book, a trade clears the levels it printed
  through; see
  [Adjusting Books for Trades](../concepts/market-data.md#adjusting-books-for-trades).)

`Feed::apply_book_update_uncrossed` and
`Feed::apply_multi_level_book_update_uncrossed` apply the rule from the same
`CrossingEvidence` the order rule uses, and log the same way, naming levels:

```text
feed COINBASE.BTCUSD removed 1 stale bid level (0.026 at 81453.3) crossed by an ask resting at 81440.69
```

This is what repairs a level book that missed a removal. Without it the book
stays crossed until the venue touches that price again, which for a level it
only ever removes is never: Coinbase sends no periodic snapshot, so the
crossed-book hold would hold the feed invalid indefinitely.

### In recorders

Every order-by-order recorder applies the same rule to the book it snapshots
and checkpoints, so a book snapshot does not restore an order its consumers
removed.

- Each recorder's book implements `OrderKeyedBook`
  (`crates/feed/src/stale_orders.rs`) and removes the orders an event's
  own updates prove stale, using `MarketDataUpdate::crossing_evidence`, the
  helper the engine uses too.
- It does this while catching up as well as recording, so a book rebuilt on
  restart matches. Each removal is logged:

  ```text
  KURU2.MONUSDC: removed 1 stale order crossed by a trade at 0.0213
  ```

- Kuru takes its evidence from each decoded event before applying it; KURU2
  and Crystal remove inside the book that replay shares.
- A KURU2 passive band is not removed: one on-chain band state gives its
  depth on both sides and each band update replaces it whole, so a consumer's
  feed may drop that depth until the band's next update restores it.

`tests/test_kuru_stale_orders_signal_sampling.py` covers the known Kuru
regression.

## Consumer callbacks

- Callback order: [Packet lifecycle](packet-lifecycle.md).
- Synthetic book callbacks from the leading-trade correction have no source
  update; check `is_synthetic` before reading the optional source payload.
