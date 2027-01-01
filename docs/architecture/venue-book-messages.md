# Venue Book Messages

When you connect to a market partway through the day, how soon do you have its
whole order book? It depends on what the venue sends. This page explains the
kinds of message a recorder publishes, when a listener gets a complete book, and
how deep that book is. It is for anyone adding a venue, changing a recorder, or
debugging a feed.

Read [Market Data](../concepts/market-data.md) first for how the Engine uses
these messages. Each venue's channels, message rates, and quirks are on
[its own page](../venues/market-data/README.md).

**Terms used on this page** (see also the
[Trading & Market-Making Primer](../trading-primer.md#7-quant-jargon-cheat-sheet)):
a **maker** rests a limit order on the book, and the **aggressor (taker)**
trades against it. **The midpoint** is halfway between the best bid and ask.
**bps** (basis points) are `0.01%`.

## Contents

- [What a recorder's listeners receive](#what-a-recorders-listeners-receive)
  - [When a whole book arrives](#when-a-whole-book-arrives)
  - [Trades](#trades)
- [How far a book reaches](#how-far-a-book-reaches)

## What a recorder's listeners receive

A recorder publishes on `md.<exchange>.<instrument>.<channel>`: one envelope
per message it takes from a venue, or per finalized block on chain. Every book
message is one of:

- **Book image.** Every level the subscription carries. A listener replaces
  whatever book it held.
- **Level delta.** One price level's new absolute quantity; `0` removes it.
  No before-quantity, so it only means something against a book the listener
  already holds.
- **Order update.** One resting order placed, changed, or removed. Only
  order-by-order venues send these.

### When a whole book arrives

A listener that joins late holds only part of the book until an image arrives.
For example, say 5 units rest at $100 before you connect. If the venue sends
only level deltas, you don't see them until that level next changes.

| A book image arrives | What a late listener does | Venues |
| --- | --- | --- |
| **With every book message** | Has the venue's image from the first one | [Databento](../venues/market-data/databento.md), [Gum](../venues/market-data/gum.md), [HelloTrade](../venues/market-data/hellotrade.md), [Hyperliquid](../venues/market-data/hyperliquid.md), [Ondo](../venues/market-data/ondo.md), [Pendle LOB](../venues/market-data/pendle-lob.md), [Phoenix](../venues/market-data/phoenix.md), [Pyth Pro](../venues/market-data/pyth.md), [QFEX](../venues/market-data/qfex.md), [Upbit](../venues/market-data/upbit.md) |
| **Every minute**, and on start | Waits up to 60 seconds for the image | [Arcus](../venues/market-data/arcus.md), [Aster](../venues/market-data/aster.md), [Based](../venues/market-data/based.md), [Binance](../venues/market-data/binance.md), [Bitget](../venues/market-data/bitget.md), [BULK](../venues/market-data/bulk.md), [Bullet](../venues/market-data/bullet.md), [Bybit](../venues/market-data/bybit.md), [CDC](../venues/market-data/cdc.md), [EdgeX](../venues/market-data/edgex.md), [Extended](../venues/market-data/extended.md), [Gate](../venues/market-data/gate.md), [Kalshi](../venues/market-data/kalshi.md), [Kraken](../venues/market-data/kraken.md), [Kraken Futures](../venues/market-data/kraken-futures.md), [KuCoin](../venues/market-data/kucoin.md), [Polymarket](../venues/market-data/polymarket.md), [Travix](../venues/market-data/travix.md) |
| **Every minute, order by order** | Waits up to 60 seconds for an image that lists each order | [Aftermath Perps](../venues/market-data/aftermath-perps.md), [Crystal](../venues/market-data/crystal.md), [KURU2](../venues/market-data/kuru2.md), and Databento `MBO` |
| **Every minute, drawn from a pool** | Waits up to 60 seconds for levels computed from the pool's liquidity curve | [PENDLE](../venues/market-data/pendle.md), [SLIPSTREAM](../venues/market-data/slipstream.md), [UNIV3](../venues/market-data/univ3.md), [UNIV4](../venues/market-data/univ4.md) |
| **Only when the recorder subscribes** | Builds the book from level deltas, and never knows it is complete | [ATLAS](../venues/market-data/atlas.md), [Coinbase](../venues/market-data/coinbase.md), [Lighter](../venues/market-data/lighter.md), [OKX](../venues/market-data/okx.md) |

Some venues do not fit their row exactly:

| Venue | Exception |
| --- | --- |
| [Binance](../venues/market-data/binance.md) | In the optional `partial` mode, every message is a 20-level image |
| [Bullet](../venues/market-data/bullet.md) | The venue also sends images, about every 8 seconds while the book is changing |
| [Bybit](../venues/market-data/bybit.md) | A late listener starts from level deltas and does not wait for the image, because recordings from before 2026-10-29 have none |
| [Hyperliquid](../venues/market-data/hyperliquid.md) | Level deltas for the best bid and ask arrive between images |
| [Polymarket](../venues/market-data/polymarket.md) | An image also arrives after each trade match |

An image is only as deep as the subscription, so it is not always the venue's
whole book; see [How far a book reaches](#how-far-a-book-reaches). For how a
feed starts in replay and live, see
[How each venue seeds](market-data-feeds.md#how-each-venue-seeds).

### Trades

On chain, a fill and the book change it causes arrive together. Everywhere else
trades are separate messages, and can arrive before or after the book update
that shows them; see
[Adjusting Books for Trades](../concepts/market-data.md#adjusting-books-for-trades).

Two rules apply to every venue whose book is a list of price levels:

- **`side` is the aggressor's side.** Trade Signals use it to measure whether
  buyers or sellers are pushing the market, so a flipped side inverts them.
- **Only trades with a positive price and size count**
  (`level_events::is_print`). Venues also report positions they closed
  themselves, such as deleveraging, sometimes at a zero price. Recorders
  archive most of these, and live and replay both drop them.

Venues that need extra handling:

| Venue | Exception |
| --- | --- |
| [Binance](../venues/market-data/binance.md) | Futures trades carry a type. Those not matched on the public book are dropped even with a price |
| [Coinbase](../venues/market-data/coinbase.md) | Reports the maker's side, so the parser flips it |
| [Databento](../venues/market-data/databento.md) | Some trades have no side, so it is inferred from the best bid and ask |
| [HelloTrade](../venues/market-data/hellotrade.md) | Trades have no side, so it is inferred. A negative quantity cancels an earlier trade |
| [Kraken](../venues/market-data/kraken.md) | A trade's price is its average price |
| [Pendle LOB](../venues/market-data/pendle-lob.md) | Trades come from on-chain fills, and only when they are enabled |
| [Pyth Pro](../venues/market-data/pyth.md) | Sends no trades |

Some venues also have trades against orders that only retail traders can take.
See [RPI trades](../checklists/new-market-data-source.md#rpi-trades).

## How far a book reaches

A Signal that prices a large order needs a book deep enough to fill it. The
venue sets the number of levels, but how far they reach from the midpoint
depends on the market: 400 OKX levels cover about 7 bps on the BTC swap and more
than 2,000 on MON.

Levels on each side, and the distance of the farthest one from the midpoint:

| Venue | BTC | ETH | MON | Measured |
| --- | --- | --- | --- | --- |
| [Binance perp](../venues/market-data/binance.md#book) | 5,900 to 9,900; the 1,000th about 16 bps; bids reach near zero | 4,900 to 8,700; the 1,000th about 47 bps; bids reach near zero | 660 bids and 1,000 asks; bids reach near zero | 2026-10-28 |
| [Binance spot](../venues/market-data/binance.md#book) | 1,100 to 1,800; the 1,000th about 25 to 130 bps; bids reach about 4,500 bps | 1,100 to 2,000; the 1,000th about 80 to 140 bps; bids reach about 4,500 bps | Not recorded | 2026-10-28 |
| [Bybit perp](../venues/market-data/bybit.md#book) | 1,000, about 25 bps | 1,000, about 60 bps | 572 bids and 1,000 asks; bids reach about 8,800 bps | 2026-10-29 |
| [Bybit spot](../venues/market-data/bybit.md#book) | 1,000, about 75 to 90 bps | 1,000, about 105 to 145 bps | 321 bids and 1,000 asks; bids reach about 9,900 bps | 2026-10-29 |
| [Coinbase](../venues/market-data/coinbase.md#book) | about 20,500; bids reach near zero | 6,500 bids and 13,100 asks; bids reach near zero | 450 bids and 800 asks; bids reach about 7,700 bps | 2026-10-24 |
| [Hyperliquid perp](../venues/market-data/hyperliquid.md#book) | 20, about 2 bps | 20, about 8 bps | 20, about 15 to 19 bps | 2026-10-24 |
| [Kraken](../venues/market-data/kraken.md#book) | 1,000, about 330 bps on the bid and 900 on the ask | 1,000, about 1,500 bps on the bid and 2,050 on the ask | Not recorded | 2026-11-11 |
| [Lighter perp](../venues/market-data/lighter.md#book) | 385 or more, 1,200 bps or more | 290 or more, 500 bps or more | 22 or more, 460 bps or more | 2026-10-24 |
| [OKX swap](../venues/market-data/okx.md#book) | 400, about 7 bps | 400, about 17 bps | 400, about 2,100 to 2,800 bps | 2026-10-24 |
| [OKX spot](../venues/market-data/okx.md#book) | 400, about 16 to 21 bps | 400, about 32 to 37 bps | 340 to 400, about 4,500 to 9,500 bps | 2026-10-24 |

- **These are samples from one day,** not limits. The linked page has more on
  each venue's book.
- **Binance and Lighter figures are lower bounds.** Those books include levels
  the recorder only sees once they change.
- **Kraken was measured at 1,000 levels.** The recorder now subscribes to 500
  by default.

The Engine keeps less than this on deep books: by default, only levels within
200 bps of the midpoint. See
[How Much Book The Engine Keeps](../concepts/market-data.md#how-much-book-the-engine-keeps).
