# Venue Book Messages

What each venue's recorder receives and publishes, venue by venue: channels,
book message kinds, how often a full book image arrives, message rates, and
how deep each book reaches. For anyone adding a venue, changing a recorder,
or debugging a feed. Read [Market Data](../concepts/market-data.md) first for
the two feed models and the corrections the Engine applies.

**Terms used on this page** (see also the
[Trading & Market-Making Primer](../trading-primer.md#7-quant-jargon-cheat-sheet)):
a **maker** rests a limit order on the book while the **aggressor (taker)**
crosses the spread to hit it; **the touch** is the best bid and ask (BBO);
**bps** (basis points) are `0.01%` (`1e-4`); a **CLOB** is a Central Limit
Order Book; **MBO / MBP** are Market-By-Order (individual orders) vs.
Market-By-Price (aggregated price levels); and OKX calls perpetual contracts
**swaps**.

## Contents

- [What a recorder's listeners receive](#what-a-recorders-listeners-receive)
  - [Trades](#trades)
  - [Bybit's merged book](#bybits-merged-book)
  - [On-chain venues](#on-chain-venues)
- [How far a book reaches](#how-far-a-book-reaches)
- [Public venue documentation](#public-venue-documentation)

## What a recorder's listeners receive

A recorder publishes on `md.<exchange>.<instrument>.<channel>`: one envelope
per message it takes from a venue, or per finalized block on chain. Every book
message is one of:

- **Book image.** Every level the subscription carries (the venue's whole
  book on some venues, its top few on others, and on Binance every level the
  recorder holds). A listener replaces whatever book it held.
- **Level delta.** One price level's new absolute quantity; `0` removes it.
  No before-quantity, so it only means something against a book the listener
  already holds.
- **Order update.** One resting order placed, changed, or removed. On-chain
  order-by-order venues and Databento MBO (`XNAS.DBMBO.*`, `ARCX.DBMBO.*`, `BATS.DBMBO.*`, `XNYS.DBMBO.*`, `EDGX.DBMBO.*`).

Trades are separate messages, except on chain, where a fill arrives combined
with the order change it causes.

The centralized venues differ mainly in whether a listener that joins late
ever gets a book image. The table groups them that way: a venue snapshot in
every book message, an image every minute, or a venue snapshot on subscribe
only. An image is only as deep as the subscription (whole book on Coinbase
and Lighter, 1,000 levels a side on Kraken, top 20 on Hyperliquid), so "every
message" does not mean "whole book"; see
[How far a book reaches](#how-far-a-book-reaches).

| Venue | Venue channels | Book messages | Book image sent | Book msgs/s | Trades/msg |
| --- | --- | --- | --- | --- | --- |
| HelloTrade | `orderbook` and `trades` | A venue snapshot of about 10 levels a side, every time | Every book message | About 0.2 on BTC | One |
| Binance | `<symbol>@depth@100ms` and `<symbol>@trade`, with a REST depth snapshot (`<symbol>@depth20@100ms` with `book_stream: partial`, and before the diff stream) | Level deltas against the REST snapshot; the recorder adds an image of its whole book every minute (the partial stream: a venue snapshot of the top 20 levels a side, every time) | On start, after a lost diff, and every minute (partial: every book message) | At most 10; about 9 on ETH perp, 3 on MON perp, measured on the partial stream | One |
| Bybit | `orderbook.<depth>.<symbol>` at depths 1, 50, 200 and 1000, and `publicTrade.<symbol>` | Each depth: one venue snapshot, then level deltas. The recorder merges the depths into one book and records the level changes to it, plus an image of it every minute. Before 2026-10-29: `orderbook.50` alone | On start, when a depth deeper than 1 restarts, and every minute (before 2026-10-29: on subscribe only) | About 65 merged changes on BTC perp, 50 on ETH perp, 12 on MON perp | Several |
| Coinbase | `level2` and `heartbeats` (Advanced Trade), `matches` and `heartbeat` (Exchange; legacy `market_trades`) | One venue snapshot of the whole book, then level deltas. The venue guarantees delivery of book updates | On subscribe only | About 15 on ETH, 4 on MON | One (legacy `market_trades`: several, batched on a short interval) |
| Gate | `spot.obu` / `futures.obu` (`ob.<PAIR>.50`) and `trades` | One 50-level venue snapshot on subscribe, then `U`/`u`-sequenced level deltas every ~20 ms; the recorder keeps the book and adds an image every minute | On subscribe and every minute | Up to 50 | Several |
| Hyperliquid | `l2`, `bbo`, and `trades` (`l2Book` before 2026-12-09) | Initial 20-level venue snapshot then ~540 ms diffs, materialized by the recorder into full `L2Book` images; once seeded, each `bbo` emits compact level deltas for the top | Every `L2Book` (~540 ms; ~5.4 s before 2026-12-09) | About 4 on ETH, 2 on MON | Several |
| Kraken | `book` at depth 1000 and `trade` | One venue snapshot of the book at that depth, then level changes, one or two levels a message. Every book message carries a CRC32 of the top ten levels a side; the recorder verifies its book against it and adds an image of that book every minute | On subscribe and every minute | About 123 on BTC, 112 on ETH, 4 on USDC | Several on BTC, where a third of the messages carry more than one, up to 17; usually one on ETH and USDC |
| KuCoin | UTA `obu` (`increment@10ms`) and `trade` | One 500-level venue snapshot on subscribe, then `O`/`C`-sequenced level updates every 10 ms; the recorder keeps the book and adds an image every minute | On subscribe and every minute | Up to 500 | Several |
| Lighter | `order_book/{market_index}` and `trade/{market_index}` | One venue snapshot of the book, not capped by the subscription, then level deltas | On subscribe only | About 15 on ETH, 1 on MON | Several, with liquidations in the same message |
| OKX | `books`, `bbo-tbt`, and `trades` (or VIP `books50-l2-tbt` / `books-l2-tbt` + `trades`) | One venue snapshot of 400 levels a side, then 100 ms level deltas with 10 ms `bbo-tbt` arbitrated over the touch (or 10 ms incremental depth on VIP channels), verified by `prevSeqId`. Before 2026-07-04 the recorder used `books5`: a venue snapshot of 5 levels a side every time | On subscribe and after a `prevSeqId` gap resubscribe | About 10 on ETH swap, 3 on MON swap (pre-`bbo-tbt`) | Several |
| PENDLELOB | Socket.IO `/pendle-v2` room `market:<chain>-<addr>:order-book:precision-<p>`, plus optional on-chain `PendleLimitRouter` `OrderFilledV2` logs | Full pure limit-order (`includeAmm = false`) snapshot normalized into paired `PT` and `YT` books in `accountingAsset` | Every book message | About 0.2 per market (~5 s snapshot cadence) | One per on-chain `OrderFilledV2` log when fills are enabled (Socket.IO sends book snapshots only) |
| Polymarket | CLOB `market` channel (`book`, `price_change`, `last_trade_price`) | Full venue `book` snapshot on subscribe and after trade matches, plus absolute level changes (`price_change`) verified against reported `best_bid`/`best_ask` (coalescing same-timestamp multi-frame sweeps); the recorder adds an image of its book every minute | On subscribe, after matches, and every minute | About 400–660 on active 5m crypto markets | One |
| Upbit | `orderbook` and `trade` | A venue snapshot of the top 30 levels a side, every time | Every book message | About 10 | One |
| Databento | `MBP-1` (EQUS.MINI, IEXG.TOPS), `CMBP-1` (XNAS.BASIC), `MBP-10` (XNAS.ITCH, ARCX.PILLAR, BATS.PITCH, XNYS.PILLAR, EDGX.PITCH) + `Trades`; or `MBO` (XNAS.ITCH, ARCX.PILLAR, BATS.PITCH, XNYS.PILLAR, EDGX.PITCH) | A venue snapshot of the top 1 or 10 levels every time (`MBP-1`/`CMBP-1`/`MBP-10`), or order-by-order updates with minute recorder book snapshots (`MBO`) | Every book message (`MBO`: on start and every minute) | Not measured | One |
| Pyth Pro | `stream`, one channel (`fixed_rate@200ms` by default) | One aggregate quote per feed per tick: best bid, best ask and price, with no sizes; a tick whose price was not regenerated carries the last one forward | Every fresh quote (top of book only, at a nominal size) | 5 at `fixed_rate@200ms` | None: Pyth sends no trades |

Rates are from 2026-10-24 recordings, except Bybit's (its merged recorder on
2026-10-29) and Kraken's (2026-11-11). A recorder restart also
resubscribes, which brings a new venue snapshot; see
[How each venue seeds](market-data-feeds.md#how-each-venue-seeds).

### Trades

Details the table has no room for:

- Coinbase's trade `side` is the maker side, not the aggressor's; replay
  inverts it (`coinbase::TRADE_SIDE`). Getting this right matters because
  trade-flow Signals rely on aggressor direction to measure whether buyers or
  sellers are pushing the market; flipping maker and aggressor inverts every
  such Signal.
- Kraken documents a trade's price as the average price of the trade, and one
  message may batch trades from different taker orders. The recorder archives
  one row per trade, keyed by Kraken's trade id.
- Not every trade a venue sends printed on its order book. Liquidation
  backstops (`INSURANCE_FUND`) and auto-deleveraging (`ADL` / deleveraging)
  are venue-forced position closures matched off-book rather than market-taker
  orders consuming resting liquidity, so feeding them into Signals or book
  updates distorts price and flow estimates. Binance's USD-M trade stream sends
  about 8 trades a minute per symbol with trade type `X: NA` and zero price and
  size; Lighter sends deleveraging records at a zero price. Recorders archive
  every trade; the normalizer drops the ones that did not print, so replay and
  the live stream agree. Two rules:
  - Any trade without a positive price and size, on every level venue
    (`level_events::is_print`), since a signal would take its price as real.
  - A Binance trade whose archived `tradeType` is not `MARKET`
    (`level_events::is_book_trade_type`), which catches `INSURANCE_FUND` and
    `ADL` trades that do carry a price. Recordings from before 2026-10-26
    hold no trade type, so only the first rule applies to them.

  [Binance Market Data](../venues/market-data/binance.md) lists every Binance field
  and what the recorder does with it.
- On Binance, Bybit, HelloTrade, Kraken, Lighter, and OKX, a trade often
  reaches replay in the same packet as, or just before, the book update it
  causes, so the feed applies the trade to its own book; see
  [Adjusting Books for Trades](../concepts/market-data.md#adjusting-books-for-trades).

### Bybit's merged book

- Bybit sends its book at fixed depths, each on its own cadence: 1 level
  every 10 ms, 50 every 20 ms, 200 every 100 ms, 1000 every 200 ms.
- The recorder subscribes to all four, keeps each depth's book as sent, and
  takes each price from the most recently generated book, by Bybit's `seq`,
  that reaches it (`bybit::merged_book`). Deep levels change five times a
  second; the top of the book every 10 to 20 ms.
- No depth shows Bybit's Retail Price Improvement (RPI) orders, which fill
  only against retail orders from Bybit's own interface. The recorder leaves
  out the separate `orderbook.rpi` stream: RPI is up to half the size at the
  best price on BTC and ETH spot and most of it on MON, but not liquidity an
  API order can take.

### On-chain venues

On-chain venues send order updates, plus a book snapshot the recorder builds
itself (source event type `OrderBookSnapshot`, holding each order) when it
starts, when a market joins, and on every UTC minute:

| Venue | Chain events decoded | Book messages |
| --- | --- | --- |
| KURU2 | `BookUpdatesPacked`, `TradesPacked`, and `PassiveBandUpdated` logs | Order updates for orders placed and removed, maker fills as combined trade and order updates, and each passive liquidity band (KURU2's built-in on-chain AMM liquidity range alongside the order book) as a bid at its low price and an ask a fixed spread above it. The contract has no per-order book view, so with no archived book snapshot to resume from, the recorder rebuilds the book from the market's deployment |
| Crystal | `OrdersUpdated` and `Fill` logs | Order updates for place, cancel, and decrease, and a combined trade and order update for each `Fill`; the aggregate `Trade` log is dropped. With no archived book snapshot to resume from, the recorder builds its book by walking the chain's FIFO order lists |

SLIPSTREAM, UNIV3, UNIV4, and PENDLE are on chain but have no orders: their
pools hold continuous liquidity curves rather than individual limit orders.
Concentrated-liquidity AMMs (SLIPSTREAM, UNIV3, UNIV4) draw one level per tick
out to 501 levels a side, each level carrying the curve range it covers;
PENDLE draws coupled `PT` and `YT` books on a 2-tier implied-APY grid (switching
to a dimensionless logit grid above 1000% spot implied APY; up to 200 levels a
side) quoted in `accountingAsset`. Each `Swap` is a public trade
(on PENDLE, attributed exclusively to `PT` or `YT`) followed by a level batch
of the levels it moved; liquidity and parameter changes are level batches. The
minute snapshot is the drawn book as a recorder book snapshot. See
[Uniswap v4 market data](../venues/market-data/univ4.md),
[Slipstream market data](../venues/market-data/slipstream.md), and
[Pendle market data](../venues/market-data/pendle.md).

## How far a book reaches

The venue sets the number of levels; how far they reach from the midpoint
depends on the symbol. Levels a side, and the distance of the farthest level
from the midpoint:

| Venue | BTC | ETH | MON |
| --- | --- | --- | --- |
| Binance perp | 5,900 to 9,900; the 1,000th about 16 bps; bids reach near zero | 4,900 to 8,700; the 1,000th about 47 bps; bids reach near zero | 660 bids and 1,000 asks; bids reach near zero |
| Binance spot | 1,100 to 1,800; the 1,000th about 25 to 130 bps; bids reach about 4,500 bps | 1,100 to 2,000; the 1,000th about 80 to 140 bps; bids reach about 4,500 bps | Not recorded |
| Bybit perp | 1,000, about 25 bps | 1,000, about 60 bps | 572 bids and 1,000 asks; bids reach about 8,800 bps |
| Bybit spot | 1,000, about 75 to 90 bps | 1,000, about 105 to 145 bps | 321 bids and 1,000 asks; bids reach about 9,900 bps |
| Coinbase | about 20,500; bids reach near zero | 6,500 bids and 13,100 asks; bids reach near zero | 450 bids and 800 asks; bids reach about 7,700 bps |
| Hyperliquid perp | 20, about 2 bps | 20, about 8 bps | 20, about 15 to 19 bps |
| Kraken | 1,000, about 330 bps on the bid and 900 on the ask | 1,000, about 1,500 bps on the bid and 2,050 on the ask | Not recorded |
| Lighter perp | 385 or more, 1,200 bps or more | 290 or more, 500 bps or more | 22 or more, 460 bps or more |
| OKX swap | 400, about 7 bps | 400, about 17 bps | 400, about 2,100 to 2,800 bps |
| OKX spot | 400, about 16 to 21 bps | 400, about 32 to 37 bps | 340 to 400, about 4,500 to 9,500 bps |

Where the figures come from:

- 2026-10-24 recordings, except Binance and Bybit.
- Coinbase and OKX: the venue snapshot from the recorder's last subscribe.
- Lighter: sent no venue snapshot in the window, so only levels that changed
  are counted; lower bounds.
- Bybit: its merged recorder's minute images on 2026-10-29.
- Kraken: the recorder's minute images on 2026-11-11, BTC and ETH at 13:06
  UTC and USDC/USD from 05:29. BTC and ETH rest at the subscribed 1,000 levels
  a side, so those counts are the subscription rather than the book. It also
  records USDC/USD, which the per-symbol columns have no room for: about 115
  bids and 110 asks around a 0.9997 midpoint, bids reaching near zero and asks
  past $2,500,000, so most of that tail is far outside any cap.
- Binance: the recorder's minute images, 22:00 to 22:30 UTC on 2026-10-28.
  Past the REST snapshot's 1,000 levels an image holds only levels a diff has
  set since, so counts and reach there are lower bounds. Partial-stream
  recordings (until 2026-10-28) hold 20 levels a side: about 1 bp on BTC and
  ETH perp and 90 bps on MON perp.

What the Engine keeps:

- Replay and the strategy keep a deep level venue's book only within
  `max_book_depth_bps` of the midpoint, 200 bps by default (Binance, Bybit,
  Coinbase, Gate, Kraken, KuCoin, Lighter, OKX, SLIPSTREAM, UNIV3, UNIV4); see
  [Feed settings](../concepts/strategies/config.md#feed-settings). Binance and
  Kraken books, and Coinbase, Lighter, and OKX MON books, are therefore much
  shallower than the venue sends.
- Non-MBO Databento resolves to `SourceExchange::Other`: not capped, does not
  wait for a book image, applies no trade to its book. Databento MBO
  (`XNAS.DBMBO.*`, `ARCX.DBMBO.*`, `BATS.DBMBO.*`, `XNYS.DBMBO.*`, `EDGX.DBMBO.*`) resolves to `SourceExchange::DatabentoMbo`: order-by-order,
  not capped, waits for a book snapshot, and applies no trade to its book.
- Shallow or bounded-range level venues (HelloTrade, Hyperliquid, PENDLE,
  PENDLELOB, Polymarket, QFEX, Upbit): not capped, wait for a book image
  (HelloTrade and QFEX also apply leading trades; PENDLE draws <= 200 levels per
  side and `YT` prices near zero on PENDLE and PENDLELOB would be over-trimmed
  by bps capping).
- Pyth Pro resolves to `SourceExchange::Other`, as non-MBO Databento does: not
  capped, does not wait for a book image (every fresh quote is one), and has
  no trades to apply. The simulator refuses its instruments: they drive
  Signals only.

## Public venue documentation

- [Binance Spot WebSocket streams](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams)
- [Binance USD-M Futures: managing a local order book](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly)
- [Binance USD-M Futures partial book depth streams](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/Partial-Book-Depth-Streams)
- [Bybit public orderbook stream](https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook)
- [Bybit public trade stream](https://bybit-exchange.github.io/docs/v5/websocket/public/trade)
- [Coinbase WebSocket channels](https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-channels)
- [Hyperliquid WebSocket subscriptions](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions)
- [Kraken WebSocket v2 book channel](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/book)
- [Kraken WebSocket v2 trade channel](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/trade)
- [Lighter WebSocket reference](https://apidocs.lighter.xyz/docs/websocket-reference.md)
- [OKX market data WebSocket channels](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-order-book-channel)
- [Polymarket CLOB WebSocket market channel](https://docs.polymarket.com/developers/CLOB/websocket/market-channel)
