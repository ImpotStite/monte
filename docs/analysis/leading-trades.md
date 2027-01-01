# Handling Leading Trades

Some venues publish public trades and order-book updates on separate streams.
On some venues, the trade stream arrives 1–500 ms *before* the next visible book
update that removes or reduces the traded level; if downstream Signals read only
the last published book, they briefly see stale displayed liquidity that has
already been traded away. Conversely, on other venues the book update arrives
*before* the trade print — so locally subtracting the trade size would
**double-subtract** liquidity that the venue already removed.

This analysis measures each venue empirically to decide whether
`MarketDataEngine` should apply public trade impact to the local `Feed` book
before the next book update arrives (`SourceExchange::trades_lead_the_book` in
`crates/feed/src/source_exchange.rs`). Enabling local leading-trade handling is
valuable only when trades reliably lead the matching book update; when local
trade handling changes the book, `MarketDataEngine` dispatches the trade
callback first and then emits a synthetic book callback
(`FeedBookUpdate::is_synthetic`, no source `update`) so book-derived Signals
refresh immediately from the cleaned `Feed`.

### Per-Venue Decisions

- **Enable** local leading-trade handling for `BULLET` (see
  [Bullet](#bullet)), `BYBIT`, and `OKX`, where trades often lead the next matching book
  reduction, and for `HELLOTRADE`, measured separately on BTC (see
  [HelloTrade](#hellotrade)), `KRAKEN`, measured on each of USDC/USD,
  BTC/USD and ETH/USD (see [Kraken](#kraken)), `CDC`, measured on BTC spot
  and perpetual (see [CDC](#cdc)), and `QFEX`, where real-time `trade` prints
  arrive 167–497 ms before the next 500 ms pulsed `level2` snapshot (see
  [QFEX](../venues/market-data/qfex.md#trades-and-book-alignment)),
  `EDGEX` (see [EdgeX](#edgex)) and `ONDO` (see [Ondo Perps](#ondo-perps)).
- **Sequence-gated** for `ATLAS` (`trades_lead_the_book: false`,
  `trades_lead_the_book_by_sequence: true`; see [ATLAS](#atlas)), where
  `tradeId` (`core:<seq>:<idx>`) shares `order_book`'s `updateId` sequence
  space, allowing the Engine to clean leading trades without double-subtracting
  book-first or `bbo`-first fills.
- **Leave disabled** for `ARCUS` (the book shows 72% of trades first; see
  [Arcus](#arcus)), `ASTER` (trades lead, but subtracting them left the
  best bid or ask wrong for longer on most markets; see [December 2026 recheck](#december-2026-recheck)),
  `BASED` (91% of trades lead, but the sample is small),
  `BINANCE` since its book includes `@bookTicker` (see
  [Binance](#binance-exact-batch-examples)), `BITGET` since its book includes
  `books1` (see
  [Bitget](../venues/market-data/bitget.md#trades-and-book-alignment)),
  `COINBASE` (trades have led since we switched to Exchange `matches`, and
  subtracting them would help; see [Coinbase](#coinbase)), `EXTENDED` (see
  [Extended](../venues/market-data/extended.md#trades-and-book-alignment)),
  `BULK` (subtracting trades left the best bid or ask wrong for longer; see
  [BULK](#bulk)),
  `GATE` (see [Gate](../venues/market-data/gate.md#trades-and-book-alignment)),
  `GUM` (see [Gum Perps](../venues/market-data/gum.md#trades-and-book-alignment)),
  `HYPERLIQUID`, `KALSHI` (the book shows most perpetual trades first),
  `KRAKEN` futures (see [Kraken Futures](#kraken-futures)), `KUCOIN` (see
  [KuCoin](../venues/market-data/kucoin.md#trades-and-book-alignment)),
  `LIGHTER` since its `ticker` stream shows most trades first (see
  [Lighter](#lighter-exact-batch-examples)), `PENDLELOB` (see
  [Pendle Limit Order Book](../venues/market-data/pendle-lob.md#trades-and-book-alignment)),
  `PHOENIX` (live `trades` arrive ~378–428 ms before the ~500 ms `l2Book` image
  that reflects them across 8,690 measured trades on 2026-12-22; see
  [Level Venue Measurements](../concepts/simulator-fill-model/level-venue-measurements.md#phoenix-eternal);
  subtracting them made the best price worse on 12 of 15 markets),
  `POLYMARKET` (see [Polymarket](#polymarket)), `TRAVIX` (unmeasured pending live
  production volume), and `UPBIT` (see [Upbit](#upbit)), where the observed
  relationship is less consistently a clean leading-trade pattern (or the book
  already leads trades, risking double-subtraction).
- **Not needed** for order-by-order venues such as `KURU1`, `KURU2`, `CRYSTAL`,
  and `AFPERPS`, where normalized order events already carry the book-state
  changes from the source event.

## December 2026 Recheck

We rechecked the venues in the Tokyo (`tok`) archive on recordings from
2026-12-23 and 2026-12-26. The question for each venue is practical: does
subtracting trades from the book leave the best bid and ask right more often?

- **Order.** We matched each drop in a level to the trades at that price that sum
  to exactly its size, and counted which arrived first. Trades with no exact
  match are left out, and some matches are chance.
- **Wrong book.** We replayed each recording twice, with and without subtraction.
  Whenever the two best bids or asks (price or size) differed, the one closer to
  the value they next agreed on counts as right, and the other as wrong for that
  long.

Order alone does not settle the setting. Trades lead on almost every Aster
match, yet subtracting them left its book wrong for longer on 7 of 10 markets.

"Better" below means the best bid or ask, price or size, was wrong for less of
the time with subtraction. A sample is one recording file, usually 15 minutes.

| Venue | Trades first, of matched trades | Setting | With subtraction |
| --- | --- | --- | --- |
| Bybit | 78–98% | On | Better in 48 of 50 samples |
| CDC | 86–94% | On | Better in all 34 |
| Coinbase | 82–97% | Off | Better in all 64; see [Coinbase](#coinbase) |
| HelloTrade | 99% | On | Better in 26 of 29 that differed |
| Kraken spot | 99% | On | Better in all 32 |
| OKX | 88–97% | On | Better in 44 of 48 |
| QFEX (US100) | 85% | On | Better in all 16 |
| ATLAS | 23% | Sequence-gated | Only trades newer than the book are subtracted |
| Aster | 96–100% | Off | Worse on 7 of 10 markets |
| Based | 91% of 738 | Off | Better in 142 of 158 that differed, but few trades, so not enabled yet |
| Binance spot | 20–36% | Off | Worse on every market |
| Binance perpetuals | 4–99%, by market | Off | Worse on BTC in all 22: wrong 2.7% of the time, up from 0.6% |
| Bitget | 37–65% | Off | Worse on most markets, including both BTC ones |
| Extended (BTC, ETH) | 83% of 36,681 | Off | Better in 305 of 390 that differed, but total wrong time falls by less than 10% |
| Gate | 46–96%, by market | Off | Worse on BTC spot in all 16: wrong 9.8% of the time, up from 3.0% |
| Hyperliquid | 54–58% | Off | Worse on BTC in all 16, better on MON in 11 of 16 |
| Kalshi perpetuals | 8–15% | Off | Sizes better, but the best price is wrong about twice as long on BTC |
| Lighter | 17% | Off | Worse in 26 of 34 |
| Phoenix | 91–100% | Off | Sizes mostly better, but the best price is worse on most markets |
| Upbit | 52–54% | Off | Worse in all 34 |

On Binance the order depends on the perpetual, and can change from day to day.
Trades came first on AAVE, ENA, ETH, MON, NEAR, XRP and ZEC among others, and
the book came first on ARB, BNB, BTC, HYPE, SOL and SUI among others. But on
ETH, trades led on 95% of matches in Tokyo on 2026-12-23 and 12-26, and on 27%
in Falkenstein (`fal`) on 2026-12-15. So we don't recommend turning subtraction
on for a single perpetual without measuring it over many days.

We also checked `fal` recordings from 2026-12-15 and 2026-12-17 for Coinbase,
Hyperliquid, Upbit and the largest BTC markets elsewhere. Subtracting trades
came out the same way there as in Tokyo.

The archive had no recordings of Bullet, EdgeX, Gum, Kraken Futures, Ondo Perps,
Pendle LOB or Polymarket, and no Travix trades in the sampled windows. Their
settings rest on the earlier measurements on this page.

## Observed Trade And Book Timing

The tables below summarize one empirical pass over 100 MON trade examples per
level-book venue, excluding Kuru and Perpl. Coinbase uses 50 trades from
2026-06-22 and 50 trades from 2026-06-23; the other venues use MON perp data
from 2026-06-23.

These numbers are observations from the recorded fixtures, not venue
guarantees. They are useful for deciding whether local trade impact should be
applied before the next book update arrives. They predate later feed changes on
Binance, Coinbase, Hyperliquid, Lighter and OKX, so use the
[December 2026 recheck](#december-2026-recheck) for current order.

The first table is a broad classification of the same 100-trade samples. `Trade
leads exact/batch` means the next relevant book update moved the traded level in
the direction implied by the trade, either by exactly the trade size or by a
larger batched amount. `Partial next decrease` means the next relevant book
update reduced the displayed quantity, but by less than the trade size or
otherwise not enough to call it a clean leading match. `Already zero before
trade` means the book had already moved through or removed the relevant level
before the trade print arrived.

| Venue | Trade leads exact/batch | Partial next decrease | Already zero before trade | Other |
| --- | ---: | ---: | ---: | ---: |
| Binance | 62 | 36 | 2 | 0 |
| Bybit | 96 | 0 | 2 | 2 |
| Coinbase | 39 | 2 | 50 | 9 |
| Hyperliquid | 27 | 15 | 39 | 19 |
| Lighter | 90 | 2 | 1 | 7 |
| OKX | 96 | 2 | 1 | 1 |

The second table narrows the sample to exact-batch matches. An exact-batch match
means pending same-price trades since the prior visible book quantity change sum
exactly to the next displayed book decrease. The latency is
`book_timestamp - trade_timestamp`, measured per trade instance. A single
matched book update can therefore contribute several trade-instance latencies.

| Venue | Sampled trades | Exact-batch trade instances | Exact batches | p10 ms | p25 ms | p50 ms | p75 ms | p90 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Binance | 100 | 26 | 9 | 45.000 | 58.000 | 82.000 | 82.000 | 88.000 |
| Bybit | 100 | 94 | 60 | 4.300 | 6.000 | 8.000 | 12.000 | 15.700 |
| Coinbase | 100 | 17 | 15 | 62.786 | 66.581 | 84.078 | 102.800 | 132.251 |
| Hyperliquid | 100 | 1 | 1 | 94.000 | 94.000 | 94.000 | 94.000 | 94.000 |
| Lighter | 100 | 83 | 77 | 0.000 | 0.000 | 0.059 | 0.177 | 15.353 |
| OKX | 100 | 64 | 63 | 10.300 | 23.500 | 59.000 | 85.250 | 95.700 |

### Binance Exact-Batch Examples

Recordings since 2026-12-13 merge `@bookTicker`, which usually shows a fill
before its trade arrives on the largest markets. In one to four minutes of each of BTC, DOGE and LINK
on 2026-12-26, 1,445 of 1,629 perpetual trades and 88 of 120 spot trades came
after the drop of their level, 99 in 100 of them within 4.3 ms. The rest led
the drop by 5.2 ms or less in nine of ten cases. Subtracting every trade again
left the best BTC size or price wrong 2 to 6% of the time, so
`SourceExchange::trades_lead_the_book` is `false` for `BINANCE`.

The examples below, from `BINANCE.MONUSDTP` on 2026-06-23, predate
`@bookTicker`. Binance sent partial-depth venue snapshots then, so they are
based on successive printed-book diffs.

```text
1) bids 0.020600, book 00:00:01.955, 510 -> 0
   trade 00:00:01.909  dt=46 ms  Sell 267 @ 0.020600
   trade 00:00:01.909  dt=46 ms  Sell 243 @ 0.020600
   book  00:00:01.955            bids 510 -> 0

2) bids 0.020600, book 00:00:05.238, 40829 -> 40586
   trade 00:00:05.236  dt=2 ms   Sell 243 @ 0.020600
   book  00:00:05.238            bids 40829 -> 40586

3) bids 0.020600, book 00:00:12.450, 267 -> 0
   trade 00:00:12.372  dt=78 ms  Sell 267 @ 0.020600
   book  00:00:12.450            bids 267 -> 0

4) asks 0.020600, book 00:00:14.148, 14673 -> 0
   trade 00:00:14.103  dt=45 ms  Buy 14406 @ 0.020600
   trade 00:00:14.103  dt=45 ms  Buy   267 @ 0.020600
   book  00:00:14.148            asks 14673 -> 0

5) bids 0.020600, book 00:00:19.849, 20964 -> 14273
   trade 00:00:19.791  dt=58 ms  Sell  728 @ 0.020600
   trade 00:00:19.791  dt=58 ms  Sell 3793 @ 0.020600
   trade 00:00:19.791  dt=58 ms  Sell 2170 @ 0.020600
   book  00:00:19.849            bids 20964 -> 14273
```

### Bybit Exact-Batch Examples

`BYBIT.MONUSDTP` examples from 2026-06-23.

```text
1) bids 0.020623, book 00:00:01.703, 885 -> 0
   trade 00:00:01.687  dt=16 ms  Sell 884 @ 0.020623
   trade 00:00:01.690  dt=13 ms  Sell   1 @ 0.020623
   book  00:00:01.703            bids 885 -> 0

2) asks 0.020620, book 00:00:20.084, 3701 -> 0
   trade 00:00:20.078  dt=6 ms   Buy   28 @ 0.020620
   trade 00:00:20.078  dt=6 ms   Buy 3673 @ 0.020620
   book  00:00:20.084            asks 3701 -> 0

3) asks 0.020628, book 00:00:20.244, 4567 -> 0
   trade 00:00:20.236  dt=8 ms   Buy  894 @ 0.020628
   trade 00:00:20.236  dt=8 ms   Buy  248 @ 0.020628
   trade 00:00:20.236  dt=8 ms   Buy 1142 @ 0.020628
   trade 00:00:20.236  dt=8 ms   Buy 1142 @ 0.020628
   trade 00:00:20.236  dt=8 ms   Buy 1141 @ 0.020628
   book  00:00:20.244            asks 4567 -> 0

4) bids 0.020627, book 00:00:21.484, 2549 -> 0
   trade 00:00:21.469  dt=15 ms  Sell 2549 @ 0.020627
   book  00:00:21.484            bids 2549 -> 0

5) bids 0.020622, book 00:00:21.503, 749 -> 0
   trade 00:00:21.485  dt=18 ms  Sell 482 @ 0.020622
   trade 00:00:21.485  dt=18 ms  Sell 267 @ 0.020622
   book  00:00:21.503            bids 749 -> 0
```

### OKX Exact-Batch Examples

`OKX.MONUSDTP` examples from 2026-06-23. These were recorded before the OKX
integration moved from `books5` snapshots to the `books` snapshot-plus-delta
channel, so the examples use successive printed-book differences.
The quantities below are archived contract units.
Current replay multiplies MON swap quantities by 10 to obtain MON units.

```text
1) bids 0.020600, book 00:00:01.707, 9 -> 0
   trade 00:00:01.675  dt=32 ms  Sell 9 @ 0.020600
   book  00:00:01.707            bids 9 -> 0

2) asks 0.020600, book 00:00:08.707, 490 -> 486
   trade 00:00:08.659  dt=48 ms  Buy 4 @ 0.020600
   book  00:00:08.707            asks 490 -> 486

3) asks 0.020600, book 00:00:20.307, 9 -> 0
   trade 00:00:20.224  dt=83 ms  Buy 9 @ 0.020600
   book  00:00:20.307            asks 9 -> 0

4) bids 0.020590, book 00:00:36.407, 9124 -> 9093
   trade 00:00:36.321  dt=86 ms  Sell 31 @ 0.020590
   book  00:00:36.407            bids 9124 -> 9093

5) asks 0.020600, book 00:00:36.507, 79 -> 0
   trade 00:00:36.461  dt=46 ms  Buy 79 @ 0.020600
   book  00:00:36.507            asks 79 -> 0
```

### Lighter Exact-Batch Examples

Recordings since 2026-12-13 merge the `ticker` stream, which usually shows a
fill before its trade arrives. In two to four minutes of each of seven
perpetuals on 2026-12-26, 1,164 of 1,390 trades came after the drop of their
level (723 in the same socket read, p90 3.3 ms, at most 13.7 ms). Another 167
came just before it in the same read. Subtracting a trade again left the wrong
best bid or ask until that level next changed, up to 20 s in a quiet market, so
`SourceExchange::trades_lead_the_book` is `false` for `LIGHTER`.

The examples below, from `LIGHTER.MONUSDCP` on 2026-06-23, predate `ticker`.
Lighter often emitted the relevant book update in the same timestamped packet or
within a few milliseconds.

```text
1) asks 0.020110, book 15:32:36.203, 192756.5 -> 192756.4
   trade 15:32:36.203  dt=0.000 ms  Buy 0.1 @ 0.020110
   book  15:32:36.203               asks 192756.5 -> 192756.4

2) bids 0.020140, book 15:34:16.910, 37433.2 -> 22541.6
   trade 15:34:16.908  dt=1.838 ms  Sell 9925.8 @ 0.020140
   trade 15:34:16.908  dt=1.952 ms  Sell 4965.8 @ 0.020140
   book  15:34:16.910               bids 37433.2 -> 22541.6

3) bids 0.020140, book 15:34:38.104, 21676.0 -> 21675.9
   trade 15:34:38.104  dt=0.000 ms  Sell 0.1 @ 0.020140
   book  15:34:38.104               bids 21676.0 -> 21675.9

4) bids 0.020150, book 15:35:45.187, 4961.9 -> 0
   trade 15:35:45.187  dt=0.065 ms  Sell 4961.9 @ 0.020150
   book  15:35:45.187               bids 4961.9 -> 0

5) bids 0.020140, book 15:35:49.295, 4963.9 -> 0
   trade 15:35:49.295  dt=0.143 ms  Sell 4963.9 @ 0.020140
   book  15:35:49.295               bids 4963.9 -> 0
```

### Coinbase

Coinbase trades and book come from two different connections, so their order
depends on which trade channel we record. We used to record Advanced Trade
`market_trades`, which arrived after the book on about 73% of matched trades.
We now record Exchange `matches`, which is faster and usually arrives first.

We checked 16 recordings per market from 2026-12-23 and 2026-12-26. "Wrong" is
the share of time the best bid or ask had the wrong price or size.

| Market | Matched trades | Trades first | Wrong without subtraction | Wrong with it |
| --- | ---: | ---: | ---: | ---: |
| `COINBASE.BTCUSD` | 114,424 | 95% | 6.22% | 2.34% |
| `COINBASE.ETHUSD` | 17,842 | 94% | 1.49% | 0.31% |
| `COINBASE.SOLUSD` | 15,812 | 97% | 1.29% | 0.17% |
| `COINBASE.MONUSD` | 2,149 | 82% | 0.21% | 0.004% |

Subtraction gave the better book in all 64 recordings. Coinbase matches orders in
Virginia and the two connections could be delayed differently elsewhere, so we
also checked `fal`: across seven markets on 2026-12-15 and 2026-12-17, 83–99% of
matched trades came first and subtraction gave the better book in 81 of 84
recordings. On BTC it cut the wrong share from 10.5% to 3.9%.

`SourceExchange::trades_lead_the_book` is still `false` for `COINBASE`, so these
measurements favor turning it on. Until then, you can set it for one instrument
in `feed_settings`. Leave it off for recordings that hold `market_trades`; see
[Coinbase Market Data](../venues/market-data/coinbase.md#trades-and-book-alignment).

### HelloTrade

HelloTrade has no MON market, so it was measured on BTC, over every live trade
priced at the best bid or offer it printed against, matched to the level in the
next book image. HelloTrade sends a book image about every 100 ms and
trades without an aggressor side (who crossed the spread to remove resting
liquidity); the side here is the recorder's (`infer_side`), which a trade at
the touch (best bid or ask) takes from the side it traded against.

| Sample | Trade leads exact/batch | Partial next decrease | Already zero before trade | p10 ms | p50 ms | p90 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `tests/fixtures/hellotrade/messages.jsonl`, 2026-09-21, 11 markets | 23 | 0 | 0 | 15.9 | 42.6 | 88.0 |
| `HELLOTRADE.BTCUSDCP` simulation fixture, 2026-10-22 | 25 | 0 | 0 | 21.6 | 48.2 | 94.8 |

Every trade at the touch was taken off its level by the next image, within one
image interval, so the image lags the trade rather than the other way round.
The samples are small, about a minute each, because HelloTrade trades rarely.

### Kraken

Kraken has no MON market, so it was measured on the three pairs it records.
Each trade was matched to the book change, on the level the aggressor took,
that reduced it by exactly the traded quantity.

| Sample | Trade leads exact/batch | Partial next decrease | Already zero before trade | p10 ms | p50 ms | p90 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `KRAKEN.USDCUSD` recording, 2026-11-11 05:29-05:54 UTC | 108 | 0 | 0 | 0.1 | 0.1 | 1.9 |
| `KRAKEN.BTCUSD` recording, 2026-11-11 13:06-13:09 UTC | 144 | 100 | 0 | 0.1 | 0.2 | 5.8 |
| `KRAKEN.ETHUSD` recording, 2026-11-11 13:06-13:09 UTC | 71 | 10 | 0 | 0.1 | 0.1 | 4.4 |

No trade on any of the three came after the change that showed it, and none
hit a level the book had already emptied. The change followed within 3.4 ms on
USDC/USD, 22.2 ms on BTC/USD and 6.0 ms on ETH/USD, and Kraken stamps the
trade and the change with the same timestamp. So Kraken is enabled with the
leading-trade venues, and the simulator's level queue gives it no book lead
(see [Level Venues](../concepts/simulator-fill-model/level-venues.md#trades-and-the-levels-they-took)).

BTC/USD's partial column is the one number that does not look like the others.
It is the cost of measuring a busy level: a new resting order (join) or cancel
landing between the trade and the change leaves the next decrease inexact, so
the match is noisier there, not the ordering. What would argue against enabling
the venue is a trade arriving after its change, or against a level already
emptied, and neither happened once in the three samples.

### CDC

Crypto.com (CDC) has no MON market, so it was measured on `BTC_USD` and
`BTCUSD-PERP`, on the recordings under `tests/fixtures/market_data/cdc/`
(2026-12-07 17:04-17:06 UTC, about 107 s each, 683 and 398 trades). The book
is `book.<instrument_name>.50` in `SNAPSHOT_AND_UPDATE` mode at a 10 ms
cadence. Each trade was matched, on the level its aggressor took, to the next
book change at that price. Same-price trades before that change are summed,
as in the other tables.

| Sample | Trade leads exact/batch | Partial next decrease | Already zero before trade | Inside spread, no level | Other | p10 ms | p50 ms | p90 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `CDC.BTCUSD` | 271 | 287 | 25 | 39 | 61 | 1 | 4 | 8 |
| `CDC.BTCUSDP` | 238 | 114 | 28 | 8 | 10 | 1 | 4 | 10 |

The latency is the matched change's `tt` minus the trade's `t`. No trade on
either market arrived after a book update stamped later than the trade, so
the book never led a trade the way Gate's and Upbit's do. The next change at
the traded level cut it in 82% of spot trades and 88% of perpetual trades.

The perpetual matches the enabled venues. Spot is noisier: its partial column
is about as large as Kraken BTC/USD's, from joins and cancels landing in the
same 10 ms batch as the trade. 4-7% of trades hit a price the book already
showed empty, and 6% of spot trades printed inside the spread, against
liquidity the book does not show. Cleaning changes nothing at a level the book
does not hold, and a level it cuts too far is set right by the venue's next
change at that price, which came for every trade in both samples. Neither
argues against enabling the venue. Both samples are under two minutes; check
spot again on a multi-hour recording.

### Upbit

Upbit was measured live across six active KRW spot markets (`KRW-BTC`,
`KRW-ETH`, `KRW-XRP`, `KRW-SOL`, `KRW-DOGE`, `KRW-USDT`) over 45 seconds on
2026-12-06 (463 real-time trades).

- **Book cadence:** Upbit publishes full top-30 `orderbook` snapshots on a
  100 ms grid (p10 = 100 ms, p50 = 100 ms, p90 = 300 ms).
- **Trade publish lag:** Upbit `trade` messages carry both `trade_timestamp`
  (matching-engine execution time) and `timestamp` (message publish time),
  with a median publish lag of 46 ms (p10 = 35 ms, p50 = 46 ms, p90 = 54 ms).
- **Ordering against the book:** Of the 463 trades, 249 (53.8%) had
  `trade_timestamp <= last_book_timestamp` — their execution fell in the ~46 ms
  before a 100 ms snapshot boundary, so the book snapshot reflecting the fill
  arrived *before* the trade message (120 of those hit levels already reduced
  or emptied). The remaining 214 trades (46.2%) arrived before the next 100 ms
  snapshot (41 isolated exact-size matches had p10 = 7.7 ms, p50 = 30.4 ms,
  p90 = 50.5 ms until the matching book snapshot).

Because over half of Upbit trades arrive after the book snapshot that already
reflects them, enabling local leading-trade subtraction would double-subtract
on those trades. `SourceExchange::trades_lead_the_book` is therefore left
disabled for `UPBIT`.

### Extended

Extended was measured live on `BTC-USD` over a 7-minute recording on
2026-12-11 (9 seeded real-time trades with merged 100 ms full book + 10 ms BBO).

- **Book cadence:** `orderbooks/BTC-USD` pushes full-book deltas every 100 ms
  (lag p50 = 86 ms, p95 = 130 ms) while `orderbooks/BTC-USD?depth=1` pushes BBO
  snapshots every 10 ms (lag p50 = 76 ms, p95 = 76 ms).
- **Ordering against the book:** 7 of 9 matched trades arrived before the 10 ms
  BBO update showing the level drop (+5.6 ms to +13.2 ms, median +8.9 ms),
  while 2 of 9 arrived after the 10 ms BBO update that already reflected them
  (-0.7 ms and -3.2 ms).

A larger sample of BTC and ETH perpetuals in the Tokyo recordings of 2026-12-23
and 2026-12-26 had trades first on 83% of 36,681 matches. Subtracting trades
helped in 305 recordings and hurt in 85, but cut the total time the best bid or
ask was wrong by less than 10%. The case for it is weak, so
`SourceExchange::trades_lead_the_book` stays `false` for `EXTENDED`. The
simulator uses `book_lead_ns = 5 ms`
(a window telling the level-queue simulator not to double-count a trade whose
book drop already arrived; see
[Level Venues](../concepts/simulator-fill-model/level-venues.md#trades-and-the-levels-they-took))
from the nine trades above. In the larger sample that covers only about a quarter
of the trades that came after the book, so it needs recalibrating.

### Polymarket

Polymarket has no MON market, so it was measured on two live 5-minute BTC
Up/Down outcome markets recorded on 2026-12-11: an initial 75.8 s recording of
`btc-updown-5m-1796976900` (`Up`, 123 trades) and the checked-in 95.7 s test
recording of `POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172` under
`tests/fixtures/market_data/polymarket/` (08:31–08:32 UTC, 376 trades).

On Polymarket's CLOB `market` WebSocket, matching-engine fills emit
`price_change` level updates and a post-match `book` snapshot immediately, while
`last_trade_price` (which carries the on-chain settlement `transaction_hash`)
is emitted afterward and stamped with its later publish time. Matching each
trade to exact-size reductions on the passive side at the trade price within
±2 s:

| Sample | Trades | Exact passive reduction before trade | Exact reduction after trade only | No exact match | `trade_rx - book_rx` p10 / p50 / p90 (ms) | `trade_ts - book_ts` p10 / p50 / p90 (ms) |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| `btc-updown-5m-1796976900` (`Up`, 75.8 s) | 123 | 111 (90.2%) | 0 | 12 | 16.8 / 21.6 / 32.0 | 20.0 / 23.0 / 32.0 |
| `POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172` (test recording, 95.7 s) | 376 | 356 (94.7%) | 1 | 19 | 5.2 / 21.6 / 39.5 | 20.0 / 24.0 / 40.0 |

The single after-only match on the 376-trade test recording occurred 913.8 ms after the
trade (an unrelated cancel at the same round size). Because Polymarket's book
already reflects the fill ~22 ms before `last_trade_price` arrives, enabling
local leading-trade subtraction would double-subtract resting liquidity on nearly
every print. `SourceExchange::trades_lead_the_book` is therefore left disabled
for `POLYMARKET`.

### ATLAS

ATLAS was measured on both the checked-in 5-minute `BTCUSDTP` test recording
(2026-12-09, 620 `order_book` deltas, 1 trade) and live mainnet recordings across
all 26 markets on `wss://ws.atlas.layerzero.network/market/ws` on 2026-12-14
(90 s recording with 10,976 `order_book` deltas and 7 live trades, plus 20 s
side-by-side `bbo` vs. `order_book` recordings on `BTCUSDT-PERP`).

- **`order_book` `interval: "0ms"` is 50 ms-conflated:** `0ms`, `50ms`, and
  omitted `interval` emit byte-for-byte identical frames on a fixed per-market
  50 ms wall-clock phase (median `recv_wall - vts` = 80.9–81.5 ms).
- **`bbo` is event-driven:** `bbo` publishes real-time top-of-book updates with
  the same publish latency as `order_book` (median `recv_wall - T` = 81.6 ms),
  arriving up to ~48 ms before the next 50 ms `order_book` flush.
- **`trades` publish per fill with ~5–6 ms higher latency:** median
  `recv_wall - vts` = 86.8 ms. Against 50 ms `order_book` alone, 7 of 8 observed
  trades (test recording + live) arrived 2.1–26.1 ms before the next 50 ms book
  flush, while 1 of 8 (`BTCUSDT-PERP` `core:724044047:0`, 5 ms before the `...008`
  flush) arrived 3.76 ms *after* `order_book` `updateId=724044053` had already
  reduced the ask level by the exact trade size.
- **Shared sequence space:** `tradeId` has the format `core:<core_seq>:<fill_idx>`,
  where `<core_seq>` lies in the same monotonic sequence space as `order_book`'s
  `updateId` (`724044047 <= 724044053` on the book-first trade;
  `prev_update_id < core_seq <= next_update_id` on every trade-first trade).

Accordingly, `SourceExchange::trades_lead_the_book` stays `false`, and
`SourceExchange::trades_lead_the_book_by_sequence` is `true`: the Engine applies
an ATLAS trade locally only when `trade.source_sequence > book.source_sequence`
and `trade.venue_timestamp_ns > book.venue_timestamp_ns` (which cleans stale
50 ms books in pre-`bbo` archives or during `bbo` gaps, while never
double-subtracting book-first or `bbo`-first fills).



### Kraken Futures

On 2026-12-20, a 150 s Unified WebSocket capture of PF_XBTUSD matched 503 trades
to opposite-side reductions of the same quantity at the same price within 5 ms
of venue time. The trade preceded the reduction in 313 cases and followed in
190. Of all pairs, 461 shared a receive millisecond. Leave speculative cleaning
disabled because book-first deliveries would count the reduction twice.

## EdgeX

On 2026-12-21 a five-minute BTCUSDC capture contained 482 new prints.
For 160, exactly one opposite-side reduction at that price matched the
size within 200 ms either way. The trade arrived first in 140 cases
(by up to 114 ms) and in the same millisecond in 20. Enable trade
cleaning. Depth lacks venue timestamps, so this matching uses receive
times and excludes ambiguous changes.

The Rust recorder confirmed this with nanosecond receive times. Of
521 trades in 309 seconds, 177 had a unique size match by the same rule.
In 144 cases the print led by up to 185.351 ms. The other 33 shared
a socket read with the reduction. All 521 ticket IDs were distinct and
each trade's price times base size matched its reported value.

## Ondo Perps

Enable trade cleaning on the 100-level feed. In the 2026-12-21 capture
35 exactly matched trades led the next applicable reduction and one tied.
See [Ondo Perps measurements](../concepts/simulator-fill-model/level-venue-measurements.md#ondo-perps).

### Arcus

Leave trade cleaning off. Arcus gives a trade and the book update it caused the
same exchange-wide sequence, so they can be paired without guessing. Over 40
minutes of BTC, ETH, SOL and HYPE on 2026-12-28 (786 trade messages, 1,079
fills), every trade had such an update, and it touched the trade's price.

| First to arrive | Trade messages | Lead |
| --- | ---: | --- |
| Book update | 563 (72%) | up to 20.5 ms |
| Trade | 223 (28%) | up to 2.5 ms |

The trade arrived 0.04 ms after its update at the median and 11.2 ms after at
p99. Subtracting trades on arrival would remove most of them twice, to gain at
most 2.5 ms on the rest.

### Bullet

Bullet streams real-time `@aggTrade` prints alongside 100 ms conflated
`@depth100` updates. We measured a 31-minute live recording of `BTC-USD`,
`SOL-USD`, and `ZEC-USD` on 2026-12-26 (07:06–07:37 UTC, 1,210 trades total),
matching each trade to a unique exact-size passive-side level reduction at the
trade price with `book_T >= trade_T` within ±200 ms:

| Sample | Trades | Exact matches | Trade leads | Book leads | Ties | `book_rx - trade_rx` p10 / p50 / p90 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `BULLET.BTCUSDCP` | 536 | 159 | 159 | 0 | 0 | 6.3 / 57.4 / 99.0 |
| `BULLET.SOLUSDCP` | 535 | 198 | 197 | 0 | 1 | 7.5 / 52.8 / 97.4 |
| `BULLET.ZECUSDCP` | 139 | 38 | 38 | 0 | 0 | 2.4 / 60.8 / 100.5 |

Trades led the matching 100 ms book update in 394 of 395 exact matches (99.7%,
0 book-leads, 1 tie) with a ~53–61 ms median delay, consistent with a uniform
100 ms conflation tick.

A direct chain-time `T` check across all 666 trades in a 10-minute live capture
on 2026-12-26 (17:42–17:52 UTC: 264 `BTC-USD`, 134 `ETH-USD`, 178 `SOL-USD`,
90 `ZEC-USD`), comparing the latest already-received book update's chain time
`book_T` against each trade's `trade_T` with no filtering, found **666 of 666
trades (100.0%)** with `book_T < trade_T` (`0` with `book_T > trade_T`, `0`
with `book_T == trade_T`). Mean absolute midpoint error against the next book
update by market:

| Sample | Trades | `book_T >= trade_T` | Mean mid error without cleaning (bps) | Mean mid error with cleaning (bps) |
| --- | ---: | ---: | ---: | ---: |
| `BULLET.BTCUSDCP` | 264 | 0 | 0.1315 | 0.1193 |
| `BULLET.ETHUSDCP` | 134 | 0 | 0.1348 | 0.1419 |
| `BULLET.SOLUSDCP` | 178 | 0 | 0.1203 | 0.0969 |
| `BULLET.ZECUSDCP` | 90 | 0 | 0.2456 | 0.1384 |
| **Combined** | **666** | **0** | **0.1446** | **0.1204** |

Applying trades to the local book reduced combined mean absolute midpoint error
(`0.1446` to `0.1204 bps`) and improved BTC, SOL, and ZEC; `ETH-USD` was
slightly worse in this 134-trade sample (`0.1348` to `0.1419 bps`). Accordingly,
`SourceExchange::trades_lead_the_book` is enabled (`true`) for `BULLET`.

### BULK

BULK publishes `trades` and `l2Delta` on separate streams with no shared
sequence IDs. On one three-hour weekday recording (2026-12-28), 835 of 901
trades matched an exact book reduction; 800 arrived in the same socket read,
769 were trade-first and 66 book-first. Trade times are whole milliseconds
while book timestamps are nanoseconds, so the venue times cannot tell which
came first; only arrival order can.

We replayed the recording twice, with and without subtracting trades from the
book, and compared how long the best bid or ask was wrong after each packet
(bid and ask time added together over the three hours):

| Market | Trades | Best bid/ask wrong, no subtraction | With subtraction |
| --- | ---: | ---: | ---: |
| BTC | 720 | 4.98 s | 5.27 s |
| ETH | 57 | 0.10 s | 0.27 s |
| SOL | 54 | 0.01 s | 0.14 s |
| HYPE | 10 | 0 s | 0 s |
| NVDA | 60 | 0 s | 0 s |
| Total | 901 | 5.09 s | 5.69 s |

Subtraction left the best bid or ask wrong for longer overall, and on BTC, ETH,
and SOL, so `SourceExchange::trades_lead_the_book` is `false` for `BULK`.
