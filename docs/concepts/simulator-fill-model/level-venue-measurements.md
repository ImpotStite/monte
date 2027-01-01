# Level Venue Measurements

How each enabled level venue orders its trades against its book messages, and
the recordings that show it. Read this when checking a venue's setting or
enabling a new one; the model itself is in [Level Venues](level-venues.md).

## Contents

- [Summary](#summary)
- [How trades were matched](#how-trades-were-matched)
- [Queue position calibration](#queue-position-calibration)
- [Per venue](#per-venue)
- [Enabling another venue](#enabling-another-venue)

## Summary

The book lead is how long a trade can arrive after a book reduction and
still explain it. Some venues update the best bid and offer (BBO) more often
than deeper prices. See `QueueModel::for_instrument` in
`crates/simulator/src/simulator/level_queue.rs` for each venue's settings.

| Venue | Book messages | Order | Book lead |
| --- | --- | --- | --- |
| Arcus | Every change to the top 100 levels | Book usually first (72%) | 50 ms |
| ATLAS (spot, perpetual) | Real-time BBO and 50 ms depth changes | Mixed | 15 ms |
| Based | Changes or partial images | Trades usually first | none (provisional) |
| CDC | Changes every 10 ms | Trades first | none |
| KuCoin | BBO and 10 ms changes | Spot trades first, futures mixed | none on spot, 10 ms on futures |
| Travix | Changes | Unmeasured | none (provisional) |
| Upbit | Top 30 images every ~100 ms | Mixed | 60 ms |
| HelloTrade | Image of visible levels, every message | Trades first | none |
| Binance (spot, perpetual) | Real-time BBO and 100 ms changes (image of 20 levels before 2026-10-28) | Book first on spot, by market on perpetuals | 10 ms |
| Bitget (spot, perpetual) | Real-time BBO and 20 ms changes | Mixed | 10 ms |
| Bullet | Changes every 100 ms + ~8 s full snapshots | Trades first | none |
| Bybit (spot, perpetual) | Changes every 20 ms | Trades first | none |
| Coinbase | Changes | Trades usually first (book first in older recordings) | 100 ms |
| Extended (spot, perpetual) | Changes (100 ms full + 10 ms BBO) | Mixed (83% trades first) | 5 ms |
| Gate (spot, perpetual) | Changes every 20 ms | Mixed; book leads in bursts | 200 ms |
| Hyperliquid (spot, perpetual) | Per-block BBO changes and 20-level snapshots | BBO can arrive first | 5 ms |
| Hyperliquid (HIP-4 outcomes) | 20-level snapshots only | No per-block BBO | none |
| [Kalshi](../../venues/market-data/kalshi.md) (Event, Perp) | Changes | Book usually first on Perp, Event unmeasured | 5 ms, provisional on Event |
| Kraken (spot) | Changes | Trades first | none |
| Kraken Futures | Changes | Mixed, book leads by up to 52.314 ms | 53 ms |
| Lighter | Changes (50 ms full + per-nonce BBO) | Book usually first | 15 ms |
| OKX (spot, swap) | Changes every 100 ms | Trades first | none |
| Pendle LOB | Full APY-keyed limit-order images (~5 s) | Unmeasured | none (provisional) |
| Polymarket (prediction market) | Changes (`price_change`) + post-match `book` | Book first (90–95% of trades, p50 21.6 ms, p90 39.5 ms) | 50 ms |
| Ondo Perps | Image of 100 levels per side | Trades first | none |
| Phoenix Eternal | Image of visible levels (`l2Book`, ~500 ms live / end-of-slot backfill) | Trades first | none |
| QFEX | Image of 20 levels a side, every 500 ms | Trades first | none |

## How trades were matched

- **Matching:** each trade is compared with the book message whose drop at
  the trade's price equals the trades there since the level last changed (the
  trade leads), or the trades there before it next changes (the book leads).
- **Data:** unless noted, the BTC figures are from 5.5 minutes recorded on
  2026-10-26 from 02:30:07 UTC, the recording the simulation fixtures are cut
  from.

### ATLAS and Upbit calibration

We sampled one-hour blocks of Tokyo recordings starting at 04:00 UTC on
December 16 and 14:00 on December 18, 2026 across all available markets.
For ATLAS we also sampled BTC, ETH, SOL and ZRO perpetuals and ZRO spot
at 14:00 on December 16 and 01:00 on December 19. We checked the chosen
windows on December 20 separately.

To choose the windows, we summed trade sizes by venue time between
consecutive observations of the same side and price. For Upbit we included
trades after the prior snapshot through the current one. For ATLAS we
included ties with the previous update and looked back at most 50 ms.
We kept exact quantity drops and measured each trade's receive time minus
the drop's receive time. This excludes ambiguous changes such as a fill
offset by a simultaneous join.

During simulation, [delayed trade matching](level-venues.md#which-reduction-can-a-delayed-trade-explain)
uses the same snapshot interval for Upbit. For ATLAS, the 50 ms lookback
was specific to calibration. Within the 15 ms book lead, a trade's sequence
must exceed the previous sequence at that side and price and be at most
the sequence showing the drop. Trades without a sequence use receipt order.

We tried windows from 0 to 300 ms in 5 ms steps, counting two cases equally:

- A matched print arrived after the window closed.
- A print arrived before its matching drop but within the window of an
  earlier drop at the same side and price with no corresponding prints.

The second count estimates the risk of treating a cancel as a fill.
These counts measure timing, not realized order fills or PnL.

## Queue position calibration

To measure how accurately Monte's level-venue cancellation models (`power`
across exponents and `risk_averse`) track real queue position, run the
calibration example on any order-by-order archive:

```sh
cargo run -p monte-market-data --example queue_calibration -- \
    --market-data-root tests/fixtures/market_data \
    --instrument KURU2.MONUSDC \
    --start-ns 1796395500000000000 \
    --end-ns 1796397300000000000
```

The tool places hypothetical orders, called probes, at the back of the best
levels on both sides every `--every` seconds (default `2`). It follows each one
in the real order-by-order book and through Monte's own `LevelQueueEstimate`,
which sees only level totals and trades. Results come in three modes:

- **Per packet** (`--batch-ms 0`): the models see each packet's final totals.
- **Batched** (`--batch-ms`, default `0` and `100`): they see totals at most
  that often, and a probe starts from the total last published, less the
  trades since.
- **`--per-event`**: they see every order event. No level feed gives this; it
  shows how much error comes from changes that cancel out within a packet.

**Queue error** is measured on **usable orders**: probes no trade has filled,
that saw at least one cancel and still have real quantity both ahead and behind.
It is a share of the quantity at the price when the probe joined.

**Fill outcomes** cover all probes. A fill is `caught` when the model and the
real queue agree, `false` when only the model fills, and `missed` when only the
real queue does. Two cases are kept apart:

- **Crossed by the book first.** An opposite order came to rest at or through
  the probe's price. A real order there might have traded with it, or the
  venue might have refused it as post-only. The probe counts as it stood then.
- **Left out.** A trade hit an order missing from the recorded book, so nobody
  can say whether it was ahead of the probe, and no later trade settled it. The
  tool prints how many.

The archive needs a book snapshot at or before the start; without one the tool
stops with an error. It does not model KURU2
[passive bands](../../venues/market-data/kuru2.md#book), and these fixtures
contain none.

### Reproducible KURU2 fixture results

#### December 2026 (`2026-12-04`, 30.0 min)

`4,252` packets, `60,896` order events, `82` trades and `30,399` cancels.

**10 s hold (`5,370` probes, `86` filled by trades, `207` crossed first, `112`
usable):**

| Model | Per packet avg error (bias) | 100 ms batched avg error (bias) | Per packet fills (`caught / false / missed`) | Batched fills |
| --- | ---: | ---: | ---: | ---: |
| `power, exponent 1` | 9.2% (-9.2%) | 9.2% (-9.2%) | 85 / 0 / 1 | 85 / 3 / 1 |
| `power, exponent 2` (default) | 0.9% (-0.9%) | 0.9% (-0.9%) | 85 / 0 / 1 | 85 / 3 / 1 |
| `power, exponent 3` | 0.1% (-0.1%) | 0.1% (-0.1%) | 85 / 0 / 1 | 85 / 3 / 1 |
| `risk_averse` | 0.0% (+0.0%) | 0.0% (+0.0%) | 85 / 0 / 1 | 85 / 3 / 1 |

- The default's error exceeds that of `risk_averse` by `+0.5%` to `+1.3%` (90%
  block bootstrap, block length `max(60 s, hold)`), but every model fills the
  same probes.
- With `--per-event`, every model's error is `0.1%` or less. Fills match the
  per packet column.
- No probe was usable at `60 s`. Trades filled `293` of `5,220`; per packet,
  every model caught `292`, missed `1` and had no false fills.

#### October 2026 (`2026-10-19`, 15.0 min)

```sh
cargo run -p monte-market-data --example queue_calibration -- \
    --market-data-root tests/fixtures/market_data \
    --instrument KURU2.MONUSDC \
    --start-ns 1792421100000000000 \
    --end-ns 1792422000000000000 \
    --batch-ms 0 \
    --per-event
```

Read this one as an illustration, not a measurement: its `44` usable orders
overlap and span too few separate periods for a confidence interval.

It shows what no level model can see. A cancel and a same-size requote inside
one packet leave the level's total unchanged, though the queue moved. This
fixture has whole-second timestamps, so `98` of its `485` packets hold two or
three blocks and much of its activity cancels out this way.

**10 s hold (`2,670` probes, `128` filled by trades, `164` crossed first, `44`
usable):**

| Model | Per packet avg error (bias) | Per packet fills (`caught / false / missed`) | Per-event avg error (bias) | Per-event fills |
| --- | ---: | ---: | ---: | ---: |
| `power, exponent 1` | 21.0% (+21.0%) | 104 / 0 / 24 | 0.7% (+0.3%) | 125 / 0 / 3 |
| `power, exponent 2` (default) | 21.5% (+21.5%) | 104 / 0 / 24 | 0.8% (+0.7%) | 125 / 0 / 3 |
| `power, exponent 3` | 21.6% (+21.6%) | 104 / 0 / 24 | 0.8% (+0.8%) | 125 / 0 / 3 |
| `risk_averse` | 21.6% (+21.6%) | 104 / 0 / 24 | 0.8% (+0.8%) | 125 / 0 / 3 |

## Per venue

### ATLAS

Of 2,308 prints across 26 markets, 1,700 matched exact drops and 1,293
followed the drop (median 3.68 ms, p99 10.05 ms). Only two matches were
spot trades, so spot shares the perpetual estimate.

At **15 ms** the calibration sample had one late print and 11 potential
cancel matches, versus six and eight at 10 ms. On December 20 (14:00 UTC
for the five selected markets and 19:00 for all markets), 15 ms missed
one of 438 book-first prints versus seven at 10 ms. Neither window flagged
a potential cancel match in that sample.

### Based

In the Tokyo recordings of 2026-12-23 and 2026-12-26, 91% of 738 matched trades
came first. Of the rest, 93% followed the book by under 5 ms and 99% by under
10 ms. The model still assumes zero book lead, so it can count those late trades
once as a cancel and again as a trade. Like Binance, Based starts in image mode
for partial depth and switches to changes on the first diff.

### CDC

Across 683 spot trades and 398 perpetual trades, no trade followed a book
update with a newer venue timestamp. The simulator assumes zero book lead.
See [CDC trade ordering](../../analysis/leading-trades.md#cdc).

### KuCoin

In the 2026-12-07 fixtures, matching each print to the nearest equal-sized
drop at its passive price within 100 ms yielded 417 spot matches with no
positive book lead. Of 145 futures matches, eight drops led by up to 5.4 ms.
The 10 ms futures window allows for jitter. Matches are approximate because
sizes can repeat. Those fixtures predate KuCoin's Retail Price Improvement
(RPI) flag. Without it, RPI trades replay as book trades, so simulated fills
may overstate executable volume. Flagged RPI trades
[fill only orders priced better than them](level-venues.md#off-book-trades).
See [KuCoin trade ordering](../../venues/market-data/kucoin.md#trades-and-book-alignment).

### Travix

Neither checked-in recording contains trades. The simulator assumes zero
book lead pending measurement. Only trades can carry venue time.

### Upbit

Of 96,166 prints across nine markets, 81,935 matched exact drops and
33,653 followed the drop (median 27.69 ms, p99 124.93 ms).

The calibration sample favored 75 ms over 60 ms (498 versus 614 combined
cases). We retained **60 ms** after checking four hours on December 20
starting at 04:00, 10:00, 14:00 and 19:00 UTC. Across 50,630 matched
prints, widening the window would have reduced late prints from 726 to 351
but increased potential cancel matches from 245 to 642. Most of the extra
cancel risk came from the busiest hour, 14:00 UTC.

### HelloTrade

- **Trades first.** Over 2026-10-20 to 10-22, 8,233 BTC trades came 50 ms
  (median) before the image that showed them, and 89 after.
- **Tiny prints.** Its 1e-8 BTC prints, twice a minute, are what the
  trade-through cap is for.
- **One order per level.** A level is almost always one order at a price with
  eight decimals, so an order of ours on a coarser tick is usually at the
  front of its own level.
- **No modify priority** (keeping queue position when amending a resting order
  in place). Live HelloTrade order entry sends a modify as a cancel and a new
  order, so it loses queue priority there too.

### Binance (spot and perpetual)

- **Book first since 2026-12-13,** when the recorder began merging
  `@bookTicker`. In one to four minutes of each of BTC, DOGE and LINK on
  2026-12-26, 1,445 of 1,629 matched perpetual trades and 88 of 120 spot trades
  came after the drop of their level, 99 in 100 of them within 4.3 ms.
  Larger recordings from 2026-12-23 and 2026-12-26 agree on spot and the BTC
  perpetual, but trades came first on some other perpetuals, such as MON,
  and on ETH on some days; see the
  [December 2026 recheck](../../analysis/leading-trades.md#december-2026-recheck).
  The figures below predate `@bookTicker`, when trades came first.
- **Perpetual diff-depth: trades first.** A diff carries the exchange's
  transaction time, as trades do. In 7.8 hours of ETHUSDT perp on 2026-11-19
  from 13:30 UTC, no diff stamped after a trade arrived before it, out of
  2,934,650 trades; 6,410 (0.22%) arrived after a diff stamped in the same
  millisecond. Spot diff-depth recordings have not been measured: spot diffs
  carry only an event time, and spot keeps the setting its images measured.
- **Images before diff-depth.** The figures below are from the 20-level
  partial stream the recorder used before 2026-10-28.
- **Perpetual: trades first.** A perpetual's image carries the exchange's
  transaction time in milliseconds, as its trades do. In 30 minutes of BTCUSDT
  perp on 2026-10-22, no image stamped after a trade arrived before it, out
  of 218,780 trades; 470 (0.21%) arrived after an image stamped in the same
  millisecond.
- **Spot: trades first.** Spot images carry no exchange time. In 30 minutes of
  spot BTCUSDT on 2026-10-25, 21,213 trades that cleared a level came before
  the image without it.
- **Levels no image showed.** Trades often print at a level posted and traded
  between two images. The model fills an order of ours resting there first,
  as it was there first.
- **Depth.** Twenty levels cover about $4 of a BTCUSDT book either side. An
  order of ours 0.25 bp from the midpoint is in view in 99% of images; at
  0.5 bp, about a third.
- **Zero prints.** It prints the odd trade with zero price and size, 9 of the
  12,644 in the perpetual fixture's minute. The simulator ignores them rather
  than read one as a print through everything better, which is a whole side
  of the book.

### Arcus

- **Either first, usually the book.** Over 40 minutes of BTC, ETH, SOL and HYPE
  on 2026-12-28, the book update came first for 563 of 786 trade messages (72%),
  by up to 20.5 ms (p99 of all messages 11.2 ms). Trades led the rest by up to
  2.5 ms. See [Handling Leading Trades](../../analysis/leading-trades.md#arcus).
- **Setting:** `levels(false, 50 ms)`. A trade and its update carry the same
  engine time, and the simulator pairs them only on that exact time. A window
  wider than the longest lead therefore can't match a trade to someone else's
  cancel, unless both happened in the same microsecond.
- **Zeros far from the best price** can mean that a level left the 100-level
  window, not that its orders were canceled. This affects only simulated orders
  resting about 100 levels deep.

### Bullet

- **Trades first.** Real-time `@aggTrade` prints arrive before the 100 ms
  conflated `@depth100` updates. Across two public recordings on 2026-12-26:
  - 35 minutes across BTC, ETH, SOL, ZEC, and HYPE (2,548 trades): 1,336
    matched an exact level drop, of which **1,314 (98.4%)** arrived trade-first
    (median 49 ms, p95 98 ms, p99 294 ms) and 22 (1.6%, spread from 0 to 263 ms)
    looked book-first. Any positive book-lead allowance increases total errors
    (0 ms: 22 late + 0 cancel = 22; 5 ms: 20 + 15 = 35; 20 ms: 18 + 49 = 67;
    100 ms: 9 + 307 = 316).
  - 31 minutes across BTC, SOL, and ZEC (1,475 trades): 874 matched an exact
    drop, of which **863 (98.7%)** arrived trade-first (median 53.7 ms, p95
    98.1 ms, p99 102.1 ms) and 11 (1.3%, 42.5–253.5 ms, with 0 trades stamped
    at or before the preceding book `T`) looked book-first. Again 0 ms minimizes
    mismatches (0 ms: 11; 5 ms: 21; 20 ms: 37; 100 ms: 159).
- **Setting:** `levels(false, 0)` (incremental changes with ~8 s full snapshots
  and zero book lead). Both book updates and trades carry microsecond chain time
  `T`, so venue time (`ConstantVenue`) is supported.
- **Updates include trades by chain time.** In 12 minutes across 31 markets on
  2026-12-27, 1,256 trades hit a visible level. For 32 of them (2.5%), the first
  update from after the trade did not name the level, because it had been
  refilled. In 84 cases that update had the same `T` as the trade, and it named
  the level every time. So an update whose `T` is at or after a trade's
  [ends the trade's deduction](level-venues.md#trades-and-the-levels-they-took).
- **Maker priority and same-price priority:** Bullet prioritizes maker cancels
  and post-only orders ahead of taker orders without publishing the mechanism
  or delay, and does not document its same-price queue priority rule. The
  simulator assumes FIFO and does not model maker priority separately; see
  [Bullet Market Data](../../venues/market-data/bullet.md#simulation).
- **Most of a Quoter's fills are book crosses.** We quoted one level a side,
  0.6 bps from the midpoint with 50 ms delays, on Bullet's public archive for
  2026-12-15 and 2026-12-23. In BTC, ETH and SOL, 94–96% of the fills came from
  [the book crossing a quote](level-venues.md#book-messages-that-cross-our-orders)
  with no trade printed. On SOL on 2026-12-15 the Quoter filled $11.5M in a
  market that traded $4.4M. With `fill_on_book_cross=False` it filled $0.36M.
  - **What real orders did:** over the same days we took every level the other
    side had reached or passed by the end of a 100 ms update. A trade had
    printed at 1–4% of them. Their owners may have canceled in time where a
    slower Quoter would not, so this does not say how often ours would fill.
  - **Lighter's rule would not help much.** Sparing orders with a cancel in
    flight removed 1–2% of the fills on 2026-12-15, because updates 100 ms
    apart usually cross a quote before the strategy tries to move it.

### Bitget (spot and perpetual)

- **Mixed since 2026-12-13,** when the recorder began merging `books1`. In one
  minute of each of BTC, DOGE and LINK on 2026-12-26, 41 of 98 matched
  perpetual trades and 55 of 96 spot trades came after the drop of their level,
  by up to 7.5 ms.
- **Trades first before that.** Measured on live `BTCUSDT` spot and USDT-settled
  linear perpetual streams on 2026-12-07: `publicTrade` publishes with ~1 ms median
  venue lag (`outer_ts - T` p50 1 ms, p99 2–5 ms), while `books50` pushes
  incremental updates on a 20 ms cadence. Across 238 spot trades and 1,771
  perpetual trades over 25 s each, 100.0% arrived with `T >= last_book_ts`
  (0.0% after a book update stamped past the trade).
- **Depth.** 50 levels a side (`books50`), with zero-size updates for levels
  leaving depth; zero [locked (`best_bid == best_ask`) or crossed](../../trading-primer.md#7-quant-jargon-cheat-sheet)
  books across 3,155 spot packets and 3,875 perpetual packets in the 65 s
  validation recordings.
- **Book lead:** 10 ms.

### Bybit (spot and perpetual)

- **Trades first.** 502 of 523 matched spot BTCUSDT trades and 3,211 of 3,491
  perpetual ones came first; their changes followed within 31 ms.
- **Depth.** Those are 50-level recordings. Since 2026-10-29 the recorder
  merges depths, and the top of the book also changes every 10 ms.

### OKX (spot and swap)

- **Trades first.** All 399 matched spot BTC-USDT trades came first, and
  3,264 of 3,545 swap (OKX's name for perpetual futures) ones. Their changes
  followed within about 100 ms.
- **The other 281 swap matches** came 250 ms apart at the median: too slow to
  be the book leading rather than a cancel and a later trade at the same
  price.
- **Older recordings.** Before the `books` channel, recordings held five-level
  images; the simulator reads those as images.

### Lighter

- **Book first since 2026-12-13,** when the recorder began merging `ticker`.
  In two to four minutes of each of seven perpetuals on 2026-12-26, 1,164 of
  1,390 trades came after the drop of their level, by up to 13.7 ms.
- **Trades first before that.** 2,589 of 2,592 matched BTC trades came first,
  their changes within 143 ms.

### Extended

- **Merged 100 ms full book + 10 ms BBO.** Measured live on `BTC-USD` on
  2026-12-11: full book (`orderbooks/BTC-USD`, 100 ms) had lag p50 = 86 ms,
  p95 = 130 ms (1,461 bids / 4,512 asks); BBO (`orderbooks/BTC-USD?depth=1`,
  10 ms) had lag p50 = 76 ms, p95 = 76 ms.
- **Trade-vs-book ordering:** trades came first on 83% of 36,681 matched trades
  in the Tokyo recordings of 2026-12-23 and 2026-12-26. `trades_lead_the_book`
  is `false` on the live Engine, because subtracting trades barely improves the
  book.
- **The 5 ms lead is short.** It covers about 24% of the trades that came after
  the book; 50 ms would cover 69% and 100 ms 86%. A longer lead also explains
  more real cancels as trades, so it needs calibrating first. The 5 ms came from
  nine trades on 2026-12-11.
- **Book lead:** `5 ms` (`5_000_000` ns),
  [`crossing_spares_canceling`](level-venues.md#book-messages-that-cross-our-orders): `false`.

### Kalshi

In the Tokyo recordings of 2026-12-23 and 2026-12-26, the book showed about 75%
of 43,195 matched BTC and ETH perpetual trades first, nearly always by under
1 ms, so the **5 ms** lead covers them. Event markets have not been measured.

### Kraken (spot)

- **Trades first, on every pair recorded.** Of 439 matched trades across
  USDC/USD, BTC/USD, and ETH/USD, none came after the change that showed it,
  and none hit an already-empty level.
- **Timing.** Changes followed within 3.4 ms on USDC/USD, 22.2 ms on BTC/USD,
  and 6.0 ms on ETH/USD; 0.2 ms or less at the median.
- **Data.** Kraken has no MON market, so these are from USDC/USD on 2026-11-11
  from 05:29 UTC, and BTC/USD and ETH/USD the same day from 13:06
  ([Kraken](../../analysis/leading-trades.md#kraken)).
- **Depth.** BTC/USD and ETH/USD rest at the subscribed 1,000 levels a side,
  so on about a third of its book messages the recorder drops the level that
  fell out of depth and archives a removal for it. A replayed book matches the
  one it verified.

### Coinbase

- **Trades usually first** since the recorder took trades from Exchange
  `matches`. In 16 Tokyo recordings per market from 2026-12-23 and 2026-12-26,
  95% of matched BTC trades came first, 94% on ETH, 97% on SOL and 82% on MON.
- **The 100 ms lead covers most late trades.** After allowing for chance matches,
  about 4% of trades arrive after the book, within 200 ms. A 100 ms lead covers
  74% of those and 150 ms 92%. In `fal` on 2026-12-15 and 12-17 it was 2–8%,
  by market and day.
- **Book usually first before that,** on Advanced Trade `market_trades`. 436 of
  598 matched BTC-USD trades came after the change that showed them: by 14 ms at
  the median, and under 90 ms for 99 in 100. The other 162 came first, their
  changes up to 600 ms after.
- **Book lead:** 100 ms.

### Gate (spot and perpetual)

- **Mixed ordering; book leads in bursts.** Over 65 seconds on 2026-12-06 from
  23:07:59 UTC across `BTC_USDT` and `ETH_USDT` spot and USDT perpetuals, OBU
  (`ob.<PAIR>.50`, 20 ms cadence) stayed at ~47 ms median receive-minus-exchange
  delay while the trade stream lagged in bursts (up to 90 ms on spot and
  380-645 ms on perpetuals):
  - `GATE.BTCUSDT`: 299 trade-first vs 114 book-first (p95 book lead 162 ms;
    98 of 114 had `t_us > create_time_us`).
  - `GATE.ETHUSDT`: 79 trade-first vs 45 book-first (p95 book lead 136 ms;
    33 of 45 had `t_us > create_time_us`).
  - `GATE.BTCUSDTP`: 1,191 trade-first vs 1,167 book-first (p95 book lead
    148 ms; 1,086 of 1,167 had `t_us > create_time_us`).
  - `GATE.ETHUSDTP`: 406 trade-first vs 216 book-first (p95 book lead 120 ms;
    210 of 216 had `t_us > create_time_us`).
- **Depth.** 50 levels a side, with zero-size updates for levels leaving depth;
  zero locked or crossed books across all 13,974 packets.
- **Book lead:** 200 ms (covers p95 while avoiding misclassifying genuine
  cancels as shown trades during the 380-645 ms perp trade-lag tail on a 20 ms
  book).

### Hyperliquid

In the BTC recording, the book arrived about a tenth of a millisecond
before the trades for all 205 matched trades. The simulator allows a
**5 ms book lead on spot and perpetuals**.

The [Hyperliquid feed](../../venues/market-data/hyperliquid.md#simulation)
publishes best bid and offer (BBO) changes per block. Those changes share
a block timestamp with the trades. The simulator uses that timestamp to
match a delayed trade to a BBO change. The slower snapshots cover 20 levels
per side and can span multiple blocks, so the simulator uses receipt order
for reductions in those snapshots.

**HIP-4 outcomes have a 0 ms book lead.** They receive the slower snapshots
without the per-block BBO updates.

### Pendle LOB

Pendle's Socket.IO stream pushes full pure limit-order snapshots (`includeAmm = false`) every ~5 s, while limit-order fills settle on chain through `PendleLimitRouter.OrderFilledV2` and are observed over RPC (`PENDLE_LOB_FILLS_POLL_MS`, default 1 s). Across the checked-in 5-minute Monad recording (`2026-12-16`, `sUSDe` 18 decimals and `USDat` 6 decimals) and a 6-minute multi-chain live capture across 11 Ethereum markets plus Monad `sUSDe` (`2026-12-21`, 3,400 snapshots across 24 instruments, 0 on-chain fills in the 6-minute window; 23 fills observed over the preceding 8 hours on Ethereum), Pendle's Socket.IO server refreshes its cached clock roughly every 3 minutes, shifting every `PT` level upward and every `YT` level downward at fixed implied APY.

The simulator uses `QueueModel::PendleLob` (full images keyed by `0.001%` quantized implied-APY buckets) with `book_lead_ns = 0` (provisional) and `trades_lead_the_book = false` pending a longer multi-hour live capture with matched on-chain fills and Socket.IO depth drops.

On 24 and 25 December 2026 we also recorded raw Socket.IO images of 36 order books:

- **Images lag trades.** For 7 on-chain fills, the level dropped 1.7 to 21 s after the block, and up to three images in between still showed it whole. The simulator allows 30 s. Seven fills are few, so a longer lag is possible.
- **Levels of one image are not always priced together.** A large book is priced in batches, up to 2 s apart.
- **Small fills print deeper with 6 decimals.** Over 2,101 fills, prints of makers trading `YT` were up to 1.9 times `0.000001 / yt_price / size` worse than the maker's rate, and never more than 0.12 times better. Prints of makers trading `PT` were exact.

We also replayed real limit orders created between June and December 2026 on Ethereum, Monad and Arbitrum One, against books rebuilt from Pendle's order history and the on-chain fills. The simulator predicted the exact filled quantity for most of them, wherever it placed the order [among those at its rate](level-venues.md#pendle-lob-apy-keyed-levels):

| `level_queue_model` | Place at one rate | Filled orders with the exact quantity | Never-filled orders wrongly filled |
| --- | --- | --- | --- |
| `PowerQueue` (default) | Behind | 545 of 580 (94%) | 24 of 2,642 (0.9%) |
| `PendleFrontQueue` | In front | 555 of 580 (96%) | 29 of 2,642 (1.1%) |

Part of the remaining gap comes from how takers pick makers, which [the book does not show](../../venues/market-data/pendle-lob.md#what-the-book-does-not-show), and part from gaps in the rebuilt books.

### Polymarket

- **Book first.** Measured on two live 5-minute BTC Up/Down recordings on
  2026-12-11 (123 trades on `btc-updown-5m-1796976900` Up and 376 trades on the
  checked-in `POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172` recording): 90.2%
  and 94.7% of trades had an exact passive level reduction on the book *before*
  `last_trade_price` arrived (median `trade_rx - book_rx = 21.6 ms`, p90 =
  `39.5 ms`; see [Handling Leading Trades](../../analysis/leading-trades.md#polymarket)).
- **Depth.** Uncapped full book (`price_change` deltas + post-match `book` snapshots).
- **Book lead:** 50 ms.

### Phoenix Eternal

Measured 2026-12-22 over ~13.75 hours of live `wss://perp-api.phoenix.trade/v1/ws` recordings across five perpetual markets (`SOLUSDCP`, `BTCUSDCP`, `ZECUSDCP`, `NEARUSDCP`, `MSTRUSDCP`: 218,861 `l2Book` snapshots and 8,690 trades):

- **Trades first (100.0%).** Both `l2Book` and `trades` carry the Solana `slot`. Across all 8,690 trades, **8,690 / 8,690** arrived before the earliest `l2Book` snapshot at or after their slot (**0** book-first).
- **Exact passive-drop matches:** summing prints with `prev_book.slot < trade.slot <= cur_book.slot` at each passive price and keeping exact quantity drops yielded **3,960 / 3,960** trades-first matches (**0** book-first):
  - `SOLUSDCP`: 1,047/1,047 trades-first (median 377.5 ms, p90 592.6 ms, p99 752.6 ms)
  - `BTCUSDCP`: 1,143/1,143 trades-first (median 413.7 ms, p90 618.1 ms, p99 732.0 ms)
  - `ZECUSDCP`: 526/526 trades-first (median 402.4 ms, p90 611.0 ms, p99 732.7 ms)
  - `NEARUSDCP`: 790/790 trades-first (median 420.5 ms, p90 616.9 ms, p99 752.4 ms)
  - `MSTRUSDCP`: 454/454 trades-first (median 427.6 ms, p90 637.9 ms, p99 770.0 ms)
- **Backfill (`history/v1/`):** emits full top-50 end-of-slot `l2Book` snapshots after that slot's fills, preserving trades-first ordering.
- **Depth and queue model:** `images = true`, `book_lead_ns = 0`.

### QFEX

Measured 2026-12-12 on live `wss://mds.qfex.com` across `US100-USD`, `US500-USD`,
`CL-USD`, `GOLD-USD`, `SILVER-USD`, `NVDA-USD`, `TSLA-USD`, and `AAPL-USD`:

- **Trades first.** `level2` pulses a full 20-level snapshot every 500 ms
  (median `recv - venue` 119 ms), while `trade` prints in real time (median
  `recv - venue` 74 ms). All 11 observed trades arrived 167–497 ms before the
  next 500 ms `level2` image that reflected them.
- **Depth.** 20 levels a side (`images = true`).
- **Book lead:** 0 ms.

## Enabling another venue

- **Check how its trades are ordered against its book messages** first, as
  above.
- **Databento** (`mbp-1`/`cmbp-1` send only the best level, and `mbp-10` /
  `mbo` have no queue model wired in yet).

### Kraken Futures

On the [Unified capture](../../analysis/leading-trades.md#kraken-futures),
190 of 503 exact matches were book-first. The largest book lead in that
sample was 6 ms. Three recorder captures of PF_XBTUSD on 2026-12-20 gave
1,106 exact matches by venue timestamp, price, opposite side and size
(130, 645 and 331). In one batch, two buys of 0.0005 and 0.0368 BTC at
46,666 arrived 52.314 ms after their ask reductions. All other matched
trades followed by less than 1 ms, shared a receive timestamp, or led.

Allow up to 53 ms for the delayed prints. Match reductions by price,
resting side and venue timestamp. Two sells totaling 0.696 BTC at 46,631 arrived
20.636 ms after an unrelated 0.0214 BTC bid reduction. Their venue times
differed by 2.173 ms. Pairing them by receive time alone left 0.0214 BTC
of phantom liquidity until the matching bid updates arrived.

Only orders already resting when the reduction arrived can fill from
the matched quantity, including orders at better prices. The simulator
records the order sequence at the reduction to disambiguate equal receive
times. Prints consume the queue that was ahead at the first reduction in
the batch, in order. A later cancellation cannot expose a resting order
to an earlier print. For updates
without venue timestamps, combine successive reductions up to 6 ms apart.
The feed uses incremental levels (`images = false`). Minute images are
local replay seeds.

### EdgeX

In the [BTCUSDC capture](../../analysis/leading-trades.md#edgex), none
of 160 unique matches showed the reduction in an earlier millisecond.
Use incremental levels with zero book lead. The periodic snapshots are
local replay seeds. The measurement cannot distinguish sub-millisecond
ordering within a tie.

The separate 309-second recorder sample also had no book-first matches
at nanosecond resolution. Of 177 matches, 33 shared a read. In the
35-second Quoter fixture, four bid moves reached resting sells and four
ask moves reached resting buys. These eight passive fills come from book
crosses, with no additional fills from the 52 recorded trades.

## Ondo Perps

On 2026-12-21 we observed 99 prints across BTC, ETH, SOL, HYPE, NVDA
and SPCX. For each passive side and price, we summed prints by venue
time between consecutive images. For 36 prints their sum exactly matched
the depth reduction. Of these, 35 arrived before the image and one tied at
millisecond resolution. The largest trade lead was 271 ms. We excluded
ambiguous reductions and replenishments. Use `images = true` and
`book_lead_ns = 0`. Recheck on a larger sample if the feed changes.
