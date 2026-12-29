# Changelog

Changes to **monte**, grouped by [release](https://github.com/monad-xyz/monte/releases), newest first. Each heading gives the date the release was published, in Pacific time (PT).

Changes from before the first release, `v0.1.0`, are grouped by the day they merged. They are all part of `v0.1.0`.

---

## [v0.14.0](https://github.com/monad-xyz/monte/releases/tag/v0.14.0) (2026-12-28)

### Strategy & Runtime

#### Features
- **Breaking: [live fills](operations/live-strategies.md#output-files)** are now written to `<session_id>-fills.csv`, and `<session_id>-responses.csv` no longer has `fill` rows. Update scripts to read the fills file if it exists, and otherwise the `fill` rows in the responses file. The columns are the same ([#1361](https://github.com/monad-xyz/monte/pull/1361)).
- **[`baseline_edge_bps`](concepts/actors/README.md#edge-from-a-signal)** on a Quoter or Aggressor can now be a Signal, for example to quote wider when volatility rises. An invalid or negative value pulls the Quoter’s orders and stops new Aggressor orders. Nothing else limits the edge, so bound it with an `Expression` such as `clamp` ([#1315](https://github.com/monad-xyz/monte/pull/1315)).
- **[Markouts](core-workflow/build-a-strategy.md#fill-markouts-in-simulations)** now also score fills after 32, 64, 128, and 256 seconds, in simulations and live. Update LiveViewer along with your strategies. In short simulations, check `num_unmarked` first, since fills near the end have no long markouts ([#1368](https://github.com/monad-xyz/monte/pull/1368)).

#### Bug Fixes
- **[Order minimums](concepts/actors/README.md#order-size-rules-and-minimums)** on HelloTrade (5 USDC), Aftermath (1 USD), and Crystal (set by each market) are now applied live. Previously, strategies kept sending orders the venue refused, which could stop them on Aftermath and Crystal. Simulations now apply the HelloTrade and Aftermath minimums too, so results with small orders can change ([#1336](https://github.com/monad-xyz/monte/pull/1336)).
- **[Quoters in `modify` mode](concepts/order-management.md#modifies)** that set `order_reference_price` no longer resend a modify refused because its order is not live. Previously, they could repeat it until 50 rejects stopped the Strategy ([#1344](https://github.com/monad-xyz/monte/pull/1344)).

### Signals

#### Features
- **[`PriceForNotional`](signals/price-for-notional.md), [`PriceForSize`](signals/price-for-size.md), and [`PriceForRestingQuantity`](signals/price-for-resting-quantity.md)** accept `exclude_own_orders`, so a Strategy valued with one of them does not chase its own quotes. It is off by default ([#1348](https://github.com/monad-xyz/monte/pull/1348)).

#### Bug Fixes
- **[`ClockSampler`](core-workflow/signal-sampling.md#samplers)** now samples a tick exactly at `start_ts`. Previously, back-to-back runs and jobs split by day lost the row where they meet. Without warmup, that first row can be blank or unreliable. Update remote checkouts along with the client ([#1356](https://github.com/monad-xyz/monte/pull/1356)).

### Simulator

#### Features
- **[Fills from crossing books](concepts/simulator-fill-model/level-venues.md#turning-book-cross-fills-off)**, which happen when the book passes a resting order but no trade printed, are now counted in the summary as `num_book_cross_fills` and `book_cross_volume`. They can be most of a run’s fills. Set `fill_on_book_cross` to `false` to see how much a result depends on them. The default does not change ([#1346](https://github.com/monad-xyz/monte/pull/1346)).

#### Bug Fixes
- **[Batch simulations](concepts/execution-and-simulator-semantics.md#batch-and-multi-instrument-simulation)** now give each Strategy the same result as simulating it alone. Rerun old batches that mixed feeds or clocks, since their results may change. Some single runs with 0 ms latency change too ([#1334](https://github.com/monad-xyz/monte/pull/1334)).
- **[On-chain book snapshots](reference/market-data-spec/onchain-engine.md#snapshots)** now appear in replay only once the recorder had received them. Previously, a run could start with blocks that had not arrived yet. Update the recorders to get the fix. Existing recordings replay as before, and new ones can have no book for the first moments of a run without warmup ([#1357](https://github.com/monad-xyz/monte/pull/1357)).
- **[Runs that end in a recording gap](architecture/feed-validity.md)** now complete, and the summary lists the books still missing under `missing_books`. Previously, the whole result was rejected ([#1333](https://github.com/monad-xyz/monte/pull/1333)).

#### Performance Improvements
- **Batch simulations of Quoters** now skip idle cases when the cases use different valuations, separate bid and ask valuations, or `modify` mode. In benchmarks with 40 cases, run time fell by 8% to 49%. Batches that share one valuation barely change ([#1362](https://github.com/monad-xyz/monte/pull/1362)).

### Venues

#### Features
- **[Hyperliquid](venues/order-entry/hyperliquid.md)** now warns at startup when the account is in Unified or Portfolio margin mode, where cancels and post-only orders are slower. Switch the account to Manual (Standard) mode ([#1360](https://github.com/monad-xyz/monte/pull/1360)).

#### Bug Fixes
- **[HelloTrade](venues/order-entry/hellotrade.md#fills-and-fees)** trades that the venue cancels after reporting them are now taken back out of position, cash, and fees. Previously, one such trade stopped the Strategy and left its position unmanaged. When adding up fills, subtract the `fill_reversed` rows in the responses file ([#1350](https://github.com/monad-xyz/monte/pull/1350)).

### Tools

#### Features
- **[NATS authentication](operations/nats-server.md#authentication)** setup now includes every `monte-strategy-*` service by default, and `enforce` refuses to disconnect a running Strategy unless you pass `--force`. `prepare --rotate` is replaced by `--rotate-non-strategies` and `--rotate-strategies` ([#1347](https://github.com/monad-xyz/monte/pull/1347), [#1337](https://github.com/monad-xyz/monte/pull/1337)).

#### Bug Fixes
- **[LiveViewer](core-workflow/live-viewer/README.md#market-ladders)** now shows each level’s actual price in the expanded ladder, which was wrong for uneven pool books. A stopped Strategy no longer hides the fair value, and a late status no longer makes open orders look cancelled ([#1339](https://github.com/monad-xyz/monte/pull/1339)).

### Narrow fixes
- **[Historical sampling jobs](architecture/live-deployment-design.md#historical-jobs)** that are split by day now refuse `EndSampler`, which fired at the end of every day instead of once ([#1341](https://github.com/monad-xyz/monte/pull/1341)).
- **[Signal viewer](core-workflow/signal-viewer.md)** can now open traces with more than about 41,000 packets, and shows enough decimals for very cheap markets ([#1340](https://github.com/monad-xyz/monte/pull/1340)).
- **[Candle downloads](core-workflow/candle-replay.md)** now work for Hyperliquid markets listed in thousands, such as `kPEPE` ([#1342](https://github.com/monad-xyz/monte/pull/1342)).

---

## [v0.13.0](https://github.com/monad-xyz/monte/releases/tag/v0.13.0) (2026-12-27)

### Strategy & Runtime

#### Performance Improvements
- **Live trading and single-strategy simulations** skip change notifications for Signals that no Actor or PnL mark reads. In a simulation benchmark with 300 extra `Expression` Signals, run time fell by 14%. Small strategies see little change, and live trading was not measured ([#1330](https://github.com/monad-xyz/monte/pull/1330)).

### Signals

#### Features
- **[`RealizedApy`](signals/realized-apy.md)** is a new Signal for Pendle markets. It reports the annual yield a Pendle market’s underlying asset actually earned over a window you choose, to compare with the yield the market expects, from `ImpliedApy` ([#1322](https://github.com/monad-xyz/monte/pull/1322)).

#### Performance Improvements
- **Signals with a clock**, such as `EMA`, are no longer woken while their clock is idle. In signal sampling benchmarks with about 600 extra EMAs, run time fell by 30% to 32% ([#1319](https://github.com/monad-xyz/monte/pull/1319)).

### Simulator

#### Features
- **[Pendle maker rewards](venues/market-data/pendle-lob.md#maker-rewards)** can now be estimated for simulated limit orders. Set `maker_rewards` to what Pendle pays each side of the market per day, and the summary adds `maker_rewards_quote`, separate from `pnl`. The market’s `PENDLE` pool must be recorded ([#1323](https://github.com/monad-xyz/monte/pull/1323)).
- **[Rewards for holding Pendle `PT` or `YT`](venues/market-data/pendle.md#rewards-for-holding-pt-or-yt)** can now be estimated too. Set `holder_rewards` to the yearly rate per token, and the summary adds `holder_rewards_quote`, separate from `pnl` ([#1324](https://github.com/monad-xyz/monte/pull/1324)).
- **[Queue position calibration](concepts/simulator-fill-model/level-venue-measurements.md#queue-position-calibration)** is a new tool that compares the simulator’s queue estimates with real queues on venues that publish every order, such as KURU2. Fill rules and defaults do not change ([#1176](https://github.com/monad-xyz/monte/pull/1176)).

#### Bug Fixes
- **[Uniswap v3](venues/market-data/univ3.md#simulation) and [v4](venues/market-data/univ4.md#simulation) resting orders** no longer fill twice from one swap, or at prices the pool never reached. Rerun old results, especially with large orders: in a 4-hour replay with 50,000 MON orders, passive volume had been overstated by 53% ([#1313](https://github.com/monad-xyz/monte/pull/1313)).

#### Performance Improvements
- **Simulations on venues that send full book snapshots** run faster. In benchmarks on Phoenix, Ondo, Extended, and Coinbase, run time fell by 4% to 13% ([#1335](https://github.com/monad-xyz/monte/pull/1335)).

### Venues

#### Features
- **[Aster history](venues/market-data/cryptohftdata.md)** can now be downloaded free from CryptoHFTData, back to September 29, 2025, with `--exchange cryptohftdata`. Keep it in a separate archive from live recordings, and do not redistribute the data ([#1235](https://github.com/monad-xyz/monte/pull/1235)).
- **[Bullet history](venues/market-data/bullet.md#backfill-bullet_backfill)** from December 14, 2026 can now be downloaded from Bullet’s free archive with `--exchange bullet`. Its receive times are the exchange’s time plus a fixed delay, so do not use them to measure latency ([#1295](https://github.com/monad-xyz/monte/pull/1295)).

#### Bug Fixes
- **[Corrupt off-chain recordings](operations/host-tuning.md#segment-compaction)**, such as a segment damaged by a full disk, are now renamed to `.avro.corrupt`, and the rows before the damage are kept. Previously, the segment was retried forever and never registered or uploaded. Delete the `.corrupt` file once you have looked at it ([#1325](https://github.com/monad-xyz/monte/pull/1325)).
- **[Extended](venues/order-entry/extended.md#orders) and [Coinbase](venues/order-entry/coinbase.md#orders) IOC orders** refused for lack of liquidity now expire instead of counting as rejected orders, which can stop the Strategy. This is a precaution based on the venues’ docs, and has not been seen live ([#1320](https://github.com/monad-xyz/monte/pull/1320)).

#### Performance Improvements
- **Uniswap v3, v4, and Slipstream books** now redraw only the price levels an event changes. In simulation benchmarks, run time fell by 72% on Uniswap v3 and 77% on v4. Live feeds use the same code but were not measured ([#1326](https://github.com/monad-xyz/monte/pull/1326)).

### Narrow fixes
- **[Kalshi recorders](venues/market-data/kalshi.md#gaps-and-validity)** ignore repeated and old messages. Previously, one such message cleared every market’s book and requested new snapshots ([#1311](https://github.com/monad-xyz/monte/pull/1311)).
- **[Deployment](operations/deployment.md#update-a-host)** now uses a changed `repo_url` on the first deploy. Previously, that deploy fetched from the old repository, and failed if its address no longer answered ([#1338](https://github.com/monad-xyz/monte/pull/1338)).
- **[Aster recorders](venues/market-data/aster.md)** no longer log a false gap in trade IDs after dropping a liquidation-type trade. Recorded data does not change ([#1311](https://github.com/monad-xyz/monte/pull/1311)).

---

## [v0.12.0](https://github.com/monad-xyz/monte/releases/tag/v0.12.0) (2026-12-27)

### Signals

#### Features
- **[`BollingerBand`](signals/bollinger-band.md)** accepts an optional `min_std` Signal that sets a floor on the band width, so a one-tick move after a flat stretch no longer looks like a breakout ([#1304](https://github.com/monad-xyz/monte/pull/1304)).

#### Performance Improvements
- **Signal sampling** skips change notifications that no sampler or lookahead reads. In a benchmark with about 600 extra EMAs, run time fell by 5% to 9% ([#1310](https://github.com/monad-xyz/monte/pull/1310)).

### Simulator

#### Features
- **[Bullet simulations](venues/market-data/bullet.md#simulation)** are now supported for perpetual futures, using the level-based fill model. Order entry is still not supported ([#1275](https://github.com/monad-xyz/monte/pull/1275)).

#### Performance Improvements
- **Batch simulations** no longer run every case when a Signal that no case reads changes. In benchmarks with such a Signal, run time fell by 22% to 52% ([#1308](https://github.com/monad-xyz/monte/pull/1308)).

### Venues

#### Bug Fixes
- **[Binance USD-M books](venues/market-data/binance.md)** now apply fast depth updates that overlap the current book. The recorder mistook them for gaps and ignored most of the fast stream on busy markets. Expect more book updates, and compare message rates, storage, and Signal values before deploying the recorder ([#1306](https://github.com/monad-xyz/monte/pull/1306)).
- **[Aftermath](venues/order-entry/aftermath-perps.md) IOC and fill-or-kill orders** that find nothing to fill now expire. Previously, they counted as invalid orders, and three on one side stopped the Strategy ([#1316](https://github.com/monad-xyz/monte/pull/1316)).
- **[Hyperliquid](venues/order-entry/hyperliquid.md) recovery** can now settle a modify that was lost with the connection. Previously, it waited 30 seconds and then stopped the Strategy ([#1309](https://github.com/monad-xyz/monte/pull/1309)).

### Narrow fixes
- **[Binance USD-M recorders](venues/market-data/binance.md)** log fast depth gaps at most once a minute per market, so they no longer push other services’ logs out of the systemd journal ([#1305](https://github.com/monad-xyz/monte/pull/1305)).

---

## [v0.11.0](https://github.com/monad-xyz/monte/releases/tag/v0.11.0) (2026-12-27)

### Signals

#### Bug Fixes
- **[`AggressorTradeImpulse`](signals/aggressor-trade-impulse.md)** now groups live fills by the exchange’s time on 10 more feeds, including Gate, KuCoin, Crypto.com, and QFEX, as replay does. Previously, live values could count several orders as one, or one order as two ([#1296](https://github.com/monad-xyz/monte/pull/1296)).

#### Performance Improvements
- **Signal sampling** runs faster for specs that use a `TimeClock` and have no `SignalLookahead`. In benchmarks with 175 and 1,318 Signals, run time fell by 31% to 37% ([#1302](https://github.com/monad-xyz/monte/pull/1302)).

### Simulator

#### Features
- **[Pendle limit order fees](venues/market-data/pendle-lob.md#simulation)** can now follow the contract’s formula. In the instrument’s `fees_bps` entry, set `taker_per_year` to the market’s annual rate, such as `20.16`. Fills also settle in whole token units on markets with 6 decimals ([#1292](https://github.com/monad-xyz/monte/pull/1292)).
- **[`PendleFrontQueue`](concepts/simulator-fill-model/level-venues.md#pendle-lob-apy-keyed-levels)** puts simulated `PENDLELOB` orders ahead of others at the same rate. Compare it with the default, which puts them behind, to see how much a result depends on queue position ([#1291](https://github.com/monad-xyz/monte/pull/1291)).

#### Bug Fixes
- **[Recorded tick sizes](reference/config-schema.md#tick-sizes)** now also apply to Gate, Crypto.com, and KuCoin when `tick_sizes` is unset, so fills and PnL can change. A configured tick that is not a whole multiple of the recorded one stops the run ([#1297](https://github.com/monad-xyz/monte/pull/1297)).

### Venues

#### Features
- **[Uniswap v3 and v4](venues/market-data/univ4.md#using-pre-fee-prices)** now use pre-fee prices for books, trades, order limits, and fills. Add the pool fee to Aggressor thresholds, since limits no longer include it. Upgrade the recorder, consumers, and order entry together, deploy the updated executor, and regenerate derived samples and simulations ([#1192](https://github.com/monad-xyz/monte/pull/1192)).
- **[Bitget recordings](venues/market-data/bitget.md#recording-and-development)** now keep each depth channel separately, and live and replay readers merge them. Upgrade all readers before the recorder, since older ones can mistake a one-level snapshot for the whole book ([#1127](https://github.com/monad-xyz/monte/pull/1127)).
- **[Bitget, Crypto.com, and Extended recordings](architecture/recording.md)** now keep trades in the order the exchange sent them, and readers sort them. Upgrade all readers before the recorders, since older ones can report the wrong last price ([#1124](https://github.com/monad-xyz/monte/pull/1124)).

#### Bug Fixes
- **[Retail Price Improvement (RPI) trades](concepts/simulator-fill-model/level-venues.md#off-book-trades)** on Binance USD-M, Bitget, and KuCoin futures no longer affect the visible book. Binance trades of this kind were previously missing, while Bitget and KuCoin simulations can now show fewer passive fills. Update strategies and LiveViewer before the recorders, since older versions drop messages that contain these trades ([#1290](https://github.com/monad-xyz/monte/pull/1290), [#1278](https://github.com/monad-xyz/monte/pull/1278)).

#### Performance Improvements
- **Live trades that carry the exchange’s time** are parsed faster. In a synthetic benchmark, a message with one trade and 50 book changes took 3.7 µs instead of 15.1 ([#1301](https://github.com/monad-xyz/monte/pull/1301)).

### Narrow fixes
- **Signal sampling** handles a packet that arrives late when a time lookahead’s target falls before the previous one ([#1192](https://github.com/monad-xyz/monte/pull/1192)).

---

## [v0.10.0](https://github.com/monad-xyz/monte/releases/tag/v0.10.0) (2026-12-27)

### Simulator

#### Features
- **[`level_queue_model`](concepts/execution-and-simulator-semantics.md#moving-older-configs)** now takes `PowerQueue` or `RiskAverseQueue`, which hold their own parameters. Configs that set it as a string or set `level_cancel_ahead_exponent` are refused, including `--sim-config` files. Results do not change ([#1285](https://github.com/monad-xyz/monte/pull/1285)).
- **[`StressTest`](core-workflow/build-a-strategy.md#stress-test-simulator-settings)** runs every Strategy in a batch under several latency and queue settings, then compares their PnL ranges. Batch cases can also set their own `simulators` ([#1208](https://github.com/monad-xyz/monte/pull/1208)).

#### Bug Fixes
- **[Recorded tick sizes](reference/config-schema.md#tick-sizes)** now replace `default_tick_size` when `tick_sizes` is unset, so fills and PnL can change. A configured tick that is not a whole multiple of the recorded one stops the run. Correct it or remove it, and rerun old results before comparing them ([#1193](https://github.com/monad-xyz/monte/pull/1193)).
- **[Retail Price Improvement (RPI) trades](concepts/simulator-fill-model/level-venues.md#off-book-trades)** on Bybit and OKX now fill simulated orders priced better than the trade. Strategies that quote tighter than these trades will show more passive fills ([#1282](https://github.com/monad-xyz/monte/pull/1282)).
- **[Batch simulations](core-workflow/build-a-strategy.md)** no longer let one case’s deadline change the time-based Signals of another. Previously, a case could quote different prices than the same Strategy run alone ([#1287](https://github.com/monad-xyz/monte/pull/1287)).
- **Simulation runs** no longer fail with a fill count mismatch when they end before a fill reaches the Strategy. One such case could lose the summaries of a whole batch ([#1257](https://github.com/monad-xyz/monte/pull/1257)).

### Venues

#### Bug Fixes
- **[OKX](venues/order-entry/okx.md)** now cancels orders and stops the Strategy when the venue’s connection limit ends the `orders` stream. Previously, the Strategy kept quoting without seeing its fills ([#1288](https://github.com/monad-xyz/monte/pull/1288)).
- **[Atlas](venues/order-entry/atlas.md) recovery** cancels resting orders before looking up a lost one. Previously, an old quote could stay on the book for 75 seconds, until its cancel was too old to be accepted ([#1251](https://github.com/monad-xyz/monte/pull/1251)).
- **[Bybit](venues/order-entry/bybit.md) recovery** now finds orders cancelled just before a venue restart, which could previously stop the Strategy ([#1289](https://github.com/monad-xyz/monte/pull/1289)).

### Tools

#### Bug Fixes
- **[Daily manifests](operations/segment-pipeline.md)** now include segments indexed or uploaded late, such as backfills and funding, so other machines can find them. Reinstall the deployment scripts on existing hosts to apply the fix ([#1283](https://github.com/monad-xyz/monte/pull/1283)).

#### Performance Improvements
- **[Manifest uploads](operations/segment-pipeline.md)** send only new and changed files. Checking a catalog of 147,124 manifests took 23 seconds in a dry run, while an earlier full upload of 118,666 took over 4 hours ([#1281](https://github.com/monad-xyz/monte/pull/1281)).

### Narrow fixes
- **[EVM order entry](operations/live-strategies.md)** waits up to 5 seconds during shutdown for a replacement transaction that the node says it already knows. Previously, monte gave up at once, and later pending orders could still execute after shutdown ([#1274](https://github.com/monad-xyz/monte/pull/1274)).
- **[Extended](venues/market-data/extended.md)** recorders no longer stop before recording anything when they have nine or more markets ([#1255](https://github.com/monad-xyz/monte/pull/1255)).
- **[Lighter](venues/market-data/lighter.md) recorders** pace their WebSocket requests to stay within the venue’s rate limit, and wait out the limit before restarting ([#1294](https://github.com/monad-xyz/monte/pull/1294)).

---

## [v0.9.0](https://github.com/monad-xyz/monte/releases/tag/v0.9.0) (2026-12-26)

### Strategy & Runtime

#### Features
- **[`max_feed_silence_seconds`](concepts/strategies/config.md#max_feed_silence_seconds)** can be set for each feed in a Strategy’s `feed_settings`, for both live trading and simulation. Runtime `feed_overrides` still take precedence, and the top-level runtime map is deprecated ([#1261](https://github.com/monad-xyz/monte/pull/1261)).

#### Bug Fixes
- **[Signals that read past `max_book_depth_bps`](concepts/strategies/config.md#max_book_depth_bps)** now fail to load instead of changing value with the Strategy’s settings. Before restarting live Strategies, set `max_depth_bps` on `PriceForNotional` and `PriceForSize` for venues that trim books, or set `max_book_depth_bps` to 0. Simulation batches must also keep the same depth of each shared book ([#1271](https://github.com/monad-xyz/monte/pull/1271)).
- **[Silent feed recovery](architecture/feed-validity.md#silent-feeds)** now evaluates every Actor on the first valid update. Previously, a Strategy could stay unquoted after all its feeds went silent ([#1261](https://github.com/monad-xyz/monte/pull/1261)).

### Signals

#### Bug Fixes
- **[`PassiveOFIImpulse`](signals/passive-ofi-impulse.md) and [`BookActivityImpulse`](signals/book-activity-impulse.md)** no longer match trades against hidden orders, such as Retail Price Improvement (RPI) orders, to visible book changes. Compare old and new values before deploying models fitted on Bybit, or on OKX recordings with the RPI flag ([#1277](https://github.com/monad-xyz/monte/pull/1277)).

### Simulator

#### Features
- **[`latency_model`](concepts/execution-and-simulator-semantics.md#latency-parameters)** replaces the separate clock and latency settings, and older simulator configs are refused. Follow the [migration table](concepts/execution-and-simulator-semantics.md#moving-older-configs), add Lighter’s speed bumps to your latencies, and update [`--sim-config` files](operations/live-strategies.md#moving-older-sim-config-files) ([#1262](https://github.com/monad-xyz/monte/pull/1262)).
- **[Silent feeds](architecture/feed-validity.md#silent-feeds)** now make a simulated Strategy cancel its orders and wait, as in live trading. The default limit is 30 seconds off-chain and 90 seconds on-chain, so results can change for recordings with gaps ([#1261](https://github.com/monad-xyz/monte/pull/1261)).
- **[`RecordedVenue`](concepts/execution-and-simulator-semantics.md#recorded-latency)** replays measured order latency that varies over a run, including spikes that a fixed latency hides ([#1160](https://github.com/monad-xyz/monte/pull/1160)).
- **[`ignore_drawdown_limits`](core-workflow/build-a-strategy.md#compare-strategies-without-drawdown-limits)** keeps an early loss from ending a simulation, which makes Strategies easier to compare. Leave it off when checking the exact Strategy you plan to run live ([#1269](https://github.com/monad-xyz/monte/pull/1269)).

#### Bug Fixes
- **[`PENDLELOB`](venues/market-data/pendle-lob.md#simulation) simulations** now fill resting orders as the contracts do. Both `PENDLELOB` and [`PENDLE` AMM](venues/market-data/pendle.md#simulation) simulations now track consumed liquidity more accurately. Rerun earlier Pendle backtests, since their results are not comparable ([#1135](https://github.com/monad-xyz/monte/pull/1135)).

### Venues

#### Features
- **[Lighter](venues/order-entry/lighter.md)** accepts ECDSA API keys. Move to one before Lighter deprecates Schnorr keys on January 15, 2027 ([#1244](https://github.com/monad-xyz/monte/pull/1244)).

#### Bug Fixes
- **[OKX](venues/order-entry/okx.md) orders** now send `instIdCode`, which OKX requires on WebSocket requests. Without it, OKX refuses every order ([#1243](https://github.com/monad-xyz/monte/pull/1243)).
- **[Binance](venues/market-data/binance.md) and [Bitget](venues/market-data/bitget.md) books** no longer subtract trades that the book already shows, which can change Signal values and simulation results. Set [`trades_lead_the_book: true`](concepts/strategies/config.md#trades_lead_the_book) to replay monte recordings from before 2026-12-13 ([#1254](https://github.com/monad-xyz/monte/pull/1254)).
- **[QFEX](venues/order-entry/qfex.md)** keeps trading after a partial fill instead of stopping the Strategy ([#1248](https://github.com/monad-xyz/monte/pull/1248)).
- **[Polymarket](venues/order-entry/polymarket.md) IOC buys** now book the extra shares received when they fill below their limit, and spend whole cents as the venue requires. Both cases could stop the Strategy ([#1245](https://github.com/monad-xyz/monte/pull/1245), [#1260](https://github.com/monad-xyz/monte/pull/1260)).
- **[Polymarket](venues/order-entry/polymarket.md) accounting** now reads share balances on Protocol V2 markets, which previously appeared as zero ([#1246](https://github.com/monad-xyz/monte/pull/1246)).
- **[Lighter](venues/order-entry/lighter.md) cancels** are sent again when a refused new order in the same batch blocks them. Previously, the old quote could stay on the book until the Strategy shut down ([#1250](https://github.com/monad-xyz/monte/pull/1250)).
- **[Hyperliquid](venues/order-entry/hyperliquid.md)** no longer stops the Strategy when the final update of a partly filled IOC arrives before the order reply or during recovery ([#1247](https://github.com/monad-xyz/monte/pull/1247)).
- **[OKX books](venues/market-data/okx.md)** keep visible levels when RPI orders trade. Update the recorder to capture the RPI flag, since older recordings replay as before ([#1253](https://github.com/monad-xyz/monte/pull/1253)).
- **EVM private keys** no longer leave decoded copies in freed memory, where a core dump could expose them ([#1273](https://github.com/monad-xyz/monte/pull/1273)).

### Tools

#### Bug Fixes
- **[Market data quality checks](market-data-quality.md)** now warn instead of rejecting a day when its book was invalid for less than 60 seconds in total. Rebuild the scanner and rerun checks, since this and the change to Binance and Bitget books invalidate earlier approvals ([#1270](https://github.com/monad-xyz/monte/pull/1270), [#1254](https://github.com/monad-xyz/monte/pull/1254)).
- **[Binance funding collection](operations/data-backfill/README.md#perpetual-funding)** no longer withholds complete days around stock dividends ([#1259](https://github.com/monad-xyz/monte/pull/1259)).

### Narrow fixes
- **[EVM order entry](operations/live-strategies.md)** keeps tracking a transaction when the node answers that it already knows it. Previously, the transaction could still land after monte gave up on it ([#1197](https://github.com/monad-xyz/monte/pull/1197)).
- **[KURU2](venues/order-entry/kuru2.md)** retries chain reads that fail in transit for up to 10 seconds while settling an order with an unknown outcome, instead of stopping at the first failure ([#1265](https://github.com/monad-xyz/monte/pull/1265)).
- **[EdgeX](venues/order-entry/edgex.md)** reports known refusal codes as rejects instead of stopping the Strategy ([#1249](https://github.com/monad-xyz/monte/pull/1249)).
- **[Atlas](venues/order-entry/atlas.md)** leaves enough time to check the position after an order is lost in a disconnect, so one mismatch no longer stops the Strategy ([#1252](https://github.com/monad-xyz/monte/pull/1252)).
- **[Quoter](concepts/actors/quoter.md) levels** with a `level_spacing` such as 0.03 or 0.3 now land exactly on venue prices, which corrects their simulated queue position ([#1258](https://github.com/monad-xyz/monte/pull/1258)).
- **[Funding collection](operations/data-backfill/README.md#collection-health)** keeps QFEX days whose rates repeat only because of rounding. Its health check no longer fails on gaps older than a week ([#1263](https://github.com/monad-xyz/monte/pull/1263), [#1264](https://github.com/monad-xyz/monte/pull/1264)).
- **[Hourly market stats](operations/market-stats.md)** now read the whole book, so average spreads for large sizes rise on thin markets ([#1271](https://github.com/monad-xyz/monte/pull/1271)).

---

## [v0.8.0](https://github.com/monad-xyz/monte/releases/tag/v0.8.0) (2026-12-26)

### Strategy & Runtime

#### Features
- **Inventory adjustments** let Rust programs apply deposits, withdrawals, and transfers with `StrategyRuntime::adjust_position_for_instrument` without recording a fill ([#1136](https://github.com/monad-xyz/monte/pull/1136)).
- **Live feed health, NATS authentication, and Signal message types** are now public Rust APIs, so other programs can share them with monte ([#1181](https://github.com/monad-xyz/monte/pull/1181)).

#### Bug Fixes
- **[The Quoter](concepts/actors/quoter.md)** now reprices when the price moves by less than 1e-9. Stale quotes could stay up for several ticks on markets with very small ticks ([#1223](https://github.com/monad-xyz/monte/pull/1223)).

### Signals

#### Bug Fixes
- **[Remote signal sampling](core-workflow/signal-sampling.md#sample-on-a-research-host)** gives each run its own output, so overlapping runs no longer overwrite or delete each other’s samples ([#1214](https://github.com/monad-xyz/monte/pull/1214), [#1240](https://github.com/monad-xyz/monte/pull/1240)).

### Simulator

#### Features
- **[Pendle yield and maturity](core-workflow/build-a-strategy.md#yield-in-pendle-simulations)** count toward simulated PnL when you set `include_yield=True` ([#1163](https://github.com/monad-xyz/monte/pull/1163)).

#### Bug Fixes
- **[Relative output directories](core-workflow/build-a-strategy.md#outputs)** now work from any working directory. Previously, a simulation started outside the repo could return an earlier run’s results ([#1210](https://github.com/monad-xyz/monte/pull/1210)).

### Venues

#### Features
- **[Bybit funding](venues/order-entry/bybit.md)** now counts toward live Strategy PnL and drawdown limits, including payments settled during a disconnect. Other perpetual venues do not report live funding yet ([#1159](https://github.com/monad-xyz/monte/pull/1159)).
- **[Bullet](venues/market-data/bullet.md)** perpetual futures can be recorded and replayed for Signals. Order entry and simulation are not supported ([#1234](https://github.com/monad-xyz/monte/pull/1234)).

#### Bug Fixes
- **[Lighter](venues/market-data/lighter.md) books** no longer subtract trades that the book already shows, which can change Signal values and simulation results. Set [`trades_lead_the_book: true`](concepts/strategies/config.md#trades_lead_the_book) to replay monte recordings from before 2026-12-13 ([#1229](https://github.com/monad-xyz/monte/pull/1229)).
- **[Polymarket](venues/order-entry/polymarket.md) taker fills** across several prices are now booked at their average price ([#1133](https://github.com/monad-xyz/monte/pull/1133)).
- **[Binance USD-M](venues/order-entry/binance.md), [Bybit](venues/order-entry/bybit.md), and [Based](venues/order-entry/based.md) cancels** now wait for the fill when the venue says the order is already gone. Repeated cancels could previously shut down the Strategy ([#1241](https://github.com/monad-xyz/monte/pull/1241)).
- **[Uniswap v3](venues/order-entry/univ3.md) and [v4](venues/order-entry/univ4.md) IOCs** now expire when the pool has already passed their limit, and so does the unfilled part of a partial fill. Redeploy `MonteClmmExecutor` to get the first fix ([#1226](https://github.com/monad-xyz/monte/pull/1226), [#1228](https://github.com/monad-xyz/monte/pull/1228)).
- **Recorders** now exit after 60 seconds if a venue never answers the WebSocket handshake, so systemd can restart them. Previously, they could hang without logging anything ([#1230](https://github.com/monad-xyz/monte/pull/1230)).

### Tools

#### Bug Fixes
- **[Automatic OS upgrades](operations/deployment.md#automatic-restarts)** no longer restart `nats-server` when a shared library changes, which shut down every live Strategy. Run `hosts.py --execute` on existing hosts to apply the fix ([#1209](https://github.com/monad-xyz/monte/pull/1209)).
- **[Segment uploads](operations/segment-pipeline.md#segments-replaced-before-automatic-re-upload)** now send a replaced file again instead of leaving the old one in object storage. Segments replaced before this fix need a manual repair ([#1161](https://github.com/monad-xyz/monte/pull/1161), [#1211](https://github.com/monad-xyz/monte/pull/1211)).
- **[Remote backfills](operations/data-backfill/README.md)** no longer drop published segments from a day’s manifest when the local copy holds only part of that day ([#1212](https://github.com/monad-xyz/monte/pull/1212)).
- **[Market data quality checks](market-data-quality.md)** must be rerun after rebuilding the scanner, since the change to Lighter books invalidates earlier approvals ([#1229](https://github.com/monad-xyz/monte/pull/1229)).
- **[Binance funding collection](operations/data-backfill/README.md#perpetual-funding)** now handles stock dividends, which previously stopped collection for the affected markets ([#1150](https://github.com/monad-xyz/monte/pull/1150), [#1242](https://github.com/monad-xyz/monte/pull/1242)).

### Narrow fixes
- **[OKX](venues/order-entry/okx.md) and [Extended](venues/order-entry/extended.md) recovery** no longer times out in two cases. OKX assigns a fill during a reprice to the right order, and Extended finds old orders that ended during a disconnect ([#1141](https://github.com/monad-xyz/monte/pull/1141), [#1231](https://github.com/monad-xyz/monte/pull/1231)).
- **[Crystal](venues/order-entry/crystal.md)** no longer stops when rounding makes a fully filled IOC look slightly overfilled or underfilled ([#1147](https://github.com/monad-xyz/monte/pull/1147)).
- **[Kalshi](venues/order-entry/kalshi.md)** no longer stops the Strategy on the extra cancel report for a refused post-only order ([#1144](https://github.com/monad-xyz/monte/pull/1144)).
- **[Aftermath](venues/order-entry/aftermath-perps.md)** resumes trading after a gas top-up without a restart ([#1169](https://github.com/monad-xyz/monte/pull/1169)).
- **[QFEX simulations](venues/order-entry/qfex.md)** now refuse to modify partially filled orders, as the venue does ([#1227](https://github.com/monad-xyz/monte/pull/1227)).
- **[Databento](venues/market-data/databento.md)** recorders keep running when a record arrives late ([#1174](https://github.com/monad-xyz/monte/pull/1174)).
- **[Remote signal sampling](core-workflow/signal-sampling.md#samplers)** rejects `EndSampler` in sharded runs, which previously returned no row ([#1224](https://github.com/monad-xyz/monte/pull/1224)).
- **[Host installation](operations/deployment.md)** refuses a `monte.env` that points to an old spool directory, and creates the catalog directory that the market stats job needs ([#1157](https://github.com/monad-xyz/monte/pull/1157), [#1156](https://github.com/monad-xyz/monte/pull/1156)).
- **[Hourly market stats](operations/market-stats.md)** replace the separate `hourly_volume.py` report, which is removed. Use `hourly_market_stats.py` ([#1237](https://github.com/monad-xyz/monte/pull/1237)).
- **[LiveViewer](operations/deployment.md#liveviewer)** clears old log lines from open tabs when it restarts ([#1225](https://github.com/monad-xyz/monte/pull/1225)).

---

## [v0.7.0](https://github.com/monad-xyz/monte/releases/tag/v0.7.0) (2026-12-26)

### Signals

#### Features
- **[NumPy output](core-workflow/signal-sampling.md#npy-output)** is available for signal sampling with `--format npy`. Update research hosts before using it remotely ([#1219](https://github.com/monad-xyz/monte/pull/1219)).
- **[`read_sample_table`](core-workflow/signal-sampling.md#read-a-sample-table-in-python)** loads CSV or NumPy sample tables into pandas without dropping digits ([#1219](https://github.com/monad-xyz/monte/pull/1219)).

#### Bug Fixes
- **[The signal sampling cache](core-workflow/signal-sampling.md)** no longer returns another run’s rows after its table is replaced ([#1215](https://github.com/monad-xyz/monte/pull/1215)).

#### Performance Improvements
- **Sample tables** load faster as NumPy arrays: 7 ms instead of 855 ms for CSV in a benchmark with 180,000 rows and 22 columns ([#1219](https://github.com/monad-xyz/monte/pull/1219)).

### Simulator

#### Bug Fixes
- **[Simulated modifies](concepts/execution-and-simulator-semantics.md#do-fills-in-flight-reduce-the-replacement-size)** on OKX, Binance USD-M, and Based perpetuals now subtract fills that arrive in flight, which can change results ([#1203](https://github.com/monad-xyz/monte/pull/1203)).

### Tools

#### Features
- **[Signal profiling](core-workflow/profiling.md)** counts the packets that called each Signal and includes time-clock callbacks in timings ([#1217](https://github.com/monad-xyz/monte/pull/1217)).

#### Bug Fixes
- **[Market data quality checks](market-data-quality.md)** no longer reject sound recordings when trades briefly empty one side of a shallow book. Rebuild the scanner and rerun checks, since earlier approvals are no longer valid ([#1216](https://github.com/monad-xyz/monte/pull/1216)).

### Narrow fixes
- **[Hourly statistics](operations/market-stats.md)** no longer lose the whole day when one market’s download fails under `--keep-going` or a new market has no previous day ([#1213](https://github.com/monad-xyz/monte/pull/1213)).

---

## [v0.6.0](https://github.com/monad-xyz/monte/releases/tag/v0.6.0) (2026-12-25)

### Strategy & Runtime

#### Features
- **[Default PnL marks](concepts/strategies/README.md#default-pnl-mark)** now use the traded instrument’s own `Microprice` instead of the first Actor’s valuation. The Strategy pauses if no one else quotes on one side, so set `pnl_mark_signal` on thin books ([#1195](https://github.com/monad-xyz/monte/pull/1195)).
- **[Markouts](core-workflow/post-trade-analysis.md#fill-edge-vs-markouts)** now use `pnl_mark_signal` when set. Only compare markouts that use the same mark ([#1205](https://github.com/monad-xyz/monte/pull/1205)).

### Simulator

#### Features
- **[Simulation summaries](core-workflow/build-a-strategy.md#fill-markouts-in-simulations)** now include `max_drawdown`. Set `include_markouts=True` to also measure how prices move from 0 to 16 seconds after each fill, before and after trading fees ([#1186](https://github.com/monad-xyz/monte/pull/1186)).

### Venues

#### Features
- **[Gum](venues/market-data/gum.md)** perpetual futures can be recorded and replayed for Signals. Order entry and simulation are not supported ([#1130](https://github.com/monad-xyz/monte/pull/1130)).

### Tools

#### Features
- **[The data dashboard](operations/dashboard.md)** can switch between recording locations on the Availability page ([#1139](https://github.com/monad-xyz/monte/pull/1139)).
- **[Release notes](operations/deployment.md#releases)** group changes by topic and list each once ([#1196](https://github.com/monad-xyz/monte/pull/1196), [#1202](https://github.com/monad-xyz/monte/pull/1202)).

### Narrow fixes
- **[Binance](venues/order-entry/binance.md) and [Based](venues/order-entry/based.md) recovery** assigns missed fills to the correct order when an in-place modify took effect during a disconnect ([#1187](https://github.com/monad-xyz/monte/pull/1187)).
- **[The signal viewer](core-workflow/signal-viewer.md)** replays simulations with the Strategy’s `feed_settings` ([#1152](https://github.com/monad-xyz/monte/pull/1152)).

---

## [v0.5.0](https://github.com/monad-xyz/monte/releases/tag/v0.5.0) (2026-12-25)

### Signals

#### Features
- **[`PassiveOFIImpulse`](signals/passive-ofi-impulse.md)** now counts other tracked levels swept by a leading trade as passive cancellations even when the execution price is outside the tracked window ([#1184](https://github.com/monad-xyz/monte/pull/1184)).
- **[`BookActivityImpulse`](signals/book-activity-impulse.md)** measures liquidity added, canceled, and net within each packet across the best 1 to 20 levels, in total or per side. It excludes trades from cancellations by default ([#1184](https://github.com/monad-xyz/monte/pull/1184)).
- **[`EWCovariance`](signals/ew-covariance.md)** tracks how two Signals move together, with exponentially weighted covariance, correlation, regression slope, residual, and R² ([#1183](https://github.com/monad-xyz/monte/pull/1183)).
- **[`RollingRank`](signals/rolling-rank.md)** compares the latest value with a rolling window using percentile rank, quartiles, or distance from the median. Set `min_periods` to publish before the window fills ([#1182](https://github.com/monad-xyz/monte/pull/1182)).
- **[`Expression`](signals/expression.md)** adds 15 math functions, including `tanh`, `log1p`, `asinh`, `sigmoid`, and `softplus` ([#1179](https://github.com/monad-xyz/monte/pull/1179)).

#### Bug Fixes
- **[XGBoost conversion](core-workflow/fitting-a-model.md)** now applies dropout weights from `dart` models, which were previously ignored or caused the model to be refused ([#1173](https://github.com/monad-xyz/monte/pull/1173)).

### Simulator

#### Features
- **[`level_queue_model`](concepts/simulator-fill-model/level-venues.md#cancels)** can be set to `"risk_averse"` to test passive fills under a conservative queue assumption. It attributes unexplained cancellations to orders behind yours first, while the default remains `"power"` ([#1098](https://github.com/monad-xyz/monte/pull/1098)).

### Venues

#### Bug Fixes
- **[Default gas fee caps](operations/live-strategies.md)** on KURU2, Crystal, Uniswap v3, and Uniswap v4 now add 25% to `eth_gasPrice`, up to the existing ceiling. This keeps a small base fee increase from stopping the Strategy, and fixed caps are unchanged ([#1166](https://github.com/monad-xyz/monte/pull/1166)).
- **[QFEX](venues/order-entry/qfex.md)** keeps a partially filled order open so its remainder can still be canceled. Previously, any fill report closed the order locally while the rest stayed live at the venue ([#1164](https://github.com/monad-xyz/monte/pull/1164)).
- **[HelloTrade](venues/order-entry/hellotrade.md) taker fees** default to 4 bps instead of 2 in live trading and simulation, matching the current base tier ([#1148](https://github.com/monad-xyz/monte/pull/1148)).

#### Performance Improvements
- **Live Binance feeds** spend less time on large recorder book images they do not need. In a synthetic decoding benchmark with 5,000 levels per side, discarding an image and decoding the next update fell from 2.253 to 0.235 ms ([#1138](https://github.com/monad-xyz/monte/pull/1138)).

### Narrow fixes
- **[Polymarket](venues/order-entry/polymarket.md)** now recovers fills missed during a disconnect. Previously, recovery skipped them and could report a filled order as expired ([#1165](https://github.com/monad-xyz/monte/pull/1165)).
- **[Aftermath](venues/order-entry/aftermath-perps.md) and [EdgeX](venues/order-entry/edgex.md)** can start live trading in cases that previously failed. Aftermath accepts Sui account IDs without `RPC_URL`, and EdgeX reads the documented fill and position fields ([#1142](https://github.com/monad-xyz/monte/pull/1142), [#1143](https://github.com/monad-xyz/monte/pull/1143)).
- **[Binance](venues/order-entry/binance.md) recovery** no longer stalls when an order fills before its modify or Spot replacement is acknowledged ([#1146](https://github.com/monad-xyz/monte/pull/1146), [#1188](https://github.com/monad-xyz/monte/pull/1188)).
- **[Kalshi](venues/order-entry/kalshi.md)** limits reconciliation after a reconnect to 10 seconds. If time runs out or the connection drops again, it tries to cancel open orders and stops, so slow reads no longer leave orders resting for nearly a minute ([#1185](https://github.com/monad-xyz/monte/pull/1185)).
- **[KURU2](venues/order-entry/kuru2.md)** can cancel resting orders at shutdown after a trading key grant or revocation stops the Strategy. This does not apply when the revoked key is the one signing the cancellation ([#1167](https://github.com/monad-xyz/monte/pull/1167)).
- **[QFEX liquidations](venues/order-entry/qfex.md)** detected during recovery stop trading immediately, even if the connection goes silent. At startup, the adapter tries to cancel resting orders on the configured market before refusing to trade ([#1121](https://github.com/monad-xyz/monte/pull/1121)).
- **[Kraken](venues/order-entry/kraken.md) and [OKX](venues/order-entry/okx.md)** can resolve more unanswered requests after a disconnect. Kraken finds placements by client order ID, and OKX uses the limit price to confirm amendments that leave the size unchanged ([#1145](https://github.com/monad-xyz/monte/pull/1145), [#1189](https://github.com/monad-xyz/monte/pull/1189)).
- **Minimum order sizes** no longer block a Strategy from starting or quoting when floating-point rounding puts the venue minimum just above the configured quantity, as on OKX ([#1170](https://github.com/monad-xyz/monte/pull/1170)).
- **[Binance recorders](venues/market-data/binance.md)** keep recording when you add a market to a running recorder. Previously, Binance’s subscription reply stopped the JSON feeds ([#1168](https://github.com/monad-xyz/monte/pull/1168)).
- **Bybit** recovery no longer stops the Strategy when the account holds more than about 90 million base units ([#1132](https://github.com/monad-xyz/monte/pull/1132)).
- **Signal sampling** keeps updates to time-based Signals such as `Now` and `TimeLag` when a packet starts with an external scalar ([#1151](https://github.com/monad-xyz/monte/pull/1151)).
- **Dataset staging** from S3 reports missing days as needing a fallback instead of failing ([#1131](https://github.com/monad-xyz/monte/pull/1131)).
- **[LiveViewer](core-workflow/live-viewer/README.md)** shows gas balances and explorer links for the Strategy’s own chain and lets you retry a failed mode change ([#1175](https://github.com/monad-xyz/monte/pull/1175), [#1172](https://github.com/monad-xyz/monte/pull/1172)).
- **LiveViewer and the data dashboard** keep at least five significant digits for very low prices and no longer read markets such as `NVDAUSD` as quoted in AUSD ([#1154](https://github.com/monad-xyz/monte/pull/1154), [#1155](https://github.com/monad-xyz/monte/pull/1155)).
- **Deployment tools** show the failed command’s own error instead of only its exit status ([#1158](https://github.com/monad-xyz/monte/pull/1158)).
- **The local Docker sandbox** starts LiveViewer in read-only mode instead of exiting immediately ([#1171](https://github.com/monad-xyz/monte/pull/1171)).

---

## [v0.4.0](https://github.com/monad-xyz/monte/releases/tag/v0.4.0) (2026-12-24)

### Simulator

#### Bug Fixes
- **[Simulated fills](concepts/simulator-fill-model/level-venues.md)** now preserve queue depth and price-time priority when trade reports lag book updates on Kraken Futures, Hyperliquid, ATLAS, and Upbit. This prevents fills on orders that were ineligible when the trade occurred ([#1104](https://github.com/monad-xyz/monte/pull/1104)).

### Venues

#### Features
- **[Order recovery](architecture/overview.md)** now checks outstanding orders, fills, and positions or balances on 14 more venues, including Hyperliquid, Lighter, and QFEX ([#1100](https://github.com/monad-xyz/monte/pull/1100), [#1116](https://github.com/monad-xyz/monte/pull/1116)).
- **[Phoenix Eternal](venues/order-entry/phoenix.md)** supports live trading of USDC-settled perpetual futures on Solana using cross-margin subaccount `0`. You can also [record and backfill market data](venues/market-data/phoenix.md), sample Signals, and simulate Strategies ([#969](https://github.com/monad-xyz/monte/pull/969)).
- **[Hyperliquid](venues/order-entry/hyperliquid.md) and [Lighter](venues/order-entry/lighter.md)** can resolve missing placement replies after a disconnect. Hyperliquid can invalidate an unacknowledged batch and recheck fills, while Lighter uses transaction records to establish whether an order could still execute ([#1115](https://github.com/monad-xyz/monte/pull/1115), [#1120](https://github.com/monad-xyz/monte/pull/1120)).

---

## [v0.3.0](https://github.com/monad-xyz/monte/releases/tag/v0.3.0) (2026-12-23)

### Strategy & Runtime

#### Features
- **[Order reference prices](concepts/strategies/config.md#order-reference-price)** can now come from a Signal via `order_reference_price`, which sets the reference for price limits and the live cap on order value. If the configured Signal becomes unusable, the Strategy cancels working orders and blocks new ones for that instrument until it recovers ([#1123](https://github.com/monad-xyz/monte/pull/1123)).
- **[External risk controls](architecture/prod-strategy-architecture.md#independent-trading-holds)** can independently suspend trading in applications that embed Monte. Trading can resume only after every hold clears and the Strategy passes its risk and feed checks ([#1097](https://github.com/monad-xyz/monte/pull/1097)).

#### Bug Fixes
- **Drawdown checks** now pause trading when profit and loss (PnL) mark signals cannot value all starting or current positions. Another failure restarts the delay before trading can resume ([#1105](https://github.com/monad-xyz/monte/pull/1105)).
- **[Feed holds](architecture/feed-validity.md)** now trigger cancellation attempts across all instruments if a required book disappears after quoting starts. Actors continue receiving order events during the hold so they can account for fills ([#1088](https://github.com/monad-xyz/monte/pull/1088)).

### Signals

#### Bug Fixes
- **Signal sampling** now invalidates cached results when you change the fallback data root, `MARKET_DATA_COLO`, instrument metadata, or `DATA_DIR`. Older cache entries missing these settings are recomputed ([#1110](https://github.com/monad-xyz/monte/pull/1110)).

### Simulator

#### Bug Fixes
- **Remote simulations** now keep separate results when runs share an instrument and time window but use different Strategies, simulation settings, or market data ([#1109](https://github.com/monad-xyz/monte/pull/1109)).

### Venues

#### Features
- **Pendle [pool](venues/market-data/pendle.md) and [limit order book](venues/market-data/pendle-lob.md) recorders** now cover all nine supported chains, including BNB Smart Chain, X Layer, Robinhood Chain, and Plasma ([#1051](https://github.com/monad-xyz/monte/pull/1051)).
- **[HelloTrade funding](venues/market-data/hellotrade.md)** now supports backfill and simulation replay of settled rates and mark prices, including for delisted markets with archived definitions. Hourly funding collection moves to 20 minutes past the hour to allow for publication delays ([#1118](https://github.com/monad-xyz/monte/pull/1118)).
- **[Exchange metadata](architecture/recording.md)** now includes Lighter trade IDs and types, plus source channels and sequence information for Bitget, OKX, Gate, and KuCoin where available ([#1114](https://github.com/monad-xyz/monte/pull/1114)).
- **[On-chain backfills](architecture/recording.md)** can use MIP-16 to fetch logs and block headers for a fixed block range. Build the recorder with `--features mip16-backfill` to let the server size each page ([#1113](https://github.com/monad-xyz/monte/pull/1113)).

#### Bug Fixes
- **[Aftermath](venues/order-entry/aftermath-perps.md)** now counts fills that arrive after a cancel or replacement acknowledgment and reports expired orders at the first Sui checkpoint past expiry ([#1089](https://github.com/monad-xyz/monte/pull/1089), [#1090](https://github.com/monad-xyz/monte/pull/1090)).
- **[Extended](venues/order-entry/extended.md)** refreshes its automatic cancellation timer before processing queued commands so heavy traffic cannot cause unintended cancellations ([#1084](https://github.com/monad-xyz/monte/pull/1084)).
- **[Lighter](venues/market-data/lighter.md)** processes trades in ascending trade ID order in live trading and replay, so the last trade reflects the newest execution even with older recordings ([#1122](https://github.com/monad-xyz/monte/pull/1122)).

### Tools

#### Bug Fixes
- **[KURU2 onboarding](venues/order-entry/kuru2.md)** verifies externally signed grants with a finite lifetime and reports their expiry in UTC. Repeating onboarding for an existing grant leaves its expiry unchanged ([#1044](https://github.com/monad-xyz/monte/pull/1044)).

### Narrow fixes
- **[Kraken Futures](venues/order-entry/kraken-futures.md)** reports unmatched immediate-or-cancel orders as expired, so they no longer count toward the submit rejection limit ([#1092](https://github.com/monad-xyz/monte/pull/1092)).
- **`MonteClmmExecutor`** handles large token amounts during v4 cancellations and replacements without overflowing and rejects the zero address as owner or withdrawal recipient ([#972](https://github.com/monad-xyz/monte/pull/972)).
- **Lighter** can start alongside other venues while still rejecting reuse of the same account and API key index ([#1093](https://github.com/monad-xyz/monte/pull/1093)).
- **Bybit and Bitget** now accept order size increments greater than one in live trading and simulation ([#1096](https://github.com/monad-xyz/monte/pull/1096)).
- **Simulated Lighter orders** keep cancels and replacements in the original request queue while a fill or other final order event awaits delivery ([#1126](https://github.com/monad-xyz/monte/pull/1126)).
- **Hourly statistics** preserve full price precision unless you set `--price-decimals` and include instruments whose only segments are still uploading ([#1112](https://github.com/monad-xyz/monte/pull/1112), [#1111](https://github.com/monad-xyz/monte/pull/1111)).

---

## [v0.2.0](https://github.com/monad-xyz/monte/releases/tag/v0.2.0) (2026-12-23)

### Strategy & Runtime

#### Features
- **[Actors](concepts/actors/README.md)** now reevaluate when the best bid or ask price on their traded instrument changes, even if fair value holds steady. Valuation changes that reverse within one evaluation phase and changes to a value that stays invalid no longer wake an Actor ([#1074](https://github.com/monad-xyz/monte/pull/1074), [#1079](https://github.com/monad-xyz/monte/pull/1079)).
- **[Action records](operations/live-strategies.md)** identify the market data feed that triggered a decision in live trading, shadow mode, and strategy simulation. External feeds also supply packet identifiers when available ([#1049](https://github.com/monad-xyz/monte/pull/1049)).

#### Bug Fixes
- **Single-level Quoters** cancel stale quotes even when they cannot submit replacements ([#1046](https://github.com/monad-xyz/monte/pull/1046)).
- **Order status** no longer reverts to accepted when a late acknowledgment arrives after cancellation, fill, or expiry ([#1041](https://github.com/monad-xyz/monte/pull/1041)).

#### Performance Improvements
- **Order dispatch** reaches the venue sooner by deferring action records and order ID formatting, reusing request buffers, and reducing order lookups ([#1063](https://github.com/monad-xyz/monte/pull/1063), [#1065](https://github.com/monad-xyz/monte/pull/1065), [#1067](https://github.com/monad-xyz/monte/pull/1067), [#1078](https://github.com/monad-xyz/monte/pull/1078)).
- **Strategy decisions** use less CPU by updating only affected resting orders, reusing Actor buffers, and skipping order fingerprinting when no cooldowns are active ([#1069](https://github.com/monad-xyz/monte/pull/1069), [#1071](https://github.com/monad-xyz/monte/pull/1071), [#1075](https://github.com/monad-xyz/monte/pull/1075)).

### Signals

#### Features
- **[`Midpoint`](signals/midpoint.md) and [`BookField`](signals/book-field.md)** accept `exclude_own_orders: true` to remove the Strategy’s resting quantity before reading book levels. Validation and startup warn when a valuation can include the Strategy’s own quotes ([#1061](https://github.com/monad-xyz/monte/pull/1061)).
- **[Signal extensions](core-workflow/writing-a-new-signal.md)** can register a `SignalFactory` to share state within a Signal graph ([#1068](https://github.com/monad-xyz/monte/pull/1068)).

#### Performance Improvements
- **[Valuation formulas](architecture/packet-lifecycle.md)** can run once per packet in live trading, live simulation, and single-case replay when only the final value matters. In a four-hour replay, this reduced p90 decision latency from 22.30 to 19.46 µs (12.7%) ([#1081](https://github.com/monad-xyz/monte/pull/1081)).

### Simulator

#### Features
- **[Strategy simulation summaries](core-workflow/build-a-strategy.md)** include `num_actions` so you can compare activity across cases without counting action records ([#1048](https://github.com/monad-xyz/monte/pull/1048)).

### Venues

#### Features
- **[Order recovery](architecture/overview.md)** is now shared by [Extended](venues/order-entry/extended.md) and [Travix](venues/order-entry/travix.md), the first venues to use `RecoveryManager` and its order ledger. On reconnect, they reconcile orders, fills, and positions before trading resumes. Even when offsetting fills leave the position unchanged, recovery must account for every outstanding order ([#1070](https://github.com/monad-xyz/monte/pull/1070), [#1080](https://github.com/monad-xyz/monte/pull/1080), [#1083](https://github.com/monad-xyz/monte/pull/1083)).
- **[Aster](venues/market-data/aster.md)** supports recording and replaying USD-M perpetual futures depth and individual fills for signal sampling. Order entry and execution simulation remain disabled ([#1077](https://github.com/monad-xyz/monte/pull/1077)).
- **[Polymarket](venues/order-entry/polymarket.md) account heartbeats** run every five seconds by default. Set `enable_heartbeats: false` to opt out of automatic cancellation when heartbeats stop ([#1066](https://github.com/monad-xyz/monte/pull/1066)).

#### Bug Fixes
- **Aggressor IOC orders** now reach Binance, Coinbase, Kraken, Based, QFEX, Travix, and Kalshi without a local refusal ([#1056](https://github.com/monad-xyz/monte/pull/1056)).
- **Extended and [Travix](venues/order-entry/travix.md)** reconcile uncertain submissions before retrying ([#1045](https://github.com/monad-xyz/monte/pull/1045)).
- **Polymarket fills** now use the market’s taker fee schedule ([#1057](https://github.com/monad-xyz/monte/pull/1057)).
- **Bybit and Kalshi off-book trades** leave displayed depth and simulated queue positions unchanged ([#1040](https://github.com/monad-xyz/monte/pull/1040)).
- **Kalshi funding archives** follow each asset class’s US Eastern settlement schedule across daylight saving changes. Missing settlements block publication of incomplete archives and snapshots ([#1053](https://github.com/monad-xyz/monte/pull/1053), [#1076](https://github.com/monad-xyz/monte/pull/1076)).
- **[Backfills](operations/data-backfill/README.md)** publish only complete segments, even if a copy fails ([#1033](https://github.com/monad-xyz/monte/pull/1033)).

#### Performance Improvements
- **[Lighter](venues/order-entry/lighter.md)** refills its signing pool in the background so the order thread can keep processing requests during refills ([#1086](https://github.com/monad-xyz/monte/pull/1086)).

### Narrow fixes
- **Aster and Kalshi** now track book freshness separately from trades, so continuing trades cannot hide a stale order book ([#1077](https://github.com/monad-xyz/monte/pull/1077)).
- **Unmatched Polymarket IOC orders** expire without counting toward the submit rejection limit ([#1058](https://github.com/monad-xyz/monte/pull/1058)).
- **Sharded signal sampling** keeps `ClockSampler` rows that fall exactly on shard boundaries ([#1054](https://github.com/monad-xyz/monte/pull/1054)).
- **[Dataset staging](market-data-quality.md)** includes the segment starting at the dataset’s end ([#1055](https://github.com/monad-xyz/monte/pull/1055)).
- **KuCoin funding backfills** now finish when the first sync reaches an empty page before the contract’s first settlement ([#1052](https://github.com/monad-xyz/monte/pull/1052)).

---

## [v0.1.0](https://github.com/monad-xyz/monte/releases/tag/v0.1.0) (2026-12-22)

### Signals

#### Performance Improvements
- **Signal evaluation** runs faster by caching numeric values that downstream Signals read repeatedly ([#1047](https://github.com/monad-xyz/monte/pull/1047)).

### Simulator

#### Performance Improvements
- **Batch simulation** shares book depth across compatible cases, defers snapshots, reuses Signal notifications, and skips unchanged Quoter groups to reduce replay time ([#1017](https://github.com/monad-xyz/monte/pull/1017), [#1018](https://github.com/monad-xyz/monte/pull/1018), [#1037](https://github.com/monad-xyz/monte/pull/1037)).

### Venues

#### Bug Fixes
- **[Segment repair](operations/recorder-setup/repair.md)** now requires `MARKET_DATA_SEGMENT_SPOOL` when `finalize_market_data_files --apply` sets stop times from the last record. Set it to the recorder’s spool and pass `--unfinalized-only` on registered archives, or set it to `none` for an unregistered tree ([#1034](https://github.com/monad-xyz/monte/pull/1034)).

### Tools

#### Features
- **[Release builds](operations/deployment.md#releases)** package Linux x86-64 and Apple Silicon binaries with checksums and build attestations starting with `0.1.0` ([#790](https://github.com/monad-xyz/monte/pull/790), [#1039](https://github.com/monad-xyz/monte/pull/1039)).

### Narrow fixes
- **After a venue poll error**, the Strategy still accounts for events already received without sending more orders ([#1036](https://github.com/monad-xyz/monte/pull/1036)).
- **Reconnects** now tolerate failed recovery reads on Kalshi and Extended and a second connection loss during QFEX recovery ([#1027](https://github.com/monad-xyz/monte/pull/1027), [#1028](https://github.com/monad-xyz/monte/pull/1028), [#1029](https://github.com/monad-xyz/monte/pull/1029)).
- **[Kalshi](venues/order-entry/kalshi.md)** backs off before resubmitting when the exchange shard lacks funds or does not list the market ([#1030](https://github.com/monad-xyz/monte/pull/1030)).
- **Simulated cancels and modifies** for orders that ended during the early-fill window now receive refusals when the request reaches the simulated venue ([#1019](https://github.com/monad-xyz/monte/pull/1019)).
- **Replay coverage checks** recognize segment rotations at window boundaries. Suggested Tardis backfill commands preserve fractional seconds ([#1021](https://github.com/monad-xyz/monte/pull/1021), [#1022](https://github.com/monad-xyz/monte/pull/1022)).
- **Remote prefetch** fetches data beyond the simulation end when a negative `fill_delta_vs_md_ms` requires it ([#1026](https://github.com/monad-xyz/monte/pull/1026)).
- **Hyperliquid and Lighter recorders** discard trades from before a newly added market began recording ([#1035](https://github.com/monad-xyz/monte/pull/1035)).
- **[External feed](operations/external-feeds.md) manifests** now keep archives for different channels of the same market separate ([#1024](https://github.com/monad-xyz/monte/pull/1024)).
- **Databento and Pyth backfills** run without a segment spool ([#1032](https://github.com/monad-xyz/monte/pull/1032)).
- **Candle replay** rejects `ExternalScalar` instead of returning blank values for every row ([#1031](https://github.com/monad-xyz/monte/pull/1031)).
- **LiveViewer** shows balances in the Risk panel for accounts identified by a label or index ([#1025](https://github.com/monad-xyz/monte/pull/1025)).
- **Segment spool ingestion** reports a missing segment even when its sidecar is also missing ([#1023](https://github.com/monad-xyz/monte/pull/1023)).

---

## 2026-12-21

### Strategy & Runtime

#### Bug Fixes
- **Order handling** rejects post-only IOC orders before dispatch and processes resting orders in creation order. A Quoter now keeps its replacement order when the cancel is refused ([#956](https://github.com/monad-xyz/monte/pull/956), [#947](https://github.com/monad-xyz/monte/pull/947), [#928](https://github.com/monad-xyz/monte/pull/928)).
- **Submit stop thresholds** now exclude local reconnect refusals, including unsent [Lighter](venues/order-entry/lighter.md) placements still queued at disconnect ([#962](https://github.com/monad-xyz/monte/pull/962), [#963](https://github.com/monad-xyz/monte/pull/963)).

#### Performance Improvements
- **Single-instrument PnL calculations** run faster by reusing the mark price ([#978](https://github.com/monad-xyz/monte/pull/978)).

### Signals

#### Features
- **[`TreeEnsemble`](signals/tree-ensemble.md)** accepts an optional clock to control when it evaluates. Signal constructors now require Signal instances for dependencies ([#937](https://github.com/monad-xyz/monte/pull/937), [#944](https://github.com/monad-xyz/monte/pull/944)).
- **[`TimeLag`](signals/time-lag.md)** returns the last observation at or before a target time. **[`TradeImpactImpulse`](signals/trade-impact-impulse.md)** sums signed trade notional or price impact within a packet, with configurable size weighting ([#939](https://github.com/monad-xyz/monte/pull/939)).

#### Bug Fixes
- **Signal sampling** resolves renamed venues consistently in samplers, lookaheads, and inferred feeds. Remote backfills now require `--colo` before work starts ([#952](https://github.com/monad-xyz/monte/pull/952), [#950](https://github.com/monad-xyz/monte/pull/950)).

#### Performance Improvements
- **[`SignalSampling.run_many`](core-workflow/signal-sampling.md)** shares one replay across compatible sampling specs and reuses cached results for individual specs ([#1013](https://github.com/monad-xyz/monte/pull/1013)).
- **[Signal sampling](core-workflow/signal-sampling.md)** reduces memory use and CSV writing overhead by reusing row buffers and processing time lookaheads directly in the sample table ([#998](https://github.com/monad-xyz/monte/pull/998), [#999](https://github.com/monad-xyz/monte/pull/999), [#1005](https://github.com/monad-xyz/monte/pull/1005), [#1006](https://github.com/monad-xyz/monte/pull/1006)).
- **[Signal sampling](core-workflow/signal-sampling.md)** reuses formatted numeric columns when their values stay unchanged between clock samples, reducing CSV export time ([#1011](https://github.com/monad-xyz/monte/pull/1011)).
- **Trade impulse Signals** use less CPU by skipping resets on idle packets ([#979](https://github.com/monad-xyz/monte/pull/979)).

### Simulator

#### Features
- **[Perpetual funding](core-workflow/build-a-strategy.md#funding-in-perpetual-simulations)** is available in single and batch simulations. Set `include_funding=True` to apply historical settlements to PnL and drawdown when complete funding coverage is available ([#900](https://github.com/monad-xyz/monte/pull/900)).
- **Kalshi simulation** now models fills for Event and Perp contracts ([#936](https://github.com/monad-xyz/monte/pull/936)).
- **[Pendle V2 AMM](venues/market-data/pendle.md)** simulation supports IOC swaps against fee-inclusive PT and YT books, preserves consumed liquidity across curve redraws, and stops fills at maturity. Passive orders are unsupported ([#943](https://github.com/monad-xyz/monte/pull/943), [#981](https://github.com/monad-xyz/monte/pull/981)).
- **[Pendle LOB](venues/market-data/pendle-lob.md)** can record on-chain `OrderFilledV2` fills. Simulation tracks queue position by implied APY so price changes from time decay preserve priority ([#957](https://github.com/monad-xyz/monte/pull/957)).

#### Bug Fixes
- **Simulated order events** now reach strategies at their scheduled times, even between market data packets. Strategies can respond before the next book update ([#996](https://github.com/monad-xyz/monte/pull/996)).

#### Performance Improvements
- **[Avro block caching](core-workflow/profiling.md)** can speed up repeated signal sampling and simulation runs by reusing decompressed blocks. Set `MONTE_AVRO_BLOCK_CACHE` to a private, trusted local directory to enable caching ([#1014](https://github.com/monad-xyz/monte/pull/1014)).
- **Avro replay** decodes common KURU1, KURU2, Hyperliquid, Databento, Tardis, and Pyth records directly to speed up replay ([#1000](https://github.com/monad-xyz/monte/pull/1000), [#1003](https://github.com/monad-xyz/monte/pull/1003)).
- **Batch simulation** runs faster by sharing feed checks, warmup, Actor valuation checks, and PnL marks across cases and reusing unchanged PnL metrics ([#961](https://github.com/monad-xyz/monte/pull/961), [#970](https://github.com/monad-xyz/monte/pull/970), [#975](https://github.com/monad-xyz/monte/pull/975), [#976](https://github.com/monad-xyz/monte/pull/976), [#1007](https://github.com/monad-xyz/monte/pull/1007)).
- **Venue-time simulation** streams traded feeds in bounded windows to reduce memory use in single and batch runs ([#1001](https://github.com/monad-xyz/monte/pull/1001)).
- **Batch replay** reduces CPU use by caching deadlines and skipping idle order processing, venue polls, and unchanged Quoter decisions ([#964](https://github.com/monad-xyz/monte/pull/964), [#965](https://github.com/monad-xyz/monte/pull/965), [#966](https://github.com/monad-xyz/monte/pull/966), [#971](https://github.com/monad-xyz/monte/pull/971), [#977](https://github.com/monad-xyz/monte/pull/977), [#1004](https://github.com/monad-xyz/monte/pull/1004)).
- **Batch simulation on clock ticks** runs faster by checking once whether all Quoters would hold their quotes and skipping redundant strategy cycles ([#1012](https://github.com/monad-xyz/monte/pull/1012), [#1015](https://github.com/monad-xyz/monte/pull/1015)).
- **Hyperliquid replay** processes size changes faster by updating the best level in place when its price stays the same ([#1008](https://github.com/monad-xyz/monte/pull/1008)).

### Venues

#### Features
- **[Hyperliquid](venues/order-entry/hyperliquid.md)** can trade for a sub-account or vault via `vault_address`. Delayed open updates no longer reopen partially filled IOC orders ([#938](https://github.com/monad-xyz/monte/pull/938), [#942](https://github.com/monad-xyz/monte/pull/942)).

#### Bug Fixes
- **[Lighter](venues/order-entry/lighter.md)** processes order updates from both connections during renewal and counts each fill once ([#982](https://github.com/monad-xyz/monte/pull/982)).

### Tools

#### Features
- **[Offline market data validation](market-data-quality.md)** checks recordings before replay and stages the approved files for reuse ([#968](https://github.com/monad-xyz/monte/pull/968)).
- **Nix users** can run `nix develop` for a reproducible development shell or `nix build` to build release binaries ([#919](https://github.com/monad-xyz/monte/pull/919)).

#### Bug Fixes
- **[Recorder deployment](operations/deployment.md)** keeps each recorder’s `extra_env` settings separate. Before installing with segment compaction enabled, remove `MARKET_DATA_SEGMENT_SPOOL` and `AVRO_ZSTD_LEVEL` from the shared `monte.env` ([#989](https://github.com/monad-xyz/monte/pull/989)).
- **[Signal Viewer](core-workflow/signal-viewer.md)** accepts `--colo` with `--source-from-cloud` and fetches displayed books and warmup data ([#992](https://github.com/monad-xyz/monte/pull/992)).

#### Performance Improvements
- **Post-trade CSV export** spends less time formatting repeated numeric values across rows ([#1002](https://github.com/monad-xyz/monte/pull/1002)).

### Narrow fixes
- **Batch cases** retain the default book depth when another case requests a tighter limit and see time-based Signal changes triggered by another case’s deadline ([#986](https://github.com/monad-xyz/monte/pull/986), [#987](https://github.com/monad-xyz/monte/pull/987)).
- **Cancel retries** wait 250 ms after a local reconnect refusal. These refusals no longer count toward the cancel rejection limit ([#983](https://github.com/monad-xyz/monte/pull/983)).
- **[HelloTrade](venues/order-entry/hellotrade.md)** treats error `4035` as a rate limit and backs off without counting it toward submit or cancel rejection limits ([#984](https://github.com/monad-xyz/monte/pull/984)).
- **[`WeightedEMA`](signals/weighted-ema.md)** holds its last value through zero-weight samples, preventing drift during long gaps between trades ([#985](https://github.com/monad-xyz/monte/pull/985)).
- **Single-strategy simulations** skip unused instruments in the replay configuration, avoiding a startup feed error ([#988](https://github.com/monad-xyz/monte/pull/988)).
- **Signal Viewer** removes rejected and expired orders from the book ([#993](https://github.com/monad-xyz/monte/pull/993)).
- **Tardis prefetch** verifies fallback coverage through replay and includes `--catalog-root` in the suggested backfill command so the next run can find the data ([#994](https://github.com/monad-xyz/monte/pull/994)).
- **The Kalshi recorder** now honors `MARKET_DATA_BUSY_POLL` and `MARKET_DATA_PIN_CPU` ([#990](https://github.com/monad-xyz/monte/pull/990)).
- **Market stats** now store hourly base volume to eight decimal places by default, preserving fractional trades ([#991](https://github.com/monad-xyz/monte/pull/991)).

---

## 2026-12-20

### Signals

#### Features
- **[`Expression`](signals/expression.md)** adds `floor()` and `mod()`. The XGBoost importer now accepts 2.1 scalar trees with `size_leaf_vector=1` ([#920](https://github.com/monad-xyz/monte/pull/920), [#921](https://github.com/monad-xyz/monte/pull/921)).

### Simulator

#### Features
- **[Submit latency](concepts/execution-and-simulator-semantics.md#latency-parameters)** can be set separately for ALO and non-ALO orders with `alo_submit_latency_ms` and `non_alo_submit_latency_ms`. Use `submit_latency_ms` for a shared delay ([#927](https://github.com/monad-xyz/monte/pull/927)).
- **Level fills** now cover ATLAS, Based, CDC, KuCoin, Travix, and Upbit ([#923](https://github.com/monad-xyz/monte/pull/923)).

#### Bug Fixes
- **Queue estimates** reset on book loss. Delayed trades can only match a displayed reduction against orders already resting when the reduction arrived ([#924](https://github.com/monad-xyz/monte/pull/924)).

### Venues

#### Features
- **[EdgeX](venues/order-entry/edgex.md) and [Ondo Perps](venues/order-entry/ondo.md)** now support market data and order entry for EdgeX V2 USDC perpetuals and Ondo USD perpetuals ([#931](https://github.com/monad-xyz/monte/pull/931), [#932](https://github.com/monad-xyz/monte/pull/932)).
- **[Kraken Futures](venues/order-entry/kraken-futures.md)** now supports market data and order entry for linear perpetuals ([#918](https://github.com/monad-xyz/monte/pull/918)).
- **[Lighter](venues/order-entry/lighter.md)** can route maker and taker orders through separate API keys. Startup validation rejects a maker-only key configured for general use ([#926](https://github.com/monad-xyz/monte/pull/926), [#930](https://github.com/monad-xyz/monte/pull/930)).

#### Bug Fixes
- **Hyperliquid recovery** handles identical modifies without guessing which order received a fill ([#922](https://github.com/monad-xyz/monte/pull/922)).

---

## 2026-12-19

### Strategy & Runtime

#### Features
- **Order action records** now include `post_only` ([#915](https://github.com/monad-xyz/monte/pull/915)).

#### Bug Fixes
- **Shutdown** now forwards `cancel_all` to each venue and runs worker sweeps for unresolved orders ([#858](https://github.com/monad-xyz/monte/pull/858)).

### Signals

#### Features
- **[`Accumulator`](signals/accumulator.md)** accepts `invalid_as_zero=False` to keep the total invalid until reset after a missing or invalid observation. The default still treats invalid values as zero ([#904](https://github.com/monad-xyz/monte/pull/904)).

#### Bug Fixes
- **`EMA` and `BollingerBand`** are more numerically stable ([#903](https://github.com/monad-xyz/monte/pull/903)).

#### Performance Improvements
- **Signal evaluation** runs faster when band, trade, or `PassiveOFIImpulse` outputs share calculations ([#910](https://github.com/monad-xyz/monte/pull/910), [#911](https://github.com/monad-xyz/monte/pull/911)).

### Simulator

#### Features
- **Venue time** is available on Lighter and wherever replay supplies venue timestamps ([#916](https://github.com/monad-xyz/monte/pull/916), [#917](https://github.com/monad-xyz/monte/pull/917)).

#### Performance Improvements
- **Strategy simulation** uses less memory by streaming venue-time replay ([#909](https://github.com/monad-xyz/monte/pull/909)).

### Venues

#### Features
- **Recorders** can reconnect WebSockets in process ([#908](https://github.com/monad-xyz/monte/pull/908)).

### Tools

#### Bug Fixes
- **Data Dashboard** groups pool and namespaced instruments by base asset. Signal Viewer restores the scroll position in dense ladders ([#897](https://github.com/monad-xyz/monte/pull/897), [#898](https://github.com/monad-xyz/monte/pull/898)).

---

## 2026-12-18

### Signals

#### Bug Fixes
- **[`PassiveOFIImpulse`](signals/passive-ofi-impulse.md)** now matches trades to book reductions at the execution price ([#901](https://github.com/monad-xyz/monte/pull/901)).

### Venues

#### Features
- **[KURU2](venues/order-entry/kuru2.md)** accepts a relay fee override per submission ([#895](https://github.com/monad-xyz/monte/pull/895)).

#### Bug Fixes
- **Hyperliquid** ignores delayed open updates for fully filled orders ([#907](https://github.com/monad-xyz/monte/pull/907)).
- **Recording and replay** preserve recorded quantities through live JSON decoding ([#848](https://github.com/monad-xyz/monte/pull/848)).

---

## 2026-12-17

### Strategy & Runtime

#### Features
- **[Feed settings](concepts/strategies/config.md)** accept `requires_book: false` so a Strategy can quote while that feed’s book is unseeded or crossed. The default remains `true` ([#875](https://github.com/monad-xyz/monte/pull/875)).
- **Actor inputs** now expose `remaining_quantity` and `filled_quantity` on `RestingOrder`. `BookEvent` carries the timestamp of the last applied book update ([#877](https://github.com/monad-xyz/monte/pull/877), [#876](https://github.com/monad-xyz/monte/pull/876)).

#### Bug Fixes
- **Quoter** skips repricing in all modes when the quote is unchanged ([#890](https://github.com/monad-xyz/monte/pull/890)).
- **Feed gap recovery** requires a book update before the Strategy resumes. A trade alone can no longer release the hold ([#891](https://github.com/monad-xyz/monte/pull/891)).

### Simulator

#### Bug Fixes
- **[Simulation latency](concepts/execution-and-simulator-semantics.md#latency-parameters)** now requires explicit submit and cancel delays. Set `submit_latency_ms` and `cancel_latency_ms` in existing configs that relied on defaults ([#864](https://github.com/monad-xyz/monte/pull/864)).

### Venues

#### Features
- **[Bitget](venues/order-entry/bitget.md)** now supports native UTA v3 order entry for USDT perpetuals ([#892](https://github.com/monad-xyz/monte/pull/892)).
- **[Hyperliquid](venues/order-entry/hyperliquid.md)** lets operators configure how to handle a refusal to arm the dead-man’s switch ([#867](https://github.com/monad-xyz/monte/pull/867)).
- **[Pendle Limit Order Book](venues/market-data/pendle-lob.md)** records off-chain PT and YT limit books under `PENDLELOB`, separately from on-chain AMM depth ([#873](https://github.com/monad-xyz/monte/pull/873)).

#### Bug Fixes
- **Recording downloads** now fetch the segments listed in the manifest returned by `fetch-partition`. Signal sampling keys cached partitions by the persisted venue ([#883](https://github.com/monad-xyz/monte/pull/883), [#887](https://github.com/monad-xyz/monte/pull/887)).
- **Binance USD-M** accepts `TRADIFI_PERPETUAL` contracts. Venue adapters validate asset symbols before resolving markets ([#847](https://github.com/monad-xyz/monte/pull/847), [#878](https://github.com/monad-xyz/monte/pull/878)).

---

## 2026-12-16

### Venues

#### Features
- **Kalshi** added [market data](venues/market-data/kalshi.md) and [order entry](venues/order-entry/kalshi.md) for binary Event and Perp markets ([#862](https://github.com/monad-xyz/monte/pull/862)).

#### Bug Fixes
- **[Hyperliquid](venues/order-entry/hyperliquid.md)** backs off recovery reads and retries position queries separately ([#868](https://github.com/monad-xyz/monte/pull/868)).
- **[Binance](venues/market-data/binance.md)** restarts the recorder when a connection sends no data and labels live minute images as recorder snapshots ([#866](https://github.com/monad-xyz/monte/pull/866), [#870](https://github.com/monad-xyz/monte/pull/870)).

### Tools

#### Bug Fixes
- **Live Viewer** classifies namespaced markets by their final symbol ([#855](https://github.com/monad-xyz/monte/pull/855)).

---

## 2026-12-15

### Strategy & Runtime

#### Features
- **[Headless Signal runner](operations/signal-runner.md)** runs a live Signal graph without a Strategy or Actors. `monte_signal_runner` publishes named outputs to stdout, TCP, or NATS ([#775](https://github.com/monad-xyz/monte/pull/775)).
- **[Feed configuration](concepts/strategies/config.md)** now applies `feed_settings` consistently across live trading, signal sampling, and strategy simulation. Runtime `feed_overrides` can change individual settings per instrument ([#774](https://github.com/monad-xyz/monte/pull/774)).

### Simulator

#### Features
- **[Historical candle replay](core-workflow/candle-replay.md)** now imports closed OHLCV candles from Binance, Bybit, OKX, and Hyperliquid. Sample [`CandleField`](signals/candle-field.md) once per completed candle and simulate fills at the next open with volume limits, slippage, and fees ([#780](https://github.com/monad-xyz/monte/pull/780)).

#### Bug Fixes
- **Multi-instrument simulation** regained regression coverage for a shared global position across `HYPERLIQUID.MONUSDCP` and `LIGHTER.MONUSDCP` using overlapping recordings from both venues ([#852](https://github.com/monad-xyz/monte/pull/852)).

### Venues

#### Features
- **[Pendle V2](venues/market-data/pendle.md)** now publishes paired PT and YT books and trades on Monad. [`TimeToExpiry`](signals/time-to-expiry.md) measures remaining time to maturity, and [`ImpliedApy`](signals/implied-apy.md) converts PT or YT prices to annualized yields. Signal Viewer sums quantities at the same displayed price ([#853](https://github.com/monad-xyz/monte/pull/853)).
- **[External feeds](operations/external-feeds.md)** can publish books, trades, and scalar values over NATS. Read scalar values with [`ExternalScalar`](signals/external-scalar.md) and archive feeds to Avro with `envelope_archiver` for replay ([#772](https://github.com/monad-xyz/monte/pull/772)).
- **[On-chain recorders](operations/recorder-setup/chain-event-stream.md)** can now follow a push-based chain event stream over TCP or a Unix socket and use RPC to recover missing finalized blocks or incomplete logs ([#773](https://github.com/monad-xyz/monte/pull/773)).

#### Bug Fixes
- **[Hyperliquid pipelined modifies](venues/order-entry/hyperliquid.md)** now reuse the same client order ID across a chain of modifies. The adapter matches replies and fills by venue order ID to determine which quote remains live when replies arrive out of order ([#854](https://github.com/monad-xyz/monte/pull/854), [#856](https://github.com/monad-xyz/monte/pull/856)).
- **Hyperliquid recovery** now keeps exposure reserved for unresolved orders ([#863](https://github.com/monad-xyz/monte/pull/863)).
- **[Polymarket NEX support](venues/order-entry/polymarket.md)** now covers partial fills, deferred cancellations, and settlement retries. The adapter tracks trades marked `FAILED` until NEX confirms settlement. Feed subscribers resubscribe after sequence gaps or publisher restarts and reject stale recovery snapshots ([#857](https://github.com/monad-xyz/monte/pull/857)).

#### Performance Improvements
- **Feed updates** run faster with a single price-level lookup per order update, and Hyperliquid replay avoids allocations when decoding trade hashes and user addresses. Python research tools also concatenate CSV shards faster and batch upload progress writes ([#837](https://github.com/monad-xyz/monte/pull/837)).

---

## 2026-12-14

### Signals

#### Performance Improvements
- **Parallel sharded sampling** can speed up historical dispatch and remote signal sampling. Set `max_workers` or `--max-workers` to run shards concurrently with upfront prefetching and deterministic shard ordering ([#841](https://github.com/monad-xyz/monte/pull/841)).

### Simulator

#### Performance Improvements
- **Replay, simulation, and sampling performance** improved by reusing thread-local zstd decoders across Avro blocks, decoding Tardis payloads by Avro union branch index, replacing `O(N^2)` lookahead scans in `signal_sampling` with FIFO queues and min-heaps, and adding `O(1)` uncrossed fast paths in `LevelBook` ([#835](https://github.com/monad-xyz/monte/pull/835)).
- **KURU2 replay performance** improved with a compact KURU2 replay projection that parses numeric strings directly and skips unused columns. Release builds now use `lto = "thin"` and guard `Feed::apply_book_update_uncrossed` with `touch_may_cross()` ([#836](https://github.com/monad-xyz/monte/pull/836)).

### Venues

#### Features
- **Hyperliquid HIP-4 outcomes**: Added [market data](venues/market-data/hyperliquid.md), replay, simulator, and [order entry](venues/order-entry/hyperliquid.md) support for HIP-4 binary outcomes (`HYPERLIQUID.OUTCOME.<ID>_<SIDE>`), including `outcomeMeta` resolution, `l2`-only book recording, `spotClearinghouseState` share-position reconciliation, `(0, 1)` probability price bounds, and `1.0 USDC` minimum notional checks ([#823](https://github.com/monad-xyz/monte/pull/823), [#829](https://github.com/monad-xyz/monte/pull/829)).
- **Testnet support & EVM chain registry**: Unified venue `NetworkConfig` (`mainnet` / `testnet`), added a shared EVM chain registry with `Monad Testnet` (`10143`) and fail-fast `eth_chainId` verification, documented testnet workflows in the [testnet guide](operations/testnets.md) ([#833](https://github.com/monad-xyz/monte/pull/833)), and added `"network": "testnet"` order-entry support to [Crystal](venues/order-entry/crystal.md) ([#831](https://github.com/monad-xyz/monte/pull/831)).
- **Perpl removed**: Removed Perpl market data, replay, order entry, runtime, and config support ([#842](https://github.com/monad-xyz/monte/pull/842)).
- **ATLAS**: Arbitrated real-time `bbo` over 50 ms `order_book` updates via `MergedBook` with gapped-depth fallback, parsed `sourceSequence` from trade IDs, and added sequence-gated leading-trade cleaning ([#832](https://github.com/monad-xyz/monte/pull/832)).
- **Tardis.dev backfill & fallback**: Added [Tardis.dev](venues/market-data/tardis.md) historical backfill (`tardis_backfill`) and replay across 13 crypto venues (19 exchange feeds) under colo `trds`, Tier B per-segment fallback with colo-to-colo timestamp shifting for missing primary recordings, and `source_manifest.json` replay provenance manifests ([#819](https://github.com/monad-xyz/monte/pull/819)).

#### Bug Fixes
- **KURU2 Relay telemetry**: Omitted `native_balance` for gasless KURU2 Kuru Relay strategies so wallet telemetry does not report `0 MON` and trigger false out-of-gas alerts ([#838](https://github.com/monad-xyz/monte/pull/838)).

---

## 2026-12-13

### Signals

#### Features
- **Venue-specific raw market-data updates**: Enabled Signals to subscribe directly to raw market-data updates carrying venue-specific trade metadata across live recording and replay (Binance, Bybit, Coinbase, Hyperliquid, Lighter, and OKX) ([#810](https://github.com/monad-xyz/monte/pull/810)).
- **`AggressorTradeImpulse` Signal**: Added the [`AggressorTradeImpulse`](signals/aggressor-trade-impulse.md) Signal to reconstruct multi-print aggressor sweeps across packet boundaries using venue-specific grouping keys (such as taker order IDs on Coinbase and Lighter, transaction/taker identity on Hyperliquid and on-chain venues, or venue timestamp and side elsewhere) ([#810](https://github.com/monad-xyz/monte/pull/810)).

### Simulator

#### Performance Improvements
- **Offline replay** runs faster with direct Avro decoding ([#810](https://github.com/monad-xyz/monte/pull/810)).
- **Replay** reads Avro headers faster by skipping full schema parsing ([#815](https://github.com/monad-xyz/monte/pull/815)) and avoids per-row allocations on Aftermath Perps ([#814](https://github.com/monad-xyz/monte/pull/814)).

### Venues

#### Features
- **Based (Atlas)**: Added [market data](venues/market-data/based.md) and [order entry](venues/order-entry/based.md) for Based on Zero, including atomic perp modifies and a 30 s dead-man's switch ([#757](https://github.com/monad-xyz/monte/pull/757)).
- **Polymarket**: Added opt-in `bytes32` `builder_code` attribution for V2/V3 orders ([#816](https://github.com/monad-xyz/monte/pull/816)).
- **Aerodrome / Aero Slipstream**: Added [market data](venues/market-data/slipstream.md) recording for Slipstream CLMM pools on Base and Elysium ([#785](https://github.com/monad-xyz/monte/pull/785)).
- **OKX**: Split `bbo-tbt` and `trades` onto a dedicated fast WebSocket separate from 400-level `books` ([#809](https://github.com/monad-xyz/monte/pull/809)).

#### Bug Fixes
- **Reconnect recovery**: Drained queued commands after the final recovery await so pre-disconnect intents are not sent into a new session ([#817](https://github.com/monad-xyz/monte/pull/817)).

#### Performance Improvements
- **Binance** processes book updates faster by bypassing `LocalBook` when overlays are inactive and indexing overlays in a `BTreeMap` ([#813](https://github.com/monad-xyz/monte/pull/813)).
- **ATLAS** reduces allocations by parsing WebSocket frames in one pass and borrowing strings from the frame ([#811](https://github.com/monad-xyz/monte/pull/811)).

---

## 2026-12-12

### Venues

#### Features
- **ATLAS**: Added [market data](venues/market-data/atlas.md) (`0ms` 500-level diffs and trades) and [order entry](venues/order-entry/atlas.md) with delegated instruction keys, multi-writer nonce channels, and cursor-resumable `afterReportNo` execution-report replay ([#792](https://github.com/monad-xyz/monte/pull/792)).
- **QFEX**: Added [market data](venues/market-data/qfex.md) and [order entry](venues/order-entry/qfex.md) for QFEX perpetuals, with Trade WebSocket execution, pre-ack client-order-ID cancels, `cancel_on_disconnect`, and `ALO` speed-bump handling ([#806](https://github.com/monad-xyz/monte/pull/806)).
- **[Polymarket](venues/order-entry/polymarket.md)** now supports order entry and simulation ([#791](https://github.com/monad-xyz/monte/pull/791)).
- **Multi-chain CLMMs**: Added multi-chain EVM naming (`Ethereum`, `Monad`, `HyperEVM`, `Base`, `Arbitrum One`, `Elysium`), inverted `UNIV3` pools, per-chain RPCs, and deployments ([#784](https://github.com/monad-xyz/monte/pull/784)).
- **Binance**: Arbitrated `@bookTicker` over depth, added USD-M `@depth@0ms` fast lane, and added Spot SBE binary streams ([#803](https://github.com/monad-xyz/monte/pull/803)).
- **OKX**: Arbitrated 10 ms `bbo-tbt` over 100 ms `books`, added VIP WebSocket login (`books-l2-tbt` / `books50-l2-tbt`), and dropped port `8443` ([#802](https://github.com/monad-xyz/monte/pull/802)).
- **Bybit**: Split fast and deep WebSocket lanes and added an optional MMWS SBE binary fast lane ([#799](https://github.com/monad-xyz/monte/pull/799)).
- **Bitget & KuCoin**: Switched Bitget to v3 binary SBE (`books1` and `books50`) and arbitrated KuCoin UTA `obu` `depth=1` over `increment@10ms` ([#800](https://github.com/monad-xyz/monte/pull/800)).
- **Coinbase**: Switched trades from Advanced Trade to Coinbase Exchange `matches`, added `takerOrderId`/`makerOrderId`, and added single-pass JSON routing ([#796](https://github.com/monad-xyz/monte/pull/796)).
- **Lighter**: Arbitrated per-nonce `ticker` BBO over 50 ms `order_book`, added trade account/order IDs and WebSocket auth ([#797](https://github.com/monad-xyz/monte/pull/797)), and filtered older trades on startup to seed `seen_trades` ([#793](https://github.com/monad-xyz/monte/pull/793)).
- **KURU2**: Included reconciliation block height in fatal shutdown reasons ([#781](https://github.com/monad-xyz/monte/pull/781)).

#### Performance Improvements
- **Kraken** lowers market data latency by publishing non-crossed diffs before CRC32 verification. Default book depth is now 500 ([#807](https://github.com/monad-xyz/monte/pull/807)).
- **Gate recording performance** improved with the switch to v4 binary SBE ([#798](https://github.com/monad-xyz/monte/pull/798)).

---

## 2026-12-11

### Strategy & Runtime

#### Bug Fixes
- **Empty-book recording**: Recorded strategy actions and fills while the quoted book is empty ([#771](https://github.com/monad-xyz/monte/pull/771), [#778](https://github.com/monad-xyz/monte/pull/778)).

### Simulator

#### Features
- **`--live-sim`**: Added simulated fill latency, overdue timer priority, and backlog recovery ([#779](https://github.com/monad-xyz/monte/pull/779)).
- **`feed_replay`**: Printed `MultiLevelUpdate` level entries ([#776](https://github.com/monad-xyz/monte/pull/776)).
- **`feed_replay`**: Printed `venue_timestamp` in replay output ([#767](https://github.com/monad-xyz/monte/pull/767)).

### Venues

#### Features
- **Extended**: Added [market data](venues/market-data/extended.md) (10 ms BBO merged over 100 ms full book) and [order entry](venues/order-entry/extended.md) with SNIP-12 Starknet signing, `massCancel`, and a 30 s dead-man's switch ([#769](https://github.com/monad-xyz/monte/pull/769)).
- **Aftermath Perps (Sui)**: Added order-by-order [market data](venues/market-data/aftermath-perps.md) (Sui gRPC v2 checkpoints and GraphQL B+ tree seeding) and direct Move PTB [order entry](venues/order-entry/aftermath-perps.md) with `AddressBalanceGas` and Ed25519/ML-DSA-65/Hybrid signing ([#758](https://github.com/monad-xyz/monte/pull/758)).
- **Travix**: Added [market data](venues/market-data/travix.md) (with FNV-1a checksums) and [order entry](venues/order-entry/travix.md) for Travix perpetuals ([#764](https://github.com/monad-xyz/monte/pull/764)).
- **KURU2**: Batched slot and balance reconciliation via Multicall3 and added `--disable-kuru2-reconcile` ([#762](https://github.com/monad-xyz/monte/pull/762)).
- **[Polymarket](venues/market-data/polymarket.md)** market data now combines sweeps at the same timestamp and verifies the BBO ([#766](https://github.com/monad-xyz/monte/pull/766)).
- **Pyth Pro**: Added [Pyth Pro](venues/market-data/pyth.md) (`PYTH`) aggregated price feeds across three redundant WebSocket endpoints with historical REST backfill ([#760](https://github.com/monad-xyz/monte/pull/760)).

#### Bug Fixes
- **Uniswap v4**: Added support for inverted quote-`currency0` pools ([#761](https://github.com/monad-xyz/monte/pull/761)).
- **Hyperliquid**: Ignored duplicate or older `l2` diffs arriving after an initial snapshot ([#777](https://github.com/monad-xyz/monte/pull/777)).

---

## 2026-12-10

### Strategy & Runtime

#### Bug Fixes
- **Risk controls**: Added per-instrument price collars and valued order notional at `max(price, reference)` ([#746](https://github.com/monad-xyz/monte/pull/746)).

### Simulator

#### Features
- **`--live-sim` mode**: Added `--live-sim` execution mode to run strategies against live NATS market data with the exchange simulator ([#721](https://github.com/monad-xyz/monte/pull/721)).

### Venues

#### Bug Fixes
- **Perpl** clamps unsigned 64-bit Avro fields to `i64::MAX` ([#750](https://github.com/monad-xyz/monte/pull/750)).

### Tools

#### Bug Fixes
- **Live Viewer** displays the full midpoint price and keeps the midpoint row fixed ([#752](https://github.com/monad-xyz/monte/pull/752)).
- **Deployment** verifies release bundle hashes with `SHA256SUMS` and sets permissions on `monte.env` and `rclone.conf` to `0600` ([#748](https://github.com/monad-xyz/monte/pull/748), [#751](https://github.com/monad-xyz/monte/pull/751)).
- **File safety** prevents symlink escapes during manifest extraction and confines signal sampling output paths, with CSV escaping and atomic writes ([#747](https://github.com/monad-xyz/monte/pull/747), [#749](https://github.com/monad-xyz/monte/pull/749)).

---

## 2026-12-09

### Strategy & Runtime

#### Bug Fixes
- **Runtime safety** ensures `LiveWake::take` drains `eventfd`. Live Viewer checks the `Host` allowlist and validates `Origin` ([#724](https://github.com/monad-xyz/monte/pull/724), [#726](https://github.com/monad-xyz/monte/pull/726)).

### Signals

#### Features
- **`TreeEnsemble` Signal**: Added the [`TreeEnsemble`](signals/tree-ensemble.md) Signal and `xgboost_to_signal` converter for running gradient-boosted tree models in the Rust Signal graph ([#723](https://github.com/monad-xyz/monte/pull/723)).

### Simulator

#### Features
- **Lighter simulation** now models `account_type` speed bumps, single-key FIFO ordering, and tier fees ([#722](https://github.com/monad-xyz/monte/pull/722)).

#### Bug Fixes
- **Cross-platform determinism**: Switched Signals and the simulator to pure-Rust `libm` ([#715](https://github.com/monad-xyz/monte/pull/715)).

### Venues

#### Features
- **Uniswap v3 & v4 order entry**: Added on-chain CLMM order entry on Monad via `MonteClmmExecutor`, supporting single-sided LP range limits, atomic replaces, swaps, and `cancelAll` ([#692](https://github.com/monad-xyz/monte/pull/692)).
- **Hyperliquid** enabled the `"f": true` fast-cancel flag on `cancelByCloid` ([#716](https://github.com/monad-xyz/monte/pull/716)).
- **Hyperliquid** switched the recorder to the WebSocket `l2` stream ([#720](https://github.com/monad-xyz/monte/pull/720)).

#### Bug Fixes
- **Dead-man's switches**: Armed venue-side dead-man's switches on Hyperliquid (`scheduleCancel`) and OKX (`cancel-all-after`) ([#741](https://github.com/monad-xyz/monte/pull/741)).
- **KURU2** added periodic in-run slot/position reconciliation, fill-price validation, `https://` RPC enforcement, and Relay resend restrictions with on-chain verification of superseded intents ([#730](https://github.com/monad-xyz/monte/pull/730), [#732](https://github.com/monad-xyz/monte/pull/732), [#737](https://github.com/monad-xyz/monte/pull/737)).
- **Crystal & Perpl** verified empty `eth_getLogs` against `logsBloom`, failed closed on Crystal no-op cancels/replaces ([#734](https://github.com/monad-xyz/monte/pull/734)), cancelled own-market orders before refusing startup on foreign resting orders, and filtered fatal sweeps ([#738](https://github.com/monad-xyz/monte/pull/738)).
- **Binance** reconciled execution-status-unknown replies and guarded rejected orders ([#735](https://github.com/monad-xyz/monte/pull/735)).
- **EVM gas defaults** now cap the EIP-1559 maximum fee and priority tip ([#740](https://github.com/monad-xyz/monte/pull/740)).
- **Lighter** mapped error code `23000` to `RateLimited` ([#718](https://github.com/monad-xyz/monte/pull/718)).
- **Feed staleness timers** no longer reset when off-chain minute book images repeat a frozen book ([#731](https://github.com/monad-xyz/monte/pull/731)).
- **On-chain verification** now has a deadline ([#733](https://github.com/monad-xyz/monte/pull/733)).
- **Lighter** added continuity checks for `order_book` `begin_nonce` ([#719](https://github.com/monad-xyz/monte/pull/719)).
- **Recorder safety** prevents `MIN_TICK` panics and isolates per-pool failures in the CLMM recorder. Segment uploads verify SHA-256 and enforce path containment ([#725](https://github.com/monad-xyz/monte/pull/725), [#727](https://github.com/monad-xyz/monte/pull/727)).

### Tools

#### Features
- **NATS** now enforces authorization with a zero-downtime rollout ([#728](https://github.com/monad-xyz/monte/pull/728)).

#### Bug Fixes
- **Live Viewer** adds control tokens, read-only mode, and safeguards for non-loopback addresses ([#729](https://github.com/monad-xyz/monte/pull/729)).
- **Host security** improves wallet and archive lock file handling and runs remote SSH commands as the service user ([#736](https://github.com/monad-xyz/monte/pull/736), [#739](https://github.com/monad-xyz/monte/pull/739)).

---

## 2026-12-08

Public release of **monte**.

### Strategy & Runtime

#### Bug Fixes
- **Order management** rolls back order state on aborted intent batches and failed sends ([#663](https://github.com/monad-xyz/monte/pull/663)).
- **Runtime configuration** is validated against the Signal registry ([#685](https://github.com/monad-xyz/monte/pull/685)).
- **Runtime hardening**: Added runtime safety guards ([#662](https://github.com/monad-xyz/monte/pull/662)), finite-snapshot assertions, and a malformed-envelope circuit breaker ([#668](https://github.com/monad-xyz/monte/pull/668)).

### Venues

#### Bug Fixes
- **Perpl** walks the chain when starting a fresh follow with an empty archive ([#664](https://github.com/monad-xyz/monte/pull/664)).

#### Performance Improvements
- **Lighter and HelloTrade order entry** has lower latency. Loopback NATS connections no longer busy-poll ([#661](https://github.com/monad-xyz/monte/pull/661)).

### Tools

#### Features
- **Extension repos**: Added extension-repo commit stamping in CLIs and staging ([#686](https://github.com/monad-xyz/monte/pull/686)).

---

## 2026-12-07

Pre-release changes.

### Strategy & Runtime

#### Bug Fixes
- **Strategy control** verifies the target `strategy_id` ([#631](https://github.com/monad-xyz/monte/pull/631)).

### Signals

#### Bug Fixes
- **Signals**: Interleaved EOP dependency propagation in topological order ([#649](https://github.com/monad-xyz/monte/pull/649)).

### Venues

#### Bug Fixes
- **KURU2 Relay** reads shutdown sweep slots at finalized blocks ([#641](https://github.com/monad-xyz/monte/pull/641)).
- **On-chain recovery** settles unconfirmed nonces and bypasses latched `RpcTransport` faults during fatal sweeps. Async RPC waits preserve EVM poll failure counts ([#638](https://github.com/monad-xyz/monte/pull/638), [#652](https://github.com/monad-xyz/monte/pull/652), [#655](https://github.com/monad-xyz/monte/pull/655)).
- **Crystal** seeds untracked fills and suppresses deferred `Place` entries from the same transaction ([#636](https://github.com/monad-xyz/monte/pull/636)).
- **HelloTrade** handles object-valued report messages and accounts for fees during reconnect ([#648](https://github.com/monad-xyz/monte/pull/648), [#651](https://github.com/monad-xyz/monte/pull/651)).

#### Performance Improvements
- **Order-entry parsing** reduces allocations by borrowing data directly from incoming WebSocket frames ([#646](https://github.com/monad-xyz/monte/pull/646)).
- **Lighter signing performance** improves by precomputing Schnorr commitments during idle time with a 7-bit generator table ([#647](https://github.com/monad-xyz/monte/pull/647)).
- **Hyperliquid** reduces the size of BBO updates by emitting compact `BookDelta` messages ([#653](https://github.com/monad-xyz/monte/pull/653)).
