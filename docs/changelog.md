# Changelog

Daily changes to **monte**, grouped by merge date. Each day starts at midnight Pacific time (PT).

---

## 2026-12-24

### Venues & Order Entry
- **[Default gas fee caps](operations/live-strategies.md)** on KURU2, Crystal, Uniswap v3, and Uniswap v4 now add 25% to `eth_gasPrice`, up to the existing ceiling. This keeps a small base fee increase from stopping the Strategy, and fixed caps are unchanged ([#1166](https://github.com/monad-xyz/monte/pull/1166)).
- **[QFEX](venues/order-entry/qfex.md)** keeps a partially filled order open so its remainder can still be canceled. Previously, any fill report closed the order locally while the rest stayed live at the venue ([#1164](https://github.com/monad-xyz/monte/pull/1164)).
- **[HelloTrade](venues/order-entry/hellotrade.md) taker fees** default to 4 bps instead of 2 in live trading and simulation, matching the current base tier ([#1148](https://github.com/monad-xyz/monte/pull/1148)).

### Market Data & Signals
- **[`PassiveOFIImpulse`](signals/passive-ofi-impulse.md)** now counts other tracked levels swept by a leading trade as passive cancellations even when the execution price is outside the tracked window ([#1184](https://github.com/monad-xyz/monte/pull/1184)).
- **[XGBoost conversion](core-workflow/fitting-a-model.md)** now applies dropout weights from `dart` models, which were previously ignored or caused the model to be refused ([#1173](https://github.com/monad-xyz/monte/pull/1173)).
- **[`BookActivityImpulse`](signals/book-activity-impulse.md)** measures liquidity added, canceled, and net within each packet across the best 1 to 20 levels, in total or per side. It excludes trades from cancellations by default ([#1184](https://github.com/monad-xyz/monte/pull/1184)).
- **[`EWCovariance`](signals/ew-covariance.md)** tracks how two Signals move together, with exponentially weighted covariance, correlation, regression slope, residual, and R² ([#1183](https://github.com/monad-xyz/monte/pull/1183)).
- **[`RollingRank`](signals/rolling-rank.md)** compares the latest value with a rolling window using percentile rank, quartiles, or distance from the median. Set `min_periods` to publish before the window fills ([#1182](https://github.com/monad-xyz/monte/pull/1182)).
- **[`Expression`](signals/expression.md)** adds 15 math functions, including `tanh`, `log1p`, `asinh`, `sigmoid`, and `softplus` ([#1179](https://github.com/monad-xyz/monte/pull/1179)).
- (perf) **Live Binance feeds** spend less time on large recorder book images they do not need. In a synthetic decoding benchmark with 5,000 levels per side, discarding an image and decoding the next update fell from 2.253 to 0.235 ms ([#1138](https://github.com/monad-xyz/monte/pull/1138)).

### Replay & Simulation
- **[Simulation summaries](core-workflow/build-a-strategy.md#fill-markouts-in-simulations)** now include `max_drawdown`. Set `include_markouts=True` to also measure how prices move from 0 to 16 seconds after each fill, before and after trading fees ([#1186](https://github.com/monad-xyz/monte/pull/1186)).
- **[`level_queue_model`](concepts/simulator-fill-model/level-venues.md#cancels)** can be set to `"risk_averse"` to test passive fills under a conservative queue assumption. It attributes unexplained cancellations to orders behind yours first, while the default remains `"power"` ([#1098](https://github.com/monad-xyz/monte/pull/1098)).

### Narrow fixes
- **[Polymarket](venues/order-entry/polymarket.md)** now recovers fills missed during a disconnect. Previously, recovery skipped them and could report a filled order as expired ([#1165](https://github.com/monad-xyz/monte/pull/1165)).
- **[Aftermath](venues/order-entry/aftermath-perps.md) and [EdgeX](venues/order-entry/edgex.md)** can start live trading in cases that previously failed. Aftermath accepts Sui account IDs without `RPC_URL`, and EdgeX reads the documented fill and position fields ([#1142](https://github.com/monad-xyz/monte/pull/1142), [#1143](https://github.com/monad-xyz/monte/pull/1143)).
- **[Binance](venues/order-entry/binance.md) and [Based](venues/order-entry/based.md) recovery** assigns missed fills to the correct order when an in-place modify took effect during a disconnect. Binance recovery also no longer stalls when an order fills before its modify or Spot replacement is acknowledged ([#1187](https://github.com/monad-xyz/monte/pull/1187), [#1146](https://github.com/monad-xyz/monte/pull/1146), [#1188](https://github.com/monad-xyz/monte/pull/1188)).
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

## 2026-12-23

### Venues & Order Entry
- **[Order recovery](architecture/overview.md)** now checks outstanding orders, fills, and positions or balances on 15 more venues, including Travix, Hyperliquid, Lighter, and QFEX. Even when offsetting fills leave the position unchanged, recovery must account for every outstanding order before trading resumes ([#1083](https://github.com/monad-xyz/monte/pull/1083), [#1100](https://github.com/monad-xyz/monte/pull/1100), [#1116](https://github.com/monad-xyz/monte/pull/1116)).
- **[Phoenix Eternal](venues/order-entry/phoenix.md)** supports live trading of USDC-settled perpetual futures on Solana using cross-margin subaccount `0`. You can also [record and backfill market data](venues/market-data/phoenix.md), sample Signals, and simulate Strategies ([#969](https://github.com/monad-xyz/monte/pull/969)).
- **[Order reference prices](concepts/strategies/config.md#order-reference-price)** can now come from a Signal via `order_reference_price`, which sets the reference for price limits and the live cap on order value. If the configured Signal becomes unusable, the Strategy cancels working orders and blocks new ones for that instrument until it recovers ([#1123](https://github.com/monad-xyz/monte/pull/1123)).
- **[Hyperliquid](venues/order-entry/hyperliquid.md) and [Lighter](venues/order-entry/lighter.md)** can resolve missing placement replies after a disconnect. Hyperliquid can invalidate an unacknowledged batch and recheck fills, while Lighter uses transaction records to establish whether an order could still execute ([#1115](https://github.com/monad-xyz/monte/pull/1115), [#1120](https://github.com/monad-xyz/monte/pull/1120)).
- **[Aftermath](venues/order-entry/aftermath-perps.md)** now counts fills that arrive after a cancel or replacement acknowledgment and reports expired orders at the first Sui checkpoint past expiry ([#1089](https://github.com/monad-xyz/monte/pull/1089), [#1090](https://github.com/monad-xyz/monte/pull/1090)).
- **[Extended](venues/order-entry/extended.md)** refreshes its automatic cancellation timer before processing queued commands so heavy traffic cannot cause unintended cancellations ([#1084](https://github.com/monad-xyz/monte/pull/1084)).

### Market Data & Signals
- **Signal sampling** now invalidates cached results when you change the fallback data root, `MARKET_DATA_COLO`, instrument metadata, or `DATA_DIR`. Older cache entries missing these settings are recomputed ([#1110](https://github.com/monad-xyz/monte/pull/1110)).
- **[Lighter](venues/market-data/lighter.md)** processes trades in ascending trade ID order in live trading and replay, so the last trade reflects the newest execution even with older recordings ([#1122](https://github.com/monad-xyz/monte/pull/1122)).
- **[Aster](venues/market-data/aster.md)** supports recording and replaying USD-M perpetual futures depth and individual fills for signal sampling. Order entry and execution simulation remain disabled ([#1077](https://github.com/monad-xyz/monte/pull/1077)).
- **Pendle [pool](venues/market-data/pendle.md) and [limit order book](venues/market-data/pendle-lob.md) recorders** now cover all nine supported chains, including BNB Smart Chain, X Layer, Robinhood Chain, and Plasma ([#1051](https://github.com/monad-xyz/monte/pull/1051)).
- **[HelloTrade funding](venues/market-data/hellotrade.md)** now supports backfill and simulation replay of settled rates and mark prices, including for delisted markets with archived definitions. Hourly funding collection moves to 20 minutes past the hour to allow for publication delays ([#1118](https://github.com/monad-xyz/monte/pull/1118)).
- **[Exchange metadata](architecture/recording.md)** now includes Lighter trade IDs and types, plus source channels and sequence information for Bitget, OKX, Gate, and KuCoin where available ([#1114](https://github.com/monad-xyz/monte/pull/1114)).
- **[On-chain backfills](architecture/recording.md)** can use MIP-16 to fetch logs and block headers for a fixed block range. Build the recorder with `--features mip16-backfill` to let the server size each page ([#1113](https://github.com/monad-xyz/monte/pull/1113)).

### Replay & Simulation
- **[Simulated fills](concepts/simulator-fill-model/level-venues.md)** now preserve queue depth and price-time priority when trade reports lag book updates on Kraken Futures, Hyperliquid, ATLAS, and Upbit. This prevents fills on orders that were ineligible when the trade occurred ([#1104](https://github.com/monad-xyz/monte/pull/1104)).
- **Remote simulations** now keep separate results when runs share an instrument and time window but use different Strategies, simulation settings, or market data ([#1109](https://github.com/monad-xyz/monte/pull/1109)).

### Runtime & Tools
- **Drawdown checks** now pause trading when profit and loss (PnL) mark signals cannot value all starting or current positions. Another failure restarts the delay before trading can resume ([#1105](https://github.com/monad-xyz/monte/pull/1105)).
- **[Feed holds](architecture/feed-validity.md)** now trigger cancellation attempts across all instruments if a required book disappears after quoting starts. Actors continue receiving order events during the hold so they can account for fills ([#1088](https://github.com/monad-xyz/monte/pull/1088)).
- **[External risk controls](architecture/prod-strategy-architecture.md#independent-trading-holds)** can independently suspend trading in applications that embed Monte. Trading can resume only after every hold clears and the Strategy passes its risk and feed checks ([#1097](https://github.com/monad-xyz/monte/pull/1097)).
- **[KURU2 onboarding](venues/order-entry/kuru2.md)** verifies externally signed grants with a finite lifetime and reports their expiry in UTC. Repeating onboarding for an existing grant leaves its expiry unchanged ([#1044](https://github.com/monad-xyz/monte/pull/1044)).

### Narrow fixes
- **[Kraken Futures](venues/order-entry/kraken-futures.md)** reports unmatched immediate-or-cancel orders as expired, so they no longer count toward the submit rejection limit ([#1092](https://github.com/monad-xyz/monte/pull/1092)).
- **`MonteClmmExecutor`** handles large token amounts during v4 cancellations and replacements without overflowing and rejects the zero address as owner or withdrawal recipient ([#972](https://github.com/monad-xyz/monte/pull/972)).
- **Lighter** can start alongside other venues while still rejecting reuse of the same account and API key index ([#1093](https://github.com/monad-xyz/monte/pull/1093)).
- **Bybit and Bitget** now accept order size increments greater than one in live trading and simulation ([#1096](https://github.com/monad-xyz/monte/pull/1096)).
- **Aster and Kalshi** now track book freshness separately from trades, so continuing trades cannot hide a stale order book ([#1077](https://github.com/monad-xyz/monte/pull/1077)).
- **Simulated Lighter orders** keep cancels and replacements in the original request queue while a fill or other final order event awaits delivery ([#1126](https://github.com/monad-xyz/monte/pull/1126)).
- **Hourly statistics** preserve full price precision unless you set `--price-decimals` and include instruments whose only segments are still uploading ([#1112](https://github.com/monad-xyz/monte/pull/1112), [#1111](https://github.com/monad-xyz/monte/pull/1111)).

---

## 2026-12-22

### Venues & Order Entry
- **Shared order recovery** is live on [Extended](venues/order-entry/extended.md), the first venue to use the shared `RecoveryManager` and order ledger. On reconnect, they reconcile orders, fills, and positions before trading resumes ([#1070](https://github.com/monad-xyz/monte/pull/1070), [#1080](https://github.com/monad-xyz/monte/pull/1080)).
- **Single-level Quoters** cancel stale quotes even when they cannot submit replacements ([#1046](https://github.com/monad-xyz/monte/pull/1046)).
- **Aggressor IOC orders** now reach Binance, Coinbase, Kraken, Based, QFEX, Travix, and Kalshi without a local refusal ([#1056](https://github.com/monad-xyz/monte/pull/1056)).
- **Order status** no longer reverts to accepted when a late acknowledgment arrives after cancellation, fill, or expiry ([#1041](https://github.com/monad-xyz/monte/pull/1041)).
- **[Polymarket](venues/order-entry/polymarket.md) account heartbeats** run every five seconds by default. Set `enable_heartbeats: false` to opt out of automatic cancellation when heartbeats stop ([#1066](https://github.com/monad-xyz/monte/pull/1066)).
- **Extended and [Travix](venues/order-entry/travix.md)** reconcile uncertain submissions before retrying ([#1045](https://github.com/monad-xyz/monte/pull/1045)).
- **Polymarket fills** now use the market’s taker fee schedule ([#1057](https://github.com/monad-xyz/monte/pull/1057)).
- (perf) **Order dispatch** reaches the venue sooner by deferring action records and order ID formatting, reusing request buffers, and reducing order lookups ([#1063](https://github.com/monad-xyz/monte/pull/1063), [#1065](https://github.com/monad-xyz/monte/pull/1065), [#1067](https://github.com/monad-xyz/monte/pull/1067), [#1078](https://github.com/monad-xyz/monte/pull/1078)).
- (perf) **Strategy decisions** use less CPU by updating only affected resting orders, reusing Actor buffers, and skipping order fingerprinting when no cooldowns are active ([#1069](https://github.com/monad-xyz/monte/pull/1069), [#1071](https://github.com/monad-xyz/monte/pull/1071), [#1075](https://github.com/monad-xyz/monte/pull/1075)).
- (perf) **[Lighter](venues/order-entry/lighter.md)** refills its signing pool in the background so the order thread can keep processing requests during refills ([#1086](https://github.com/monad-xyz/monte/pull/1086)).

### Market Data & Signals
- **[`Midpoint`](signals/midpoint.md) and [`BookField`](signals/book-field.md)** accept `exclude_own_orders: true` to remove the Strategy’s resting quantity before reading book levels. Validation and startup warn when a valuation can include the Strategy’s own quotes ([#1061](https://github.com/monad-xyz/monte/pull/1061)).
- **[Signal extensions](core-workflow/writing-a-new-signal.md)** can register a `SignalFactory` to share state within a Signal graph ([#1068](https://github.com/monad-xyz/monte/pull/1068)).
- **Bybit and Kalshi off-book trades** leave displayed depth and simulated queue positions unchanged ([#1040](https://github.com/monad-xyz/monte/pull/1040)).
- **Kalshi funding archives** follow each asset class’s US Eastern settlement schedule across daylight saving changes. Missing settlements block publication of incomplete archives and snapshots ([#1053](https://github.com/monad-xyz/monte/pull/1053), [#1076](https://github.com/monad-xyz/monte/pull/1076)).
- **[Backfills](operations/data-backfill/README.md)** publish only complete segments, even if a copy fails ([#1033](https://github.com/monad-xyz/monte/pull/1033)).
- (perf) **[Valuation formulas](architecture/packet-lifecycle.md)** can run once per packet in live trading, live simulation, and single-case replay when only the final value matters. In a four-hour replay, this reduced p90 decision latency from 22.30 to 19.46 µs (12.7%) ([#1081](https://github.com/monad-xyz/monte/pull/1081)).
- (perf) **Signal evaluation** runs faster by caching numeric values that downstream Signals read repeatedly ([#1047](https://github.com/monad-xyz/monte/pull/1047)).

### Replay & Simulation
- **[Strategy simulation summaries](core-workflow/build-a-strategy.md)** include `num_actions` so you can compare activity across cases without counting action records ([#1048](https://github.com/monad-xyz/monte/pull/1048)).
- (perf) **Batch simulation** shares book depth across compatible cases, defers snapshots, reuses Signal notifications, and skips unchanged Quoter groups to reduce replay time ([#1017](https://github.com/monad-xyz/monte/pull/1017), [#1018](https://github.com/monad-xyz/monte/pull/1018), [#1037](https://github.com/monad-xyz/monte/pull/1037)).

### Runtime & Tools
- **[Actors](concepts/actors/README.md)** now reevaluate when the best bid or ask price on their traded instrument changes, even if fair value holds steady. Valuation changes that reverse within one evaluation phase and changes to a value that stays invalid no longer wake an Actor ([#1074](https://github.com/monad-xyz/monte/pull/1074), [#1079](https://github.com/monad-xyz/monte/pull/1079)).
- **[Action records](operations/live-strategies.md)** identify the market data feed that triggered a decision in live trading, shadow mode, and strategy simulation. External feeds also supply packet identifiers when available ([#1049](https://github.com/monad-xyz/monte/pull/1049)).
- **[Release builds](operations/deployment.md#releases)** package Linux x86-64 and Apple Silicon binaries with checksums and build attestations starting with `0.1.0` ([#790](https://github.com/monad-xyz/monte/pull/790), [#1039](https://github.com/monad-xyz/monte/pull/1039)).
- **[Segment repair](operations/recorder-setup/repair.md)** now requires `MARKET_DATA_SEGMENT_SPOOL` when `finalize_market_data_files --apply` sets stop times from the last record. Set it to the recorder’s spool and pass `--unfinalized-only` on registered archives, or set it to `none` for an unregistered tree ([#1034](https://github.com/monad-xyz/monte/pull/1034)).

### Narrow fixes
- **After a venue poll error**, the Strategy still accounts for events already received without sending more orders ([#1036](https://github.com/monad-xyz/monte/pull/1036)).
- **Unmatched Polymarket IOC orders** expire without counting toward the submit rejection limit ([#1058](https://github.com/monad-xyz/monte/pull/1058)).
- **Reconnects** now tolerate failed recovery reads on Kalshi and Extended and a second connection loss during QFEX recovery ([#1027](https://github.com/monad-xyz/monte/pull/1027), [#1028](https://github.com/monad-xyz/monte/pull/1028), [#1029](https://github.com/monad-xyz/monte/pull/1029)).
- **[Kalshi](venues/order-entry/kalshi.md)** backs off before resubmitting when the exchange shard lacks funds or does not list the market ([#1030](https://github.com/monad-xyz/monte/pull/1030)).
- **Simulated cancels and modifies** for orders that ended during the early-fill window now receive refusals when the request reaches the simulated venue ([#1019](https://github.com/monad-xyz/monte/pull/1019)).
- **Sharded signal sampling** keeps `ClockSampler` rows that fall exactly on shard boundaries ([#1054](https://github.com/monad-xyz/monte/pull/1054)).
- **Replay coverage checks** recognize segment rotations at window boundaries, and [dataset staging](market-data-quality.md) includes the segment starting at the dataset’s end. Suggested Tardis backfill commands preserve fractional seconds ([#1021](https://github.com/monad-xyz/monte/pull/1021), [#1055](https://github.com/monad-xyz/monte/pull/1055), [#1022](https://github.com/monad-xyz/monte/pull/1022)).
- **Remote prefetch** fetches data beyond the simulation end when a negative `fill_delta_vs_md_ms` requires it ([#1026](https://github.com/monad-xyz/monte/pull/1026)).
- **Hyperliquid and Lighter recorders** discard trades from before a newly added market began recording ([#1035](https://github.com/monad-xyz/monte/pull/1035)).
- **[External feed](operations/external-feeds.md) manifests** now keep archives for different channels of the same market separate ([#1024](https://github.com/monad-xyz/monte/pull/1024)).
- **KuCoin funding backfills** now finish when the first sync reaches an empty page before the contract’s first settlement ([#1052](https://github.com/monad-xyz/monte/pull/1052)).
- **Databento and Pyth backfills** run without a segment spool ([#1032](https://github.com/monad-xyz/monte/pull/1032)).
- **Candle replay** rejects `ExternalScalar` instead of returning blank values for every row ([#1031](https://github.com/monad-xyz/monte/pull/1031)).
- **LiveViewer** shows balances in the Risk panel for accounts identified by a label or index ([#1025](https://github.com/monad-xyz/monte/pull/1025)).
- **Segment spool ingestion** reports a missing segment even when its sidecar is also missing ([#1023](https://github.com/monad-xyz/monte/pull/1023)).

---

## 2026-12-21

### Venues & Order Entry
- **Order handling** rejects post-only IOC orders before dispatch and processes resting orders in creation order. A Quoter now keeps its replacement order when the cancel is refused ([#956](https://github.com/monad-xyz/monte/pull/956), [#947](https://github.com/monad-xyz/monte/pull/947), [#928](https://github.com/monad-xyz/monte/pull/928)).
- **[Hyperliquid](venues/order-entry/hyperliquid.md)** can trade for a sub-account or vault via `vault_address`. Delayed open updates no longer reopen partially filled IOC orders ([#938](https://github.com/monad-xyz/monte/pull/938), [#942](https://github.com/monad-xyz/monte/pull/942)).
- **Submit stop thresholds** now exclude local reconnect refusals, including unsent [Lighter](venues/order-entry/lighter.md) placements still queued at disconnect ([#962](https://github.com/monad-xyz/monte/pull/962), [#963](https://github.com/monad-xyz/monte/pull/963)).
- **[Lighter](venues/order-entry/lighter.md)** processes order updates from both connections during renewal and counts each fill once ([#982](https://github.com/monad-xyz/monte/pull/982)).

### Market Data & Signals
- **[`TreeEnsemble`](signals/tree-ensemble.md)** accepts an optional clock to control when it evaluates. Signal constructors now require Signal instances for dependencies ([#937](https://github.com/monad-xyz/monte/pull/937), [#944](https://github.com/monad-xyz/monte/pull/944)).
- **Signal sampling** resolves renamed venues consistently in samplers, lookaheads, and inferred feeds. Remote backfills now require `--colo` before work starts ([#952](https://github.com/monad-xyz/monte/pull/952), [#950](https://github.com/monad-xyz/monte/pull/950)).
- **[Offline market data validation](market-data-quality.md)** checks recordings before replay and stages the approved files for reuse ([#968](https://github.com/monad-xyz/monte/pull/968)).
- **[`TimeLag`](signals/time-lag.md)** returns the last observation at or before a target time. **[`TradeImpactImpulse`](signals/trade-impact-impulse.md)** sums signed trade notional or price impact within a packet, with configurable size weighting ([#939](https://github.com/monad-xyz/monte/pull/939)).
- (perf) **[`SignalSampling.run_many`](core-workflow/signal-sampling.md)** shares one replay across compatible sampling specs and reuses cached results for individual specs ([#1013](https://github.com/monad-xyz/monte/pull/1013)).
- (perf) **[Signal sampling](core-workflow/signal-sampling.md)** reduces memory use and CSV writing overhead by reusing row buffers and processing time lookaheads directly in the sample table ([#998](https://github.com/monad-xyz/monte/pull/998), [#999](https://github.com/monad-xyz/monte/pull/999), [#1005](https://github.com/monad-xyz/monte/pull/1005), [#1006](https://github.com/monad-xyz/monte/pull/1006)).
- (perf) **[Signal sampling](core-workflow/signal-sampling.md)** reuses formatted numeric columns when their values stay unchanged between clock samples, reducing CSV export time ([#1011](https://github.com/monad-xyz/monte/pull/1011)).
- (perf) **Trade impulse Signals** use less CPU by skipping resets on idle packets ([#979](https://github.com/monad-xyz/monte/pull/979)).

### Replay & Simulation
- **[Perpetual funding](core-workflow/build-a-strategy.md#funding-in-perpetual-simulations)** is available in single and batch simulations. Set `include_funding=True` to apply historical settlements to PnL and drawdown when complete funding coverage is available ([#900](https://github.com/monad-xyz/monte/pull/900)).
- **Simulated order events** now reach strategies at their scheduled times, even between market data packets. Strategies can respond before the next book update ([#996](https://github.com/monad-xyz/monte/pull/996)).
- **Kalshi simulation** now models fills for Event and Perp contracts ([#936](https://github.com/monad-xyz/monte/pull/936)).
- **[Pendle V2 AMM](venues/market-data/pendle.md)** simulation supports IOC swaps against fee-inclusive PT and YT books, preserves consumed liquidity across curve redraws, and stops fills at maturity. Passive orders are unsupported ([#943](https://github.com/monad-xyz/monte/pull/943), [#981](https://github.com/monad-xyz/monte/pull/981)).
- **[Pendle LOB](venues/market-data/pendle-lob.md)** can record on-chain `OrderFilledV2` fills. Simulation tracks queue position by implied APY so price changes from time decay preserve priority ([#957](https://github.com/monad-xyz/monte/pull/957)).
- (perf) **[Avro block caching](core-workflow/profiling.md)** can speed up repeated signal sampling and simulation runs by reusing decompressed blocks. Set `MONTE_AVRO_BLOCK_CACHE` to a private, trusted local directory to enable caching ([#1014](https://github.com/monad-xyz/monte/pull/1014)).
- (perf) **Avro replay** decodes common KURU1, KURU2, Hyperliquid, Databento, Tardis, and Pyth records directly to speed up replay ([#1000](https://github.com/monad-xyz/monte/pull/1000), [#1003](https://github.com/monad-xyz/monte/pull/1003)).
- (perf) **Batch simulation** runs faster by sharing feed checks, warmup, Actor valuation checks, and PnL marks across cases and reusing unchanged PnL metrics ([#961](https://github.com/monad-xyz/monte/pull/961), [#970](https://github.com/monad-xyz/monte/pull/970), [#975](https://github.com/monad-xyz/monte/pull/975), [#976](https://github.com/monad-xyz/monte/pull/976), [#1007](https://github.com/monad-xyz/monte/pull/1007)).
- (perf) **Venue-time simulation** streams traded feeds in bounded windows to reduce memory use in single and batch runs ([#1001](https://github.com/monad-xyz/monte/pull/1001)).
- (perf) **Batch replay** reduces CPU use by caching deadlines and skipping idle order processing, venue polls, and unchanged Quoter decisions ([#964](https://github.com/monad-xyz/monte/pull/964), [#965](https://github.com/monad-xyz/monte/pull/965), [#966](https://github.com/monad-xyz/monte/pull/966), [#971](https://github.com/monad-xyz/monte/pull/971), [#977](https://github.com/monad-xyz/monte/pull/977), [#1004](https://github.com/monad-xyz/monte/pull/1004)).
- (perf) **Batch simulation on clock ticks** runs faster by checking once whether all Quoters would hold their quotes and skipping redundant strategy cycles ([#1012](https://github.com/monad-xyz/monte/pull/1012), [#1015](https://github.com/monad-xyz/monte/pull/1015)).
- (perf) **Hyperliquid replay** processes size changes faster by updating the best level in place when its price stays the same ([#1008](https://github.com/monad-xyz/monte/pull/1008)).
- (perf) **Single-instrument PnL calculations** run faster by reusing the mark price ([#978](https://github.com/monad-xyz/monte/pull/978)).

### Runtime & Tools
- **[Recorder deployment](operations/deployment.md)** keeps each recorder’s `extra_env` settings separate. Before installing with segment compaction enabled, remove `MARKET_DATA_SEGMENT_SPOOL` and `AVRO_ZSTD_LEVEL` from the shared `monte.env` ([#989](https://github.com/monad-xyz/monte/pull/989)).
- **Nix users** can run `nix develop` for a reproducible development shell or `nix build` to build release binaries ([#919](https://github.com/monad-xyz/monte/pull/919)).
- **[Signal Viewer](core-workflow/signal-viewer.md)** accepts `--colo` with `--source-from-cloud` and fetches displayed books and warmup data ([#992](https://github.com/monad-xyz/monte/pull/992)).
- (perf) **Post-trade CSV export** spends less time formatting repeated numeric values across rows ([#1002](https://github.com/monad-xyz/monte/pull/1002)).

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

### Venues & Order Entry
- **[EdgeX](venues/order-entry/edgex.md) and [Ondo Perps](venues/order-entry/ondo.md)** now support market data and order entry for EdgeX V2 USDC perpetuals and Ondo USD perpetuals ([#931](https://github.com/monad-xyz/monte/pull/931), [#932](https://github.com/monad-xyz/monte/pull/932)).
- **[Kraken Futures](venues/order-entry/kraken-futures.md)** now supports market data and order entry for linear perpetuals ([#918](https://github.com/monad-xyz/monte/pull/918)).
- **[Lighter](venues/order-entry/lighter.md)** can route maker and taker orders through separate API keys. Startup validation rejects a maker-only key configured for general use ([#926](https://github.com/monad-xyz/monte/pull/926), [#930](https://github.com/monad-xyz/monte/pull/930)).
- **Hyperliquid recovery** handles identical modifies without guessing which order received a fill ([#922](https://github.com/monad-xyz/monte/pull/922)).

### Market Data & Signals
- **[`Expression`](signals/expression.md)** adds `floor()` and `mod()`. The XGBoost importer now accepts 2.1 scalar trees with `size_leaf_vector=1` ([#920](https://github.com/monad-xyz/monte/pull/920), [#921](https://github.com/monad-xyz/monte/pull/921)).

### Replay & Simulation
- **[Submit latency](concepts/execution-and-simulator-semantics.md#latency-parameters)** can be set separately for ALO and non-ALO orders with `alo_submit_latency_ms` and `non_alo_submit_latency_ms`. Use `submit_latency_ms` for a shared delay ([#927](https://github.com/monad-xyz/monte/pull/927)).
- **Level fills** now cover ATLAS, Based, CDC, KuCoin, Travix, and Upbit ([#923](https://github.com/monad-xyz/monte/pull/923)).
- **Queue estimates** reset on book loss. Delayed trades can only match a displayed reduction against orders already resting when the reduction arrived ([#924](https://github.com/monad-xyz/monte/pull/924)).

---

## 2026-12-19

### Venues & Order Entry
- **Order action records** now include `post_only` ([#915](https://github.com/monad-xyz/monte/pull/915)).

### Market Data & Signals
- **Recorders** can reconnect WebSockets in process ([#908](https://github.com/monad-xyz/monte/pull/908)).
- **[`Accumulator`](signals/accumulator.md)** accepts `invalid_as_zero=False` to keep the total invalid until reset after a missing or invalid observation. The default still treats invalid values as zero ([#904](https://github.com/monad-xyz/monte/pull/904)).
- **`EMA` and `BollingerBand`** are more numerically stable ([#903](https://github.com/monad-xyz/monte/pull/903)).
- (perf) **Signal evaluation** runs faster when band, trade, or `PassiveOFIImpulse` outputs share calculations ([#910](https://github.com/monad-xyz/monte/pull/910), [#911](https://github.com/monad-xyz/monte/pull/911)).

### Replay & Simulation
- **Venue time** is available on Lighter and wherever replay supplies venue timestamps ([#916](https://github.com/monad-xyz/monte/pull/916), [#917](https://github.com/monad-xyz/monte/pull/917)).
- (perf) **Strategy simulation** uses less memory by streaming venue-time replay ([#909](https://github.com/monad-xyz/monte/pull/909)).

### Runtime & Tools
- **Shutdown** now forwards `cancel_all` to each venue and runs worker sweeps for unresolved orders ([#858](https://github.com/monad-xyz/monte/pull/858)).
- **Data Dashboard** groups pool and namespaced instruments by base asset. Signal Viewer restores the scroll position in dense ladders ([#897](https://github.com/monad-xyz/monte/pull/897), [#898](https://github.com/monad-xyz/monte/pull/898)).

---

## 2026-12-18

### Venues & Order Entry
- **[KURU2](venues/order-entry/kuru2.md)** accepts a relay fee override per submission ([#895](https://github.com/monad-xyz/monte/pull/895)).
- **Hyperliquid** ignores delayed open updates for fully filled orders ([#907](https://github.com/monad-xyz/monte/pull/907)).

### Market Data & Signals
- **[`PassiveOFIImpulse`](signals/passive-ofi-impulse.md)** now matches trades to book reductions at the execution price ([#901](https://github.com/monad-xyz/monte/pull/901)).
- **Recording and replay** preserve recorded quantities through live JSON decoding ([#848](https://github.com/monad-xyz/monte/pull/848)).

---

## 2026-12-17

### Venues & Order Entry
- **[Bitget](venues/order-entry/bitget.md)** now supports native UTA v3 order entry for USDT perpetuals ([#892](https://github.com/monad-xyz/monte/pull/892)).
- **Quoter** skips repricing in all modes when the quote is unchanged ([#890](https://github.com/monad-xyz/monte/pull/890)).
- **[Hyperliquid](venues/order-entry/hyperliquid.md)** lets operators configure how to handle a refusal to arm the dead-man’s switch ([#867](https://github.com/monad-xyz/monte/pull/867)).

### Market Data & Signals
- **Recording downloads** now fetch the segments listed in the manifest returned by `fetch-partition`. Signal sampling keys cached partitions by the persisted venue ([#883](https://github.com/monad-xyz/monte/pull/883), [#887](https://github.com/monad-xyz/monte/pull/887)).
- **[Pendle Limit Order Book](venues/market-data/pendle-lob.md)** records off-chain PT and YT limit books under `PENDLELOB`, separately from on-chain AMM depth ([#873](https://github.com/monad-xyz/monte/pull/873)).
- **Binance USD-M** accepts `TRADIFI_PERPETUAL` contracts. Venue adapters validate asset symbols before resolving markets ([#847](https://github.com/monad-xyz/monte/pull/847), [#878](https://github.com/monad-xyz/monte/pull/878)).

### Replay & Simulation
- **[Simulation latency](concepts/execution-and-simulator-semantics.md#latency-parameters)** now requires explicit submit and cancel delays. Set `submit_latency_ms` and `cancel_latency_ms` in existing configs that relied on defaults ([#864](https://github.com/monad-xyz/monte/pull/864)).

### Runtime & Tools
- **Feed gap recovery** requires a book update before the Strategy resumes. A trade alone can no longer release the hold ([#891](https://github.com/monad-xyz/monte/pull/891)).
- **[Feed settings](concepts/strategies/config.md)** accept `requires_book: false` so a Strategy can quote while that feed’s book is unseeded or crossed. The default remains `true` ([#875](https://github.com/monad-xyz/monte/pull/875)).
- **Actor inputs** now expose `remaining_quantity` and `filled_quantity` on `RestingOrder`. `BookEvent` carries the timestamp of the last applied book update ([#877](https://github.com/monad-xyz/monte/pull/877), [#876](https://github.com/monad-xyz/monte/pull/876)).

---

## 2026-12-16

### Venues & Order Entry
- **Kalshi** added [market data](venues/market-data/kalshi.md) and [order entry](venues/order-entry/kalshi.md) for binary Event and Perp markets ([#862](https://github.com/monad-xyz/monte/pull/862)).
- **[Hyperliquid](venues/order-entry/hyperliquid.md)** backs off recovery reads and retries position queries separately ([#868](https://github.com/monad-xyz/monte/pull/868)).

### Market Data & Signals
- **[Binance](venues/market-data/binance.md)** restarts the recorder when a connection sends no data and labels live minute images as recorder snapshots ([#866](https://github.com/monad-xyz/monte/pull/866), [#870](https://github.com/monad-xyz/monte/pull/870)).

### Runtime & Tools
- **Live Viewer** classifies namespaced markets by their final symbol ([#855](https://github.com/monad-xyz/monte/pull/855)).

---

## 2026-12-15

### Venues & Order Entry
- **[Hyperliquid pipelined modifies](venues/order-entry/hyperliquid.md)** now reuse the same client order ID across a chain of modifies. The adapter matches replies and fills by venue order ID to determine which quote remains live when replies arrive out of order ([#854](https://github.com/monad-xyz/monte/pull/854), [#856](https://github.com/monad-xyz/monte/pull/856)).
- **Hyperliquid recovery** now keeps exposure reserved for unresolved orders ([#863](https://github.com/monad-xyz/monte/pull/863)).
- **[Polymarket NEX support](venues/order-entry/polymarket.md)** now covers partial fills, deferred cancellations, and settlement retries. The adapter tracks trades marked `FAILED` until NEX confirms settlement. Feed subscribers resubscribe after sequence gaps or publisher restarts and reject stale recovery snapshots ([#857](https://github.com/monad-xyz/monte/pull/857)).

### Market Data & Signals
- **[Pendle V2](venues/market-data/pendle.md)** now publishes paired PT and YT books and trades on Monad. [`TimeToExpiry`](signals/time-to-expiry.md) measures remaining time to maturity, and [`ImpliedApy`](signals/implied-apy.md) converts PT or YT prices to annualized yields. Signal Viewer sums quantities at the same displayed price ([#853](https://github.com/monad-xyz/monte/pull/853)).
- **[External feeds](operations/external-feeds.md)** can publish books, trades, and scalar values over NATS. Read scalar values with [`ExternalScalar`](signals/external-scalar.md) and archive feeds to Avro with `envelope_archiver` for replay ([#772](https://github.com/monad-xyz/monte/pull/772)).
- **[On-chain recorders](operations/recorder-setup/chain-event-stream.md)** can now follow a push-based chain event stream over TCP or a Unix socket and use RPC to recover missing finalized blocks or incomplete logs ([#773](https://github.com/monad-xyz/monte/pull/773)).
- (perf) **Feed updates** run faster with a single price-level lookup per order update, and Hyperliquid replay avoids allocations when decoding trade hashes and user addresses. Python research tools also concatenate CSV shards faster and batch upload progress writes ([#837](https://github.com/monad-xyz/monte/pull/837)).

### Replay & Simulation
- **[Historical candle replay](core-workflow/candle-replay.md)** now imports closed OHLCV candles from Binance, Bybit, OKX, and Hyperliquid. Sample [`CandleField`](signals/candle-field.md) once per completed candle and simulate fills at the next open with volume limits, slippage, and fees ([#780](https://github.com/monad-xyz/monte/pull/780)).
- **Multi-instrument simulation** regained regression coverage for a shared global position across `HYPERLIQUID.MONUSDCP` and `LIGHTER.MONUSDCP` using overlapping recordings from both venues ([#852](https://github.com/monad-xyz/monte/pull/852)).

### Runtime & Tools
- **[Headless Signal runner](operations/signal-runner.md)** runs a live Signal graph without a Strategy or Actors. `monte_signal_runner` publishes named outputs to stdout, TCP, or NATS ([#775](https://github.com/monad-xyz/monte/pull/775)).
- **[Feed configuration](concepts/strategies/config.md)** now applies `feed_settings` consistently across live trading, signal sampling, and strategy simulation. Runtime `feed_overrides` can change individual settings per instrument ([#774](https://github.com/monad-xyz/monte/pull/774)).

---

## 2026-12-14

### Venues & Order Entry
- **Hyperliquid HIP-4 outcomes**: Added [market data](venues/market-data/hyperliquid.md), replay, simulator, and [order entry](venues/order-entry/hyperliquid.md) support for HIP-4 binary outcomes (`HYPERLIQUID.OUTCOME.<ID>_<SIDE>`), including `outcomeMeta` resolution, `l2`-only book recording, `spotClearinghouseState` share-position reconciliation, `(0, 1)` probability price bounds, and `1.0 USDC` minimum notional checks ([#823](https://github.com/monad-xyz/monte/pull/823), [#829](https://github.com/monad-xyz/monte/pull/829)).
- **Testnet support & EVM chain registry**: Unified venue `NetworkConfig` (`mainnet` / `testnet`), added a shared EVM chain registry with `Monad Testnet` (`10143`) and fail-fast `eth_chainId` verification, documented testnet workflows in the [testnet guide](operations/testnets.md) ([#833](https://github.com/monad-xyz/monte/pull/833)), and added `"network": "testnet"` order-entry support to [Crystal](venues/order-entry/crystal.md) ([#831](https://github.com/monad-xyz/monte/pull/831)).
- **Perpl removed**: Removed Perpl market data, replay, order entry, runtime, and config support ([#842](https://github.com/monad-xyz/monte/pull/842)).

### Market Data & Signals
- **ATLAS**: Arbitrated real-time `bbo` over 50 ms `order_book` updates via `MergedBook` with gapped-depth fallback, parsed `sourceSequence` from trade IDs, and added sequence-gated leading-trade cleaning ([#832](https://github.com/monad-xyz/monte/pull/832)).
- (perf) **Parallel sharded sampling** can speed up historical dispatch and remote signal sampling. Set `max_workers` or `--max-workers` to run shards concurrently with upfront prefetching and deterministic shard ordering ([#841](https://github.com/monad-xyz/monte/pull/841)).

### Replay & Simulation
- **Tardis.dev backfill & fallback**: Added [Tardis.dev](venues/market-data/tardis.md) historical backfill (`tardis_backfill`) and replay across 13 crypto venues (19 exchange feeds) under colo `trds`, Tier B per-segment fallback with colo-to-colo timestamp shifting for missing primary recordings, and `source_manifest.json` replay provenance manifests ([#819](https://github.com/monad-xyz/monte/pull/819)).
- (perf) **Replay, simulation, and sampling performance** improved by reusing thread-local zstd decoders across Avro blocks, decoding Tardis payloads by Avro union branch index, replacing `O(N^2)` lookahead scans in `signal_sampling` with FIFO queues and min-heaps, and adding `O(1)` uncrossed fast paths in `LevelBook` ([#835](https://github.com/monad-xyz/monte/pull/835)).
- (perf) **KURU2 replay performance** improved with a compact KURU2 replay projection that parses numeric strings directly and skips unused columns. Release builds now use `lto = "thin"` and guard `Feed::apply_book_update_uncrossed` with `touch_may_cross()` ([#836](https://github.com/monad-xyz/monte/pull/836)).

### Runtime & Tools
- **KURU2 Relay telemetry**: Omitted `native_balance` for gasless KURU2 Kuru Relay strategies so wallet telemetry does not report `0 MON` and trigger false out-of-gas alerts ([#838](https://github.com/monad-xyz/monte/pull/838)).

---

## 2026-12-13

### Venues & Order Entry
- **Based (Atlas)**: Added [market data](venues/market-data/based.md) and [order entry](venues/order-entry/based.md) for Based on Zero, including atomic perp modifies and a 30 s dead-man's switch ([#757](https://github.com/monad-xyz/monte/pull/757)).
- **Polymarket**: Added opt-in `bytes32` `builder_code` attribution for V2/V3 orders ([#816](https://github.com/monad-xyz/monte/pull/816)).
- **Reconnect recovery**: Drained queued commands after the final recovery await so pre-disconnect intents are not sent into a new session ([#817](https://github.com/monad-xyz/monte/pull/817)).

### Market Data & Signals
- **Aerodrome / Aero Slipstream**: Added [market data](venues/market-data/slipstream.md) recording for Slipstream CLMM pools on Base and Elysium ([#785](https://github.com/monad-xyz/monte/pull/785)).
- **Venue-specific raw market-data updates**: Enabled Signals to subscribe directly to raw market-data updates carrying venue-specific trade metadata across live recording and replay (Binance, Bybit, Coinbase, Hyperliquid, Lighter, and OKX) ([#810](https://github.com/monad-xyz/monte/pull/810)).
- **`AggressorTradeImpulse` Signal**: Added the [`AggressorTradeImpulse`](signals/aggressor-trade-impulse.md) Signal to reconstruct multi-print aggressor sweeps across packet boundaries using venue-specific grouping keys (such as taker order IDs on Coinbase and Lighter, transaction/taker identity on Hyperliquid and on-chain venues, or venue timestamp and side elsewhere) ([#810](https://github.com/monad-xyz/monte/pull/810)).
- **OKX**: Split `bbo-tbt` and `trades` onto a dedicated fast WebSocket separate from 400-level `books` ([#809](https://github.com/monad-xyz/monte/pull/809)).
- (perf) **Binance** processes book updates faster by bypassing `LocalBook` when overlays are inactive and indexing overlays in a `BTreeMap` ([#813](https://github.com/monad-xyz/monte/pull/813)).
- (perf) **ATLAS** reduces allocations by parsing WebSocket frames in one pass and borrowing strings from the frame ([#811](https://github.com/monad-xyz/monte/pull/811)).

### Replay & Simulation
- (perf) **Offline replay** runs faster with direct Avro decoding ([#810](https://github.com/monad-xyz/monte/pull/810)).
- (perf) **Replay** reads Avro headers faster by skipping full schema parsing ([#815](https://github.com/monad-xyz/monte/pull/815)) and avoids per-row allocations on Aftermath Perps ([#814](https://github.com/monad-xyz/monte/pull/814)).

---

## 2026-12-12

### Venues & Order Entry
- **ATLAS**: Added [market data](venues/market-data/atlas.md) (`0ms` 500-level diffs and trades) and [order entry](venues/order-entry/atlas.md) with delegated instruction keys, multi-writer nonce channels, and cursor-resumable `afterReportNo` execution-report replay ([#792](https://github.com/monad-xyz/monte/pull/792)).
- **QFEX**: Added [market data](venues/market-data/qfex.md) and [order entry](venues/order-entry/qfex.md) for QFEX perpetuals, with Trade WebSocket execution, pre-ack client-order-ID cancels, `cancel_on_disconnect`, and `ALO` speed-bump handling ([#806](https://github.com/monad-xyz/monte/pull/806)).
- **[Polymarket](venues/order-entry/polymarket.md)** now supports order entry and simulation ([#791](https://github.com/monad-xyz/monte/pull/791)).
- **Multi-chain CLMMs**: Added multi-chain EVM naming (`Ethereum`, `Monad`, `HyperEVM`, `Base`, `Arbitrum One`, `Elysium`), inverted `UNIV3` pools, per-chain RPCs, and deployments ([#784](https://github.com/monad-xyz/monte/pull/784)).

### Market Data & Signals
- **Binance**: Arbitrated `@bookTicker` over depth, added USD-M `@depth@0ms` fast lane, and added Spot SBE binary streams ([#803](https://github.com/monad-xyz/monte/pull/803)).
- **OKX**: Arbitrated 10 ms `bbo-tbt` over 100 ms `books`, added VIP WebSocket login (`books-l2-tbt` / `books50-l2-tbt`), and dropped port `8443` ([#802](https://github.com/monad-xyz/monte/pull/802)).
- **Bybit**: Split fast and deep WebSocket lanes and added an optional MMWS SBE binary fast lane ([#799](https://github.com/monad-xyz/monte/pull/799)).
- **Bitget & KuCoin**: Switched Bitget to v3 binary SBE (`books1` and `books50`) and arbitrated KuCoin UTA `obu` `depth=1` over `increment@10ms` ([#800](https://github.com/monad-xyz/monte/pull/800)).
- **Coinbase**: Switched trades from Advanced Trade to Coinbase Exchange `matches`, added `takerOrderId`/`makerOrderId`, and added single-pass JSON routing ([#796](https://github.com/monad-xyz/monte/pull/796)).
- **Lighter**: Arbitrated per-nonce `ticker` BBO over 50 ms `order_book`, added trade account/order IDs and WebSocket auth ([#797](https://github.com/monad-xyz/monte/pull/797)), and filtered older trades on startup to seed `seen_trades` ([#793](https://github.com/monad-xyz/monte/pull/793)).
- (perf) **Kraken** lowers market data latency by publishing non-crossed diffs before CRC32 verification. Default book depth is now 500 ([#807](https://github.com/monad-xyz/monte/pull/807)).
- (perf) **Gate recording performance** improved with the switch to v4 binary SBE ([#798](https://github.com/monad-xyz/monte/pull/798)).

### Runtime & Tools
- **KURU2**: Included reconciliation block height in fatal shutdown reasons ([#781](https://github.com/monad-xyz/monte/pull/781)).

---

## 2026-12-11

### Venues & Order Entry
- **Extended**: Added [market data](venues/market-data/extended.md) (10 ms BBO merged over 100 ms full book) and [order entry](venues/order-entry/extended.md) with SNIP-12 Starknet signing, `massCancel`, and a 30 s dead-man's switch ([#769](https://github.com/monad-xyz/monte/pull/769)).
- **Aftermath Perps (Sui)**: Added order-by-order [market data](venues/market-data/aftermath-perps.md) (Sui gRPC v2 checkpoints and GraphQL B+ tree seeding) and direct Move PTB [order entry](venues/order-entry/aftermath-perps.md) with `AddressBalanceGas` and Ed25519/ML-DSA-65/Hybrid signing ([#758](https://github.com/monad-xyz/monte/pull/758)).
- **Travix**: Added [market data](venues/market-data/travix.md) (with FNV-1a checksums) and [order entry](venues/order-entry/travix.md) for Travix perpetuals ([#764](https://github.com/monad-xyz/monte/pull/764)).
- **KURU2**: Batched slot and balance reconciliation via Multicall3 and added `--disable-kuru2-reconcile` ([#762](https://github.com/monad-xyz/monte/pull/762)).
- **Uniswap v4**: Added support for inverted quote-`currency0` pools ([#761](https://github.com/monad-xyz/monte/pull/761)).

### Market Data & Signals
- **[Polymarket](venues/market-data/polymarket.md)** market data now combines sweeps at the same timestamp and verifies the BBO ([#766](https://github.com/monad-xyz/monte/pull/766)).
- **Hyperliquid**: Ignored duplicate or older `l2` diffs arriving after an initial snapshot ([#777](https://github.com/monad-xyz/monte/pull/777)).
- **Pyth Pro**: Added [Pyth Pro](venues/market-data/pyth.md) (`PYTH`) aggregated price feeds across three redundant WebSocket endpoints with historical REST backfill ([#760](https://github.com/monad-xyz/monte/pull/760)).

### Replay & Simulation
- **`--live-sim`**: Added simulated fill latency, overdue timer priority, and backlog recovery ([#779](https://github.com/monad-xyz/monte/pull/779)).
- **`feed_replay`**: Printed `MultiLevelUpdate` level entries ([#776](https://github.com/monad-xyz/monte/pull/776)).
- **`feed_replay`**: Printed `venue_timestamp` in replay output ([#767](https://github.com/monad-xyz/monte/pull/767)).

### Runtime & Tools
- **Empty-book recording**: Recorded strategy actions and fills while the quoted book is empty ([#771](https://github.com/monad-xyz/monte/pull/771), [#778](https://github.com/monad-xyz/monte/pull/778)).

---

## 2026-12-10

### Venues & Order Entry
- **Risk controls**: Added per-instrument price collars and valued order notional at `max(price, reference)` ([#746](https://github.com/monad-xyz/monte/pull/746)).

### Market Data & Signals
- **Perpl** clamps unsigned 64-bit Avro fields to `i64::MAX` ([#750](https://github.com/monad-xyz/monte/pull/750)).

### Replay & Simulation
- **`--live-sim` mode**: Added `--live-sim` execution mode to run strategies against live NATS market data with the exchange simulator ([#721](https://github.com/monad-xyz/monte/pull/721)).

### Runtime & Tools
- **Live Viewer** displays the full midpoint price and keeps the midpoint row fixed ([#752](https://github.com/monad-xyz/monte/pull/752)).
- **Deployment** verifies release bundle hashes with `SHA256SUMS` and sets permissions on `monte.env` and `rclone.conf` to `0600` ([#748](https://github.com/monad-xyz/monte/pull/748), [#751](https://github.com/monad-xyz/monte/pull/751)).
- **File safety** prevents symlink escapes during manifest extraction and confines signal sampling output paths, with CSV escaping and atomic writes ([#747](https://github.com/monad-xyz/monte/pull/747), [#749](https://github.com/monad-xyz/monte/pull/749)).

---

## 2026-12-09

### Venues & Order Entry
- **Dead-man's switches**: Armed venue-side dead-man's switches on Hyperliquid (`scheduleCancel`) and OKX (`cancel-all-after`) ([#741](https://github.com/monad-xyz/monte/pull/741)).
- **KURU2** added periodic in-run slot/position reconciliation, fill-price validation, `https://` RPC enforcement, and Relay resend restrictions with on-chain verification of superseded intents ([#730](https://github.com/monad-xyz/monte/pull/730), [#732](https://github.com/monad-xyz/monte/pull/732), [#737](https://github.com/monad-xyz/monte/pull/737)).
- **Crystal & Perpl** verified empty `eth_getLogs` against `logsBloom`, failed closed on Crystal no-op cancels/replaces ([#734](https://github.com/monad-xyz/monte/pull/734)), cancelled own-market orders before refusing startup on foreign resting orders, and filtered fatal sweeps ([#738](https://github.com/monad-xyz/monte/pull/738)).
- **Binance** reconciled execution-status-unknown replies and guarded rejected orders ([#735](https://github.com/monad-xyz/monte/pull/735)).
- **EVM gas defaults** now cap the EIP-1559 maximum fee and priority tip ([#740](https://github.com/monad-xyz/monte/pull/740)).
- **Uniswap v3 & v4 order entry**: Added on-chain CLMM order entry on Monad via `MonteClmmExecutor`, supporting single-sided LP range limits, atomic replaces, swaps, and `cancelAll` ([#692](https://github.com/monad-xyz/monte/pull/692)).
- **Hyperliquid** enabled the `"f": true` fast-cancel flag on `cancelByCloid` ([#716](https://github.com/monad-xyz/monte/pull/716)).
- **Lighter** mapped error code `23000` to `RateLimited` ([#718](https://github.com/monad-xyz/monte/pull/718)).

### Market Data & Signals
- **Feed staleness timers** no longer reset when off-chain minute book images repeat a frozen book ([#731](https://github.com/monad-xyz/monte/pull/731)).
- **On-chain verification** now has a deadline ([#733](https://github.com/monad-xyz/monte/pull/733)).
- **`TreeEnsemble` Signal**: Added the [`TreeEnsemble`](signals/tree-ensemble.md) Signal and `xgboost_to_signal` converter for running gradient-boosted tree models in the Rust Signal graph ([#723](https://github.com/monad-xyz/monte/pull/723)).
- **Hyperliquid** switched the recorder to the WebSocket `l2` stream ([#720](https://github.com/monad-xyz/monte/pull/720)).
- **Lighter** added continuity checks for `order_book` `begin_nonce` ([#719](https://github.com/monad-xyz/monte/pull/719)).

### Replay & Simulation
- **Lighter simulation** now models `account_type` speed bumps, single-key FIFO ordering, and tier fees ([#722](https://github.com/monad-xyz/monte/pull/722)).
- **Cross-platform determinism**: Switched Signals and the simulator to pure-Rust `libm` ([#715](https://github.com/monad-xyz/monte/pull/715)).

### Runtime & Tools
- **NATS** now enforces authorization with a zero-downtime rollout ([#728](https://github.com/monad-xyz/monte/pull/728)).
- **Live Viewer** adds control tokens, read-only mode, and safeguards for non-loopback addresses ([#729](https://github.com/monad-xyz/monte/pull/729)).
- **Host security** improves wallet and archive lock file handling and runs remote SSH commands as the service user ([#736](https://github.com/monad-xyz/monte/pull/736), [#739](https://github.com/monad-xyz/monte/pull/739)).
- **Runtime safety** ensures `LiveWake::take` drains `eventfd`. Live Viewer checks the `Host` allowlist and validates `Origin` ([#724](https://github.com/monad-xyz/monte/pull/724), [#726](https://github.com/monad-xyz/monte/pull/726)).
- **Recorder safety** prevents `MIN_TICK` panics and isolates per-pool failures in the CLMM recorder. Segment uploads verify SHA-256 and enforce path containment ([#725](https://github.com/monad-xyz/monte/pull/725), [#727](https://github.com/monad-xyz/monte/pull/727)).

---

## 2026-12-08

Public release of **monte**.

### Venues & Order Entry
- **Order management** rolls back order state on aborted intent batches and failed sends ([#663](https://github.com/monad-xyz/monte/pull/663)).
- **Perpl** walks the chain when starting a fresh follow with an empty archive ([#664](https://github.com/monad-xyz/monte/pull/664)).
- (perf) **Lighter and HelloTrade order entry** has lower latency. Loopback NATS connections no longer busy-poll ([#661](https://github.com/monad-xyz/monte/pull/661)).

### Runtime & Tools
- **Runtime configuration** is validated against the Signal registry ([#685](https://github.com/monad-xyz/monte/pull/685)).
- **Extension repos**: Added extension-repo commit stamping in CLIs and staging ([#686](https://github.com/monad-xyz/monte/pull/686)).
- **Runtime hardening**: Added runtime safety guards ([#662](https://github.com/monad-xyz/monte/pull/662)), finite-snapshot assertions, and a malformed-envelope circuit breaker ([#668](https://github.com/monad-xyz/monte/pull/668)).

---

## 2026-12-07

Pre-release changes.

### Venues & Order Entry
- **Strategy control** verifies the target `strategy_id` ([#631](https://github.com/monad-xyz/monte/pull/631)).
- **KURU2 Relay** reads shutdown sweep slots at finalized blocks ([#641](https://github.com/monad-xyz/monte/pull/641)).
- **On-chain recovery** settles unconfirmed nonces and bypasses latched `RpcTransport` faults during fatal sweeps. Async RPC waits preserve EVM poll failure counts ([#638](https://github.com/monad-xyz/monte/pull/638), [#652](https://github.com/monad-xyz/monte/pull/652), [#655](https://github.com/monad-xyz/monte/pull/655)).
- **Crystal** seeds untracked fills and suppresses deferred `Place` entries from the same transaction ([#636](https://github.com/monad-xyz/monte/pull/636)).
- **HelloTrade** handles object-valued report messages and accounts for fees during reconnect ([#648](https://github.com/monad-xyz/monte/pull/648), [#651](https://github.com/monad-xyz/monte/pull/651)).
- (perf) **Order-entry parsing** reduces allocations by borrowing data directly from incoming WebSocket frames ([#646](https://github.com/monad-xyz/monte/pull/646)).
- (perf) **Lighter signing performance** improves by precomputing Schnorr commitments during idle time with a 7-bit generator table ([#647](https://github.com/monad-xyz/monte/pull/647)).

### Market Data & Signals
- **Signals**: Interleaved EOP dependency propagation in topological order ([#649](https://github.com/monad-xyz/monte/pull/649)).
- (perf) **Hyperliquid** reduces the size of BBO updates by emitting compact `BookDelta` messages ([#653](https://github.com/monad-xyz/monte/pull/653)).
