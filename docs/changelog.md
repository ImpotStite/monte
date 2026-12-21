# Changelog

Daily summary of product, venue, signal, simulator, and runtime changes in **monte** since its public release on 2026-12-08.

---

## 2026-12-21

### Venues & Order Entry
- **[EdgeX](venues/order-entry/edgex.md) and [Ondo Perps](venues/order-entry/ondo.md)** now support market data and order entry for EdgeX V2 USDC perpetuals and Ondo USD perpetuals ([#931](https://github.com/monad-xyz/monte/pull/931), [#932](https://github.com/monad-xyz/monte/pull/932)).
- **[Hyperliquid](venues/order-entry/hyperliquid.md)** can trade for a sub-account or vault via `vault_address`. Delayed open updates no longer reopen partially filled IOC orders ([#938](https://github.com/monad-xyz/monte/pull/938), [#942](https://github.com/monad-xyz/monte/pull/942)).
- **Submit stop thresholds** now exclude local reconnect refusals, including unsent [Lighter](venues/order-entry/lighter.md) placements still queued at disconnect ([#962](https://github.com/monad-xyz/monte/pull/962), [#963](https://github.com/monad-xyz/monte/pull/963)).
- **Order handling** rejects post-only IOC orders before dispatch and processes resting orders in creation order. A Quoter now keeps its replacement order when the cancel is refused ([#956](https://github.com/monad-xyz/monte/pull/956), [#947](https://github.com/monad-xyz/monte/pull/947), [#928](https://github.com/monad-xyz/monte/pull/928)).

### Market Data & Signals
- **[`TimeLag`](signals/time-lag.md)** returns the last observation at or before a target time. **[`TradeImpactImpulse`](signals/trade-impact-impulse.md)** sums signed trade notional or price impact within a packet, with configurable size weighting ([#939](https://github.com/monad-xyz/monte/pull/939)).
- **[`TreeEnsemble`](signals/tree-ensemble.md)** accepts an optional clock to control when it evaluates. Signal constructors now require Signal instances for dependencies ([#937](https://github.com/monad-xyz/monte/pull/937), [#944](https://github.com/monad-xyz/monte/pull/944)).
- **Signal sampling** resolves renamed venues consistently in samplers, lookaheads, and inferred feeds. Remote backfills now require `--colo` before work starts ([#952](https://github.com/monad-xyz/monte/pull/952), [#950](https://github.com/monad-xyz/monte/pull/950)).

### Replay & Simulation
- **Simulation** now models Kalshi Event and Perp fills. [Pendle V2](venues/market-data/pendle.md) IOC swaps walk the fee-inclusive PT and YT books. Passive orders are unsupported ([#936](https://github.com/monad-xyz/monte/pull/936), [#943](https://github.com/monad-xyz/monte/pull/943)).
- **Batch simulation** shares feed checks, reuses marks within a cycle, skips empty venue polls, and avoids repeating unchanged Quoter decisions ([#961](https://github.com/monad-xyz/monte/pull/961), [#964](https://github.com/monad-xyz/monte/pull/964), [#965](https://github.com/monad-xyz/monte/pull/965)).

---

## 2026-12-20

### Venues & Order Entry
- **[Kraken Futures](venues/order-entry/kraken-futures.md)** now supports market data and order entry for linear perpetuals ([#918](https://github.com/monad-xyz/monte/pull/918)).
- **[Lighter](venues/order-entry/lighter.md)** can route maker and taker orders through separate API keys. Startup validation rejects a maker-only key configured for general use ([#926](https://github.com/monad-xyz/monte/pull/926), [#930](https://github.com/monad-xyz/monte/pull/930)).
- **Hyperliquid recovery** handles identical modifies without guessing which order received a fill. Order action records now include `post_only` ([#922](https://github.com/monad-xyz/monte/pull/922), [#915](https://github.com/monad-xyz/monte/pull/915)).

### Market Data & Signals
- **[`Expression`](signals/expression.md)** adds `floor()` and `mod()`. The XGBoost importer now accepts 2.1 scalar trees with `size_leaf_vector=1` ([#920](https://github.com/monad-xyz/monte/pull/920), [#921](https://github.com/monad-xyz/monte/pull/921)).

### Replay & Simulation
- **[Submit latency](concepts/execution-and-simulator-semantics.md#latency-parameters)** can be set separately for ALO and non-ALO orders with `alo_submit_latency_ms` and `non_alo_submit_latency_ms`. Use `submit_latency_ms` for a shared delay ([#927](https://github.com/monad-xyz/monte/pull/927)).
- **Venue time** is available on Lighter and wherever replay supplies venue timestamps. Level fills now cover ATLAS, Based, CDC, KuCoin, Travix, and Upbit ([#916](https://github.com/monad-xyz/monte/pull/916), [#917](https://github.com/monad-xyz/monte/pull/917), [#923](https://github.com/monad-xyz/monte/pull/923)).
- **Queue estimates** reset on book loss. Delayed trades can only match a displayed reduction against orders already resting when the reduction arrived ([#924](https://github.com/monad-xyz/monte/pull/924)).

---

## 2026-12-19

### Market Data & Signals
- **Recorders** can reconnect WebSockets in process ([#908](https://github.com/monad-xyz/monte/pull/908)).
- **[`Accumulator`](signals/accumulator.md)** accepts `invalid_as_zero=False` to keep the total invalid until reset after a missing or invalid observation. The default still treats invalid values as zero ([#904](https://github.com/monad-xyz/monte/pull/904)).
- **`EMA` and `BollingerBand`** are more numerically stable. Band, trade, and `PassiveOFIImpulse` outputs share calculations ([#903](https://github.com/monad-xyz/monte/pull/903), [#910](https://github.com/monad-xyz/monte/pull/910), [#911](https://github.com/monad-xyz/monte/pull/911)).

### Replay & Simulation
- **Strategy simulation** now streams venue-time replay ([#909](https://github.com/monad-xyz/monte/pull/909)).

### Runtime & Tools
- **Shutdown** now forwards `cancel_all` to each venue and runs worker sweeps for unresolved orders ([#858](https://github.com/monad-xyz/monte/pull/858)).
- **Data Dashboard** groups pool and namespaced instruments by base asset. Signal Viewer restores the scroll position in dense ladders ([#897](https://github.com/monad-xyz/monte/pull/897), [#898](https://github.com/monad-xyz/monte/pull/898)).

---

## 2026-12-18

### Venues & Order Entry
- **[Bitget](venues/order-entry/bitget.md)** now supports native UTA v3 order entry for USDT perpetuals. [KURU2](venues/order-entry/kuru2.md) accepts a relay fee override per submission ([#892](https://github.com/monad-xyz/monte/pull/892), [#895](https://github.com/monad-xyz/monte/pull/895)).
- **Quoter** skips repricing in all modes when the quote is unchanged ([#890](https://github.com/monad-xyz/monte/pull/890)).
- **Hyperliquid** ignores delayed open updates for fully filled orders ([#907](https://github.com/monad-xyz/monte/pull/907)).

### Market Data & Signals
- **[`PassiveOFIImpulse`](signals/passive-ofi-impulse.md)** now matches trades to book reductions at the execution price ([#901](https://github.com/monad-xyz/monte/pull/901)).
- **Recording and replay** preserve recorded quantities through live JSON decoding. `fetch-partition` downloads the segments listed in its fetched manifest, and signal sampling keys cached partitions by the persisted venue ([#848](https://github.com/monad-xyz/monte/pull/848), [#883](https://github.com/monad-xyz/monte/pull/883), [#887](https://github.com/monad-xyz/monte/pull/887)).

### Runtime & Tools
- **Feed gap recovery** requires a book update before the Strategy resumes. A trade alone can no longer release the hold ([#891](https://github.com/monad-xyz/monte/pull/891)).

---

## 2026-12-17

### Venues & Order Entry
- **[Hyperliquid](venues/order-entry/hyperliquid.md)** lets operators configure how to handle a refusal to arm the dead-man’s switch ([#867](https://github.com/monad-xyz/monte/pull/867)).

### Market Data & Signals
- **[Pendle Limit Order Book](venues/market-data/pendle-lob.md)** records off-chain PT and YT limit books under `PENDLELOB`, separately from on-chain AMM depth ([#873](https://github.com/monad-xyz/monte/pull/873)).
- **Binance USD-M** accepts `TRADIFI_PERPETUAL` contracts. Venue adapters validate asset symbols before resolving markets ([#847](https://github.com/monad-xyz/monte/pull/847), [#878](https://github.com/monad-xyz/monte/pull/878)).

### Replay & Simulation
- **[Simulation latency](concepts/execution-and-simulator-semantics.md#latency-parameters)** now requires explicit submit and cancel delays. Set `submit_latency_ms` and `cancel_latency_ms` in existing configs that relied on defaults ([#864](https://github.com/monad-xyz/monte/pull/864)).

### Runtime & Tools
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
- **Feed updates** now use a single price-level lookup per order update. Replay decodes Hyperliquid trade hashes and user addresses into fixed-size arrays. Python research tools also concatenate CSV shards faster and batch upload progress writes ([#837](https://github.com/monad-xyz/monte/pull/837)).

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
- **Parallel sharded sampling**: Added opt-in parallel shard execution (`max_workers` / `--max-workers`) to historical dispatch and sharded remote signal sampling, with upfront prefetching and deterministic shard ordering ([#841](https://github.com/monad-xyz/monte/pull/841)).

### Replay & Simulation
- **Tardis.dev backfill & fallback**: Added [Tardis.dev](venues/market-data/tardis.md) historical backfill (`tardis_backfill`) and replay across 13 crypto venues (19 exchange feeds) under colo `trds`, Tier B per-segment fallback with colo-to-colo timestamp shifting for missing primary recordings, and `source_manifest.json` replay provenance manifests ([#819](https://github.com/monad-xyz/monte/pull/819)).
- **Replay, simulator & sampling**: Reused thread-local zstd decoders across Avro blocks, decoded Tardis payloads by Avro union branch index, replaced `O(N^2)` lookahead scans in `signal_sampling` with FIFO queues and min-heaps, and added `O(1)` uncrossed fast paths in `LevelBook` ([#835](https://github.com/monad-xyz/monte/pull/835)).
- **KURU2 replay & build**: Added a compact KURU2 replay projection that parses numeric strings directly and skips unused columns, enabled `lto = "thin"` in release builds, and guarded `Feed::apply_book_update_uncrossed` with `touch_may_cross()` ([#836](https://github.com/monad-xyz/monte/pull/836)).

### Runtime & Tools
- **KURU2 Relay telemetry**: Omitted `native_balance` for gasless KURU2 Kuru Relay strategies so wallet telemetry does not report `0 MON` and trigger false out-of-gas alerts ([#838](https://github.com/monad-xyz/monte/pull/838)).

---

## 2026-12-13

### Venues & Order Entry
- **ATLAS**: Added [market data](venues/market-data/atlas.md) (`0ms` 500-level diffs and trades) and [order entry](venues/order-entry/atlas.md) with delegated instruction keys, multi-writer nonce channels, and cursor-resumable `afterReportNo` execution-report replay ([#792](https://github.com/monad-xyz/monte/pull/792)).
- **Based (Atlas)**: Added [market data](venues/market-data/based.md) and [order entry](venues/order-entry/based.md) for Based on Zero, including atomic perp modifies and a 30 s dead-man's switch ([#757](https://github.com/monad-xyz/monte/pull/757)).
- **QFEX**: Added [market data](venues/market-data/qfex.md) and [order entry](venues/order-entry/qfex.md) for QFEX perpetuals, with Trade WebSocket execution, pre-ack client-order-ID cancels, `cancel_on_disconnect`, and `ALO` speed-bump handling ([#806](https://github.com/monad-xyz/monte/pull/806)).
- **Polymarket**: Added opt-in `bytes32` `builder_code` attribution for V2/V3 orders ([#816](https://github.com/monad-xyz/monte/pull/816)).
- **Reconnect recovery**: Drained queued commands after the final recovery await so pre-disconnect intents are not sent into a new session ([#817](https://github.com/monad-xyz/monte/pull/817)).

### Market Data & Signals
- **Aerodrome / Aero Slipstream**: Added [market data](venues/market-data/slipstream.md) recording for Slipstream CLMM pools on Base and Elysium ([#785](https://github.com/monad-xyz/monte/pull/785)).
- **Venue-specific raw market-data updates**: Enabled Signals to subscribe directly to raw market-data updates carrying venue-specific trade metadata across live recording and replay (Binance, Bybit, Coinbase, Hyperliquid, Lighter, and OKX), alongside faster offline replay via direct Avro decoding ([#810](https://github.com/monad-xyz/monte/pull/810)).
- **`AggressorTradeImpulse` Signal**: Added the [`AggressorTradeImpulse`](signals/aggressor-trade-impulse.md) Signal to reconstruct multi-print aggressor sweeps across packet boundaries using venue-specific grouping keys (such as taker order IDs on Coinbase and Lighter, transaction/taker identity on Hyperliquid and on-chain venues, or venue timestamp and side elsewhere) ([#810](https://github.com/monad-xyz/monte/pull/810)).
- **OKX**: Split `bbo-tbt` and `trades` onto a dedicated fast WebSocket separate from 400-level `books` ([#809](https://github.com/monad-xyz/monte/pull/809)).
- **Kraken**: Published non-crossed diffs before CRC32 verification and lowered default book depth to 500 ([#807](https://github.com/monad-xyz/monte/pull/807)).
- **Binance**: Bypassed `LocalBook` when overlays are inactive and indexed overlays in a `BTreeMap` ([#813](https://github.com/monad-xyz/monte/pull/813)).
- **ATLAS**: Switched WebSocket frame parsing to single-pass typed borrowed structs ([#811](https://github.com/monad-xyz/monte/pull/811)).

### Replay & Simulation
- **Replay**: Read Avro header metadata without full schema parsing ([#815](https://github.com/monad-xyz/monte/pull/815)) and eliminated per-row replay allocations on Aftermath Perps ([#814](https://github.com/monad-xyz/monte/pull/814)).

---

## 2026-12-12

### Venues & Order Entry
- **Extended**: Added [market data](venues/market-data/extended.md) (10 ms BBO merged over 100 ms full book) and [order entry](venues/order-entry/extended.md) with SNIP-12 Starknet signing, `massCancel`, and a 30 s dead-man's switch ([#769](https://github.com/monad-xyz/monte/pull/769)).
- **Polymarket**: Added [market data](venues/market-data/polymarket.md) with same-timestamp sweep coalescing and BBO verification ([#766](https://github.com/monad-xyz/monte/pull/766)), plus [order entry](venues/order-entry/polymarket.md) and simulator support ([#791](https://github.com/monad-xyz/monte/pull/791)).
- **Aftermath Perps (Sui)**: Added order-by-order [market data](venues/market-data/aftermath-perps.md) (Sui gRPC v2 checkpoints and GraphQL B+ tree seeding) and direct Move PTB [order entry](venues/order-entry/aftermath-perps.md) with `AddressBalanceGas` and Ed25519/ML-DSA-65/Hybrid signing ([#758](https://github.com/monad-xyz/monte/pull/758)).
- **Multi-chain CLMMs**: Added multi-chain EVM naming (`Ethereum`, `Monad`, `HyperEVM`, `Base`, `Arbitrum One`, `Elysium`), inverted `UNIV3` pools, per-chain RPCs, and deployments ([#784](https://github.com/monad-xyz/monte/pull/784)).

### Market Data & Signals
- **Binance**: Arbitrated `@bookTicker` over depth, added USD-M `@depth@0ms` fast lane, and added Spot SBE binary streams ([#803](https://github.com/monad-xyz/monte/pull/803)).
- **OKX**: Arbitrated 10 ms `bbo-tbt` over 100 ms `books`, added VIP WebSocket login (`books-l2-tbt` / `books50-l2-tbt`), and dropped port `8443` ([#802](https://github.com/monad-xyz/monte/pull/802)).
- **Bybit**: Split fast and deep WebSocket lanes and added an optional MMWS SBE binary fast lane ([#799](https://github.com/monad-xyz/monte/pull/799)).
- **Bitget & KuCoin**: Switched Bitget to v3 binary SBE (`books1` and `books50`) and arbitrated KuCoin UTA `obu` `depth=1` over `increment@10ms` ([#800](https://github.com/monad-xyz/monte/pull/800)).
- **Gate**: Switched market data recording to v4 binary SBE ([#798](https://github.com/monad-xyz/monte/pull/798)).
- **Coinbase**: Switched trades from Advanced Trade to Coinbase Exchange `matches`, added `takerOrderId`/`makerOrderId`, and added single-pass JSON routing ([#796](https://github.com/monad-xyz/monte/pull/796)).
- **Lighter**: Arbitrated per-nonce `ticker` BBO over 50 ms `order_book`, added trade account/order IDs and WebSocket auth ([#797](https://github.com/monad-xyz/monte/pull/797)), and filtered older trades on startup to seed `seen_trades` ([#793](https://github.com/monad-xyz/monte/pull/793)).
- **Hyperliquid**: Ignored duplicate or older `l2` diffs arriving after an initial snapshot ([#777](https://github.com/monad-xyz/monte/pull/777)).

### Replay & Simulation
- **`--live-sim`**: Added simulated fill latency, overdue timer priority, and backlog recovery ([#779](https://github.com/monad-xyz/monte/pull/779)).
- **`feed_replay`**: Printed `MultiLevelUpdate` level entries ([#776](https://github.com/monad-xyz/monte/pull/776)).

### Runtime & Tools
- **Empty-book recording**: Recorded strategy actions and fills while the quoted book is empty ([#771](https://github.com/monad-xyz/monte/pull/771), [#778](https://github.com/monad-xyz/monte/pull/778)).
- **KURU2**: Included reconciliation block height in fatal shutdown reasons ([#781](https://github.com/monad-xyz/monte/pull/781)).

---

## 2026-12-11

### Venues & Order Entry
- **Travix**: Added [market data](venues/market-data/travix.md) (with FNV-1a checksums) and [order entry](venues/order-entry/travix.md) for Travix perpetuals ([#764](https://github.com/monad-xyz/monte/pull/764)).
- **KURU2**: Batched slot and balance reconciliation via Multicall3 and added `--disable-kuru2-reconcile` ([#762](https://github.com/monad-xyz/monte/pull/762)).
- **Uniswap v4**: Added support for inverted quote-`currency0` pools ([#761](https://github.com/monad-xyz/monte/pull/761)).

### Market Data & Signals
- **Pyth Pro**: Added [Pyth Pro](venues/market-data/pyth.md) (`PYTH`) aggregated price feeds across three redundant WebSocket endpoints with historical REST backfill ([#760](https://github.com/monad-xyz/monte/pull/760)).

### Replay & Simulation
- **`feed_replay`**: Printed `venue_timestamp` in replay output ([#767](https://github.com/monad-xyz/monte/pull/767)).

---

## 2026-12-10

### Venues & Order Entry
- **Dead-man's switches**: Armed venue-side dead-man's switches on Hyperliquid (`scheduleCancel`) and OKX (`cancel-all-after`) ([#741](https://github.com/monad-xyz/monte/pull/741)).
- **Risk controls**: Added per-instrument price collars and valued order notional at `max(price, reference)` ([#746](https://github.com/monad-xyz/monte/pull/746)).
- **Venue reliability**:
  - KURU2: Added periodic in-run slot/position reconciliation, fill-price validation, `https://` RPC enforcement, and Relay resend restrictions with on-chain verification of superseded intents ([#730](https://github.com/monad-xyz/monte/pull/730), [#732](https://github.com/monad-xyz/monte/pull/732), [#737](https://github.com/monad-xyz/monte/pull/737)).
  - Crystal & Perpl: Verified empty `eth_getLogs` against `logsBloom`, failed closed on Crystal no-op cancels/replaces ([#734](https://github.com/monad-xyz/monte/pull/734)), cancelled own-market orders before refusing startup on foreign resting orders, and filtered fatal sweeps ([#738](https://github.com/monad-xyz/monte/pull/738)).
  - Binance: Reconciled execution-status-unknown replies and guarded rejected orders ([#735](https://github.com/monad-xyz/monte/pull/735)).
  - EVM gas: Capped default EIP-1559 max fee and priority tip ([#740](https://github.com/monad-xyz/monte/pull/740)).

### Market Data & Signals
- **Market data**: Prevented off-chain minute book images from resetting staleness timers on frozen books ([#731](https://github.com/monad-xyz/monte/pull/731)); bounded on-chain verification walks with a deadline ([#733](https://github.com/monad-xyz/monte/pull/733)); and clamped Perpl Avro `u64` fields to `i64::MAX` ([#750](https://github.com/monad-xyz/monte/pull/750)).

### Replay & Simulation
- **`--live-sim` mode**: Added `--live-sim` execution mode to run strategies against live NATS market data with the exchange simulator ([#721](https://github.com/monad-xyz/monte/pull/721)).

### Runtime & Tools
- **NATS & `LiveViewer`**: Enforced NATS authorization with zero-downtime rollout ([#728](https://github.com/monad-xyz/monte/pull/728)); required control tokens, read-only mode, and non-loopback bind guards in `LiveViewer` ([#729](https://github.com/monad-xyz/monte/pull/729)); and prevented mid-price truncation while keeping the mid row fixed ([#752](https://github.com/monad-xyz/monte/pull/752)).
- **Deployment & file safety**: Added `SHA256SUMS` and bundle hash checks to `ship-release` ([#748](https://github.com/monad-xyz/monte/pull/748)); tightened `monte.env` and `rclone.conf` permissions to `0600` ([#751](https://github.com/monad-xyz/monte/pull/751)); hardened wallet/archive lock files ([#736](https://github.com/monad-xyz/monte/pull/736)); ran remote SSH commands as the service user ([#739](https://github.com/monad-xyz/monte/pull/739)); prevented tarfile symlink escapes in manifest extraction ([#747](https://github.com/monad-xyz/monte/pull/747)); and confined signal sampling output paths with CSV escaping and atomic writes ([#749](https://github.com/monad-xyz/monte/pull/749)).

---

## 2026-12-09

### Venues & Order Entry
- **Uniswap v3 & v4 order entry**: Added on-chain CLMM order entry on Monad via `MonteClmmExecutor`, supporting single-sided LP range limits, atomic replaces, swaps, and `cancelAll` ([#692](https://github.com/monad-xyz/monte/pull/692)).
- **Hyperliquid** enabled the `"f": true` fast-cancel flag on `cancelByCloid` ([#716](https://github.com/monad-xyz/monte/pull/716)).
- **Lighter** mapped error code `23000` to `RateLimited` ([#718](https://github.com/monad-xyz/monte/pull/718)).

### Market Data & Signals
- **`TreeEnsemble` Signal**: Added the [`TreeEnsemble`](signals/tree-ensemble.md) Signal and `xgboost_to_signal` converter for running gradient-boosted tree models in the Rust Signal graph ([#723](https://github.com/monad-xyz/monte/pull/723)).
- **Hyperliquid** switched the recorder to the WebSocket `l2` stream ([#720](https://github.com/monad-xyz/monte/pull/720)).
- **Lighter** added continuity checks for `order_book` `begin_nonce` ([#719](https://github.com/monad-xyz/monte/pull/719)).

### Replay & Simulation
- **Lighter simulation** now models `account_type` speed bumps, single-key FIFO ordering, and tier fees ([#722](https://github.com/monad-xyz/monte/pull/722)).
- **Cross-platform determinism**: Switched Signals and the simulator to pure-Rust `libm` ([#715](https://github.com/monad-xyz/monte/pull/715)).

### Runtime & Tools
- **Runtime & recorder safety**: Always drained `eventfd` in `LiveWake::take` ([#724](https://github.com/monad-xyz/monte/pull/724)); validated runtime configs against the signal registry ([#685](https://github.com/monad-xyz/monte/pull/685)); enforced `Host` allowlist and strict `Origin` checks in `LiveViewer` ([#726](https://github.com/monad-xyz/monte/pull/726)); prevented `MIN_TICK` panics and isolated per-pool failures in the CLMM recorder ([#725](https://github.com/monad-xyz/monte/pull/725)); and enforced segment path containment with upload SHA-256 verification ([#727](https://github.com/monad-xyz/monte/pull/727)).
- **Extension repos**: Added extension-repo commit stamping in CLIs and staging ([#686](https://github.com/monad-xyz/monte/pull/686)).

---

## 2026-12-08

Public release of **monte**.

### Venues & Order Entry
- **Order-entry parsing**: Parsed incoming order-entry WebSocket frames into typed borrowed structs ([#646](https://github.com/monad-xyz/monte/pull/646)).
- **Lighter & HelloTrade**: Precomputed Lighter Schnorr commitments in idle time with a 7-bit generator table ([#647](https://github.com/monad-xyz/monte/pull/647)), and cleared loopback NATS busy-polling while reducing Lighter/HelloTrade order-entry latency ([#661](https://github.com/monad-xyz/monte/pull/661)).
- **Order management & control**: Rolled back order state on aborted intent batches and failed sends ([#663](https://github.com/monad-xyz/monte/pull/663)), and verified target `strategy_id` on strategy control requests ([#631](https://github.com/monad-xyz/monte/pull/631)).
- **On-chain & venue fixes**: Anchored KURU2 Relay shutdown sweep slot reads to finalized blocks ([#641](https://github.com/monad-xyz/monte/pull/641)); settled unconfirmed nonces and bypassed latched `RpcTransport` faults during on-chain fatal sweeps ([#638](https://github.com/monad-xyz/monte/pull/638), [#652](https://github.com/monad-xyz/monte/pull/652)); avoided resetting EVM poll failure streaks on async RPC waits ([#655](https://github.com/monad-xyz/monte/pull/655)); walked the chain on fresh Perpl follow with an empty archive ([#664](https://github.com/monad-xyz/monte/pull/664)); seeded untracked Crystal fills and suppressed deferred same-tx `Place` entries ([#636](https://github.com/monad-xyz/monte/pull/636)); and fixed HelloTrade object-typed report messages and reconnect fee accounting ([#648](https://github.com/monad-xyz/monte/pull/648), [#651](https://github.com/monad-xyz/monte/pull/651)).

### Market Data & Signals
- **Hyperliquid**: Emitted compact `BookDelta` updates for BBO frames ([#653](https://github.com/monad-xyz/monte/pull/653)).
- **Signals**: Interleaved EOP dependency propagation in topological order ([#649](https://github.com/monad-xyz/monte/pull/649)).

### Runtime & Tools
- **Runtime hardening**: Added runtime safety guards ([#662](https://github.com/monad-xyz/monte/pull/662)), finite-snapshot assertions, and a malformed-envelope circuit breaker ([#668](https://github.com/monad-xyz/monte/pull/668)).
