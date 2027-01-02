# Pendle Limit Order Book (PENDLELOB) Market Data

Live-only off-chain limit order book for Pendle V2 markets over Pendle's public Socket.IO stream (`wss://api-v2.pendle.finance/socket.io/`), normalizing pure limit-order depth (`includeAmm = false`) into paired Principal Token (`PT`) and Yield Token (`YT`) books quoted in the Standardized Yield (`SY`) token's `accountingAsset`.

| | |
| --- | --- |
| **Products & IDs** | Multi-chain Pendle PT and YT limit order books (`PENDLELOB.<chain ID>.<PT\|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>`, e.g. `PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C`, `PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C`) |
| **Chains** | Ethereum (`1`), BNB Smart Chain (`56`), Monad (`143`), X Layer (`196`), HyperEVM (`999`), Robinhood Chain (`4663`), Base (`8453`), Plasma (`9745`), Arbitrum One (`42161`) |
| **Book** | Full limit-order L2 snapshots (`BookSnapshot`) pushed every few seconds per subscribed room at configurable implied-APY `precision_decimal` (`0` to `3`, default `3` = `0.001%` = `0.1 bp` APY), pure limit orders only (`includeAmm = false`); uncapped (`caps_book_depth = false`) |
| **Trades vs. book** | **Optional on-chain `OrderFilledV2` fills** (Socket.IO streams book snapshots only; when a chain RPC is configured or `PENDLE_LOB_ENABLE_FILLS=true`, the recorder watches `PendleLimitRouter.OrderFilledV2` and `YT.NewInterestIndex` logs and emits paired `PT` and `YT` trade prints; `trades_lead_the_book = false`). [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none. The contract has no such order type |
| **Per-event updates** | **Trades only** (book updates arrive as periodic full snapshots on each room; on-chain `OrderFilledV2` fills emit individual trade prints when enabled) |
| **Same-event correlation** | **Archived fills carry `tradeId`** (`<tx_hash>:<log_index>`). Book frames carry no sequence number or order ID; paired `PT` and `YT` updates share the same `receivedTimestampNs` |
| **Venue time ⇒ distinct event** | **No** (Socket.IO frames have no server timestamp and multiple fills can share a block timestamp) |
| **Clock** | Replay and live envelopes run on `receivedTimestampNs` (recorder observe time, monotonic per instrument across snapshots and fills); `supports_venue_time`: **no** |
| **Seeding & backfill** | Seeds on the first non-empty book snapshot (`feed_waits_for_a_snapshot = true`); **live-only** book (no backfill). The recorder [recovers missed trades](#trades-missed-during-a-restart) from the chain at startup |
| **Simulation & trading** | **Simulatable** (`QueueModel::PendleLob`, APY-keyed level images on receive time; `fees_bps` must give the taker fee) · No order entry |
| **Units** | Natural `PT` or `YT` units (`10^pt_decimals`), quoted in `accountingAsset`. Prices lie in `(0, 1)`. Listed in `BASE_UNIT_VENUES`; no `instrument-metadata.json` entry is needed. |
| **Config hot-reload** | No (restart `monte-recorder-<name>` after editing `instruments`) |

::: warning Watch out
- **Pure limit orders only (`includeAmm = false`):** `PENDLELOB` carries only off-chain Pendle limit orders and excludes on-chain AMM liquidity. Combine `PENDLELOB.*` with [`PENDLE.*`](pendle.md) when you need both the limit order book and the on-chain AMM curve side by side without double-counting depth.
- **Run one service for all markets.** Each `order-book` event omits the market and chain, so the recorder opens one socket per market. PT and YT share that socket. A connection failure restarts all markets together. A venue-wide archive lock prevents a second writer.
- **Separate book and fill streams:** Pendle's Socket.IO stream pushes book images only with no server timestamp. When a chain RPC is available (or `PENDLE_LOB_ENABLE_FILLS=true`), the recorder also polls on-chain `PendleLimitRouter` (`OrderFilledV2`) fills and `YT.NewInterestIndex` updates, attributing each fill to both paired `PT` and `YT` instruments. All rows run on local monotonic `receivedTimestampNs`.
- **Book validity.** Pendle can publish a locked book (`best_bid == best_ask`). The recorder preserves both sides and their quantities, and the Feed stays valid. This also applies when rounding locks only the YT book. Pendle never matches two makers, so a book can also stay crossed (`best_bid > best_ask`), for days on some markets. The recorder keeps every level and warns once when the cross starts. The Feed then reports a crossed book, which holds strategies until it uncrosses.
- **`caps_book_depth` is `false`:** `YT` tokens trade near zero (e.g. `~0.0056 USDe` on Monad `sUSDe`), where bps-based depth capping would drop most resting `YT` levels.
- **Book snapshots are not order-flow impulses:** every frame is a full `BookSnapshot`. `PassiveOFIImpulse` treats a book snapshot as a resync and does not score it as passive flow, so on `PENDLELOB` that signal stays at 0 when the resting book changes. Book-state signals (`BookField`, `Midpoint`, `Microprice`, `PriceForNotional`, `PriceForSize`, `PriceForRestingQuantity`) update on each image; `ImpliedApy` and `TimeToExpiry` recompute from the graph clock (`now_ns`).
- **Live-only book:** a stopped recorder leaves a permanent gap in the book. Pendle's API cannot fill it. Only the trades [can be recovered](#trades-missed-during-a-restart).
:::

Related venue page for on-chain AMM liquidity on the same markets: [Pendle V2 AMM (PENDLE)](pendle.md).

## How the Feed Works

### Instruments

The recorder resolves each market at startup from Pendle's public REST API (`GET https://api-v2.pendle.finance/core/v1/{chain_id}/markets/{market_address}`) with no EVM RPC endpoint required. By default it records both the Principal Token (`PT`) and the Yield Token (`YT`). Set `kind` to `"pt"` or `"yt"` to record just one.

For example, this recorder entry selects the `sUSDe` market on Monad maturing on 28 January 2027:

```json
{"chain_id": 143, "market_address": "0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b"}
```

| Instrument | Resolved instrument ID |
| --- | --- |
| Principal Token | `PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C` |
| Yield Token | `PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C` |

Here `SUSDE` identifies the yield-bearing asset (`sUSDe`). **Both books quote prices in `USDe`**, the SY's `accountingAsset`. The instrument ID omits the quote asset and shares the exact symbol format of [`PENDLE`](pendle.md#instruments), differing only in the `PENDLELOB.` venue prefix.

Each instrument ID follows the form `PENDLELOB.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>`:

- `<ASSET>` is the sanitized `SY.symbol()` with leading `SY-` and trailing `-scaled18` stripped, the same rule as [`PENDLE`](pendle.md#instruments).
- `<DDMMMYYYY>` is `expiry` formatted in UTC.
- `<ADDR6>` is the first six hex digits after `0x` in `market_address`, uppercased. This reduces the chance of an ID collision when multiple pools share the same asset and expiry. Two addresses can still share the same prefix.

Startup validation checks:

- **Chain allowlist:** `chain_id` must be one of `1` (Ethereum), `56` (BNB Smart Chain), `143` (Monad), `196` (X Layer), `999` (HyperEVM), `4663` (Robinhood Chain), `8453` (Base), `9745` (Plasma), or `42161` (Arbitrum One). One unit can record markets on multiple chains.
- **Limit-order whitelist:** `isWhitelistedLimitOrder` must be `true` in the REST market response.
- **Decimals check:** `pt.decimals`, `yt.decimals`, and `accountingAsset.decimals` must agree (and be at most `38`), matching Pendle's wire convention where `pySize` and `notionalSize` both use raw scale `10^pt_decimals`.
- **Precision check:** `precision_decimal` must be an integer in `0..=3` (default `3`, corresponding to `0.001%` = `0.1 bp` implied-APY bucket resolution). Pendle documents no other values. The instrument ID does not include it, so a second precision on the same market is refused.
- **Market definitions:** embedded in every segment header under `market_definition` (`schema_version`, `instrument`, `chain_id`, `token_kind`, `market_address`, `sy_address`, `pt_address`, `yt_address`, `accounting_asset_address`, `pt_symbol`, `sy_symbol`, `accounting_asset_symbol`, `pt_decimals`, `sy_decimals`, `accounting_asset_decimals`, `expiry`, `precision_decimal`). See [Market Definitions](../../architecture/market-definitions.md).

### Book

Each unique `(chain_id, market_address, precision_decimal)` room connects to `wss://api-v2.pendle.finance/socket.io/?EIO=4&transport=websocket`, joins namespace `/pendle-v2`, and sends `["subscribe","market:<chain_id>-<market_address>:order-book:precision-<precision_decimal>"]`.

Each `order-book` snapshot must include at least one of the following arrays. An explicit empty array counts as a snapshot. An event missing both fields is malformed and ends the recorder.

- `shortYieldEntries`: makers offering to buy `PT` (equivalently sell `YT`).
- `longYieldEntries`: makers offering to sell `PT` (equivalently buy `YT`).

Each entry reports `pySize` (in `10^pt_decimals` `PT`/`YT` units) and `notionalSize` (in `10^pt_decimals` `accountingAsset` units). Normalization computes:

```text
pt_price = notionalSize / pySize      (strictly in (0, 1))
yt_price = 1.0 - pt_price             (strictly in (0, 1))
size     = pySize / 10^pt_decimals
```

- **Side mapping:**
  - On `PT`: `shortYieldEntries` form **Bids** (sorted strictly descending by price) and `longYieldEntries` form **Asks** (sorted strictly ascending by price).
  - On `YT`: `longYieldEntries` form **Bids** (sorted strictly descending by price) and `shortYieldEntries` form **Asks** (sorted strictly ascending by price).
- **Exact PT/YT duality:** `P_YT_bid = 1 - P_PT_ask` and `P_YT_ask = 1 - P_PT_bid` with identical level sizes at every price level. One Socket.IO frame publishes two envelopes at the same `receivedTimestampNs`, one for `PT` and one for `YT`.
- **Duplicate prices & edge entries:** the recorder rounds the integer ratio once so equal prices stay equal at different sizes. Distinct wire entries that normalize to the same `f64` price have their quantities summed into a single level. Entries with zero size, or with `notionalSize >= pySize` (price at or above 1), are skipped. A ratio that is strictly below 1 in integers but rounds up to 1 in `f64` is kept at the last price below 1, so the paired price stays positive and the two prices still sum to 1. If a tiny PT price produces a YT price that rounds to 1, both books omit the level. The recorder checks for a crossed PT book before calculating YT prices so rounding cannot hide a cross on YT.
- **Rate:** about 0.2 snapshots/s per market, or one every 5 seconds.
- **Live stream subjects:** publishes normalized envelopes on `md.pendlelob.<symbol>.default` (with `.` replaced by `_`, e.g. `md.pendlelob.143_pt_susde_28jan2027_9bf15c.default`).

### What the book does not show

A Pendle limit order is a signed offer that Pendle serves off chain. It locks no funds, and the book can lag behind what a taker can really fill. We measured this on Monad USDat with small orders of our own between 24 and 26 December 2026, reading the book about every 12 s:

| Event | In the book |
| --- | --- |
| New order | Shown after 1 to 12 s |
| On-chain cancel | Level still shown 20, 160 and 172 s later (three cancels), in line with the 180 s refresh of the prices |
| Expiry | Level gone about 3 to 6 minutes before the order expired (two orders) |

- **Unfunded orders stay visible.** An order whose maker no longer has the balance or the allowance cannot fill, but the book still shows it. The displayed quantity ahead of an order can therefore be too large, in the archive as in the simulator.
- **The taker chooses the orders.** The contract fills the orders a taker passes and enforces no priority. Of 3,244 decoded fill transactions, 84% went through Pendle's router. The best rate usually goes first. On Monad, 97% of the better-priced orders that takers skipped had almost no balance or allowance left.
- **Age does not decide at one rate.** On Monad, filling the smaller orders whole before the largest one explains 28 of 34 cases, and filling the oldest first explains 15. The book does not show individual orders, so the simulator cannot apply that rule. It puts our order behind the quantity shown at its rate, or in front of it with [`PendleFrontQueue`](../../concepts/simulator-fill-model/level-venues.md#pendle-lob-apy-keyed-levels). Run both to see how much a result depends on that place.

### Trades and book alignment

Pendle's Socket.IO server publishes book snapshots only. Limit-order fills settle on chain through Pendle's deterministic `PendleLimitRouter` proxy (`0x000000000000c9b3e2c3ec88b1b4c0cd853f4321` on all nine supported chains), emitting `OrderFilledV2`.

- **Enabling fill ingestion:** by default (`PENDLE_LOB_ENABLE_FILLS` unset), the recorder watches `OrderFilledV2` on any recorded chain whose HTTP RPC environment variable is set (`ETHEREUM_RPC_URL`, `BSC_RPC_URL`, `RPC_URL` on Monad, `XLAYER_RPC_URL`, `HYPEREVM_RPC_URL`, `ROBINHOOD_RPC_URL`, `BASE_RPC_URL`, `PLASMA_RPC_URL`, or `ARBITRUM_RPC_URL`). Set `PENDLE_LOB_ENABLE_FILLS=true` to require fill watching across every recorded chain (falling back to each chain's default public RPC when its env var is unset), or `PENDLE_LOB_ENABLE_FILLS=false` to disable fill watching completely.
- **RPC requirements for fills:** the watcher treats an empty `eth_getLogs` answer as a block without fills. A load-balanced endpoint can silently lose fills if a lagging replica answers `[]` for a block hash it does not know, instead of an error. Public endpoints can also rate-limit the per-block requests (`429`). Point each chain's HTTP RPC variable at a single dedicated node when fills matter, above all `RPC_URL` on Monad and `BASE_RPC_URL` on Base.
- **Startup checks and liveness:** each active chain fill watcher verifies `eth_chainId` against the configured `chain_id`, checks that `PendleLimitRouter` has deployed bytecode (`eth_getCode`), seeds the canonical head header (`eth_getBlockByNumber("latest", false)`), and seeds `YT.pyIndexCurrent()`. An RPC for the wrong chain, or a router without bytecode, ends the recorder at once. An RPC that does not answer does not: the recorder retries every 10 s and records books meanwhile. Live fills start at the chain's latest block once it answers, and the [startup recovery](#trades-missed-during-a-restart) adds the ones from before that. WebSocket `eth_subscribe("newHeads")` setup (when `<CHAIN>_RPC_WEBSOCKET_URL` is set) is bounded by a timeout (capped at `PENDLE_LOB_SILENCE_SECONDS`) and falls back to HTTP polling rather than stalling fills.
- **Canonical log reads:** The watcher verifies that each range starts at a child of the retained ancestor, checks header continuity and requests `eth_getLogs` by `blockHash` for each block, including `NewInterestIndex` lookups. Providers must support this filter and report unknown hashes as errors. A poll can issue up to eight concurrent requests. Missing headers, unknown blocks, and failed historical index reads retry without advancing the cursor. Historical index reads require RPC support for an EIP-1898 `eth_call` block selector with `blockHash` and `requireCanonical: true`. This ties the index to the same chain as the fill logs.
- **Progress and reorgs:** The watcher attempts HTTP polling even when WebSocket notifications go quiet. A scan that advances the cursor resets the silence timer. A stale HTTP response cannot erase a higher pending head seen over either transport. If the cursor stops advancing for longer than `PENDLE_LOB_SILENCE_SECONDS`, the watcher logs `fills stalled` and retries every 10 s. The books and the other chains' fills keep recording. Once the RPC answers, the watcher resumes from its cursor, logs `fills resumed`, and records the fills it missed with their own block time in `timestampNs` and a late `receivedTimestampNs`. The simulator then fills only [orders that were resting at that time](../../concepts/simulator-fill-model/level-venues.md#pendle-lob-apy-keyed-levels). If the recorder restarts during a stall, the [startup recovery](#trades-missed-during-a-restart) adds them. It rescans same-height replacements and shallow reorgs using recent block hashes. Already published orphaned fills remain in the stream. Dispatched fills are stamped after RPC completion and lower-bounded by the last segment rotation cutoff so a delayed fill cannot reopen a finalized Avro segment. For each instrument, a separately flushed batch starts at least one nanosecond after the previous batch ends so replay preserves packet boundaries.
- **Exact price and side normalization:** in Pendle's `LimitMathCore.sol`, `YT.NewInterestIndex` logs on fill blocks keep `pyIndex` exact (refreshing `YT.pyIndexCurrent()` if an earlier block without limit fills moved `_pyIndexStored`). For direct `SY` settlements (`order.token == sy_address`) on `YT_FOR_SY` (`3`) and `SY_FOR_YT` (`2`), `yt_price` is computed directly from exact `SY` proceeds (`netOutputToMaker` or `netInputFromMaker`) without dividing by `(r - 1)`, avoiding integer-truncation amplification on small `YT` fills. For `SY_FOR_PT` (`0`), `PT_FOR_SY` (`1`), and routed non-`SY` settlements (`order.token != sy_address`), `notionalVolume` is denominated in `SY` (PT-equivalent, even when a routed maker/taker settles in a 6-decimal ERC-20 such as USDC). Both paths compute exact single-rounding rational ratios to `f64`:

```text
py_raw   = netOutputToMaker   for SY_FOR_PT (0), SY_FOR_YT (2)
         = netInputFromMaker  for PT_FOR_SY (1), YT_FOR_SY (3)
direct SY YT_FOR_SY / SY_FOR_YT:
  yt_price = (sy_raw * pyIndex / 1e18) / py_raw
  pt_price = 1 - yt_price   (computed from exact rational complement)
SY_FOR_PT / PT_FOR_SY / routed non-SY:
  pt_price = (notionalVolume * pyIndex / 1e18) / py_raw
  yt_price = 1 - pt_price   (computed from exact rational complement)
size     = py_raw / 10^pt_decimals
```

  - `SY_FOR_PT` (`0`) and `YT_FOR_SY` (`3`) consume makers resting in `shortYieldEntries` (`PT` bids / `YT` asks), so the aggressor side is `Sell` on `PT` and `Buy` on `YT`.
  - `PT_FOR_SY` (`1`) and `SY_FOR_YT` (`2`) consume makers resting in `longYieldEntries` (`PT` asks / `YT` bids), so the aggressor side is `Buy` on `PT` and `Sell` on `YT`.
  - The archive keeps `tradeId = "<tx_hash>:<log_index>"`. For reorg deduplication, the watcher remembers the last 4,096 fills by transaction hash, event topics, data, and occurrence within the transaction. Moving a transaction within a block changes its log indices but preserves those identities.
  - Both configured sides (`PT` and `YT`) receive the normalized trade print because a single `OrderFilledV2` removes liquidity from both complementary limit books.
- **No local book cleaning:** `trades_lead_the_book` stays `false` because on-chain fills and off-chain Socket.IO snapshots arrive over independent paths and Socket.IO updates are full images. See [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#pendle-lob).

### Trades missed during a restart

While the recorder is down, for example during an update, it sees neither books
nor trades. **The book of that gap is lost.** The trades stay on chain, so the
next start adds them to the archive:

1. Live recording starts first and is not delayed. Once 16 more blocks exist
   (about 3 minutes on Ethereum), the recorder reads the limit-order fills of the
   last 24 h back from the chain.
2. It compares them with the `tradeId`s in the local archive, for each
   instrument, and records only the missing ones. It logs
   `recovered <n> trade rows missing from the archive`.

This also recovers trades lost for another reason, such as a crash or an RPC that
was down or not configured.

- **Recovered trades arrive late.** `timestampNs` is the block time, and
  `receivedTimestampNs` the time of recovery. For example, a trade of 12:05 missed
  during a restart can be received at 12:20. Replay delivers it at 12:20, as
  live consumers got it, so volume and trade flow signals count it then. For
  research on past trades, group them by `timestampNs`.
- **In a simulation,** a trade received more than 30 s after its block fills only
  [orders that were already resting at that time](../../concepts/simulator-fill-model/level-venues.md#pendle-lob-apy-keyed-levels).
  By default a strategy cancels its orders after 30 s without an update, so
  after a longer gap the recovered trades usually fill nothing. They do not
  make up for the missing book.
- **Only since the recording began.** Trades older than an instrument's first
  segment in those 24 h are left out, so a market you just added starts empty.
- **Keep at least 24 h of segments on the recorder's disk.** The recorder cannot
  see a trade in a segment that was deleted locally, and would record it again if
  older segments remain.
- **Cost:** one `eth_getLogs` per 400 blocks (100 on Monad), so about 20 requests on
  Ethereum and 2,200 on Monad, one at a time. If the provider refuses that
  range, the recorder halves it until one is accepted.
- **If it fails,** the recorder logs why and keeps recording. The next start tries
  again. A reorg while the recorder is down can change a trade's log index and so
  its `tradeId`, which leaves that trade in the archive twice.

Set `PENDLE_LOB_FILLS_CATCH_UP_SECONDS` to look further back, or to `0` to turn
this off.

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder socket-read time).
- **Venue time:** absent on Socket.IO frames. Snapshot rows write `timestampNs = receivedTimestampNs`. Each fill stores its block time in `timestampNs`. Live and replay updates expose that time as `venue_timestamp_ns` when it differs from receive time. Older fills without block time use receive time to estimate APY. See [Clock field per venue](../../reference/market-data-spec/README.md#clock-field-per-venue).

::: details Socket.IO and REST comparison

On 17 December 2026 we subscribed to the Monad USDat market expiring 14 January 2027 and polled `GET /core/v2/limit-orders/book/143` once a second for five minutes from the same host. Both feeds used precision 3 and excluded AMM orders. REST requested the maximum 200 entries. We compared ordered APY and size pairs on both sides using the same monotonic clock.

| Measurement | Socket.IO | REST |
|---|---|---|
| Responses | 60 snapshots | 300 successful requests |
| Time to first book | 5.18 s | 0.91 s |
| Median / p95 | 4.22 / 8.90 s between snapshots | 60 / 393 ms request time |
| First observation of the changed book | 144.660 s | 145.361 s |

Both feeds showed the same two states. Socket.IO exposed the only observed change 701 ms earlier. One change cannot establish a general latency advantage. Request time measures a round trip, not book freshness. The recorder uses Socket.IO because it supplies both `pySize` and `notionalSize`. REST supplied `limitOrderSize` and bucketed implied APY without the notional needed to reproduce the price.
:::

::: details Replay and wire parser measurements

We replayed both books for Monad USDat and sUSDe from 16:41:30 to 16:46:30 UTC on 17 December 2026, with 17 seconds of warmup. A one-second `ClockSampler` sampled midpoint, microprice excluding own orders, top-of-book imbalance, price for notional (25 bps), passive OFI, trade flow imbalance and cumulative trade volume. There were no trades. The release build processed 252 snapshots including warmup and wrote 299 rows.

| Measurement | Result |
| --- | ---: |
| Callgrind instructions, release with debug info and profiling disabled | 17,322,557 |
| Wall time with profiling enabled, median of 11 warm runs | 5.97 ms |
| Avro read / packet normalization, cumulative | 1.969 / 0.132 ms |
| Feed apply / mutate, cumulative | 0.107 / 0.059 ms |
| Parse one WebSocket frame and normalize PT and YT, excluding I/O | 5.7–7.2 µs |

Counters overlap. The largest costs included comparisons and Avro schema parsing. All three runs (plain, Callgrind and profiled) produced byte-identical CSVs. The separate optimized wire benchmark repeated 60 captured USDat frames 1,000 times per run over six runs.
:::

## Gaps and Validity

- **Seeding:** `feed_waits_for_a_snapshot` is `true`; consumers seed on the first non-empty `BookSnapshot` (typically within a few seconds of connecting).
- **Startup.** The recorder opens up to 16 WebSockets concurrently and services each as soon as it connects. Each connection has 15 s to complete the WebSocket upgrade and another 15 s to join the namespace and send the subscription. Control writes time out after at most 15 s.
- **Heartbeats and snapshots** have separate deadlines per room. The recorder answers Engine.IO pings (`"2"` → `"3"`). After the Engine.IO open frame, the read deadline is the server's `pingInterval + pingTimeout`, raised to at least 15 s and capped at `PENDLE_LOB_SILENCE_SECONDS` (default 60). Each room must also deliver its first and subsequent book snapshots within `PENDLE_LOB_SILENCE_SECONDS`. An empty snapshot counts. Heartbeats cannot extend this deadline. A disconnect, error or missed deadline ends the recorder so systemd restarts it.
- **Maturity.** Pendle sends no book after a market matures. The recorder skips a matured market at startup and closes its room at maturity while the other markets keep recording. Remove it from `instruments` at the next edit.
- **Quiet or empty books:** a valid one-sided book keeps the Feed valid; an empty book unseeds the Feed until an order rests again.
- **Feed validity** (unseeded, stale, crossed, gapped) follows [Feed Validity](../../architecture/feed-validity.md).

## Simulation

`PENDLELOB` is simulatable on receive time via `QueueModel::PendleLob` (`crates/simulator/src/simulator/pendle_lob.rs`).

- **APY-native queue tracking:** Pendle makers rest orders at fixed implied APY rather than fixed `accountingAsset` prices. About every 180 s, Pendle's Socket.IO server refreshes its clock and shifts all `PT` prices upward (and `YT` prices downward) without canceling orders, while on-chain `OrderFilledV2` fills print at exact `block.timestamp`. `QueueModel::PendleLob` keys the simulator's `LevelBook` by canonical quantized implied APY (`0.001%` = `1e-5` bucket, matching `precision_decimal = 3`) while inferring the time at which Socket.IO priced each image, so resting queues and consumed liquidity survive both cached repeats and clock refreshes. Prices are compared within the rounding of whole token units. With 6 decimals, a level or fill of a maker trading `YT` is rounded by up to `1 / yt_price` units, because Pendle divides its proceeds by the `YT` price. Simulation reads `pt_decimals` from the recorded `market_definition` segment header, falling back to inferring 6 vs. 18 decimals from observed quantities when `pt_decimals` is absent.
- **Accounting-asset prices externally:** the `Feed`, strategy orders, passive fill prices, aggressive crossing fills, and PnL marks remain in `accountingAsset` prices. Within each APY bucket, executable depth is preserved per exact `accountingAsset` price slice; only an IOC takes them, and only those its exact price reaches. A limit order that crosses the book, post-only or not, rests until a taker fills it: posting on Pendle only signs an offer. A maker arriving through a resting order does not fill it, since Pendle never matches two makers. An order rests at an implied rate, so a passive fill pays the price of that rate at the trade's block time, which drifts from the submitted price as maturity nears. A resting order needs a price strictly between 0 and 1, and is rejected as `price_out_of_range` otherwise. The Quoter does not send such a price: near maturity, it stops asking for `PT` once its ask rounds to 1. IOC orders walk exact-price slices at each slice's own `accountingAsset` price.
- **Expiry:** as soon as simulated time reaches or passes the maturity timestamp encoded in the instrument ID (`T <= 0`), snapshots, trades, and pending submissions or replacements invalidate the book and clear simulated liquidity even without another snapshot arriving.
- **Yield and maturity:** `include_yield=True` counts `YT` interest and redemption at maturity. It needs the same market recorded on `PENDLE`; see [Yield and maturity](pendle.md#yield-and-maturity). Rewards paid for holding a token, such as MON, are counted with [`holder_rewards`](pendle.md#rewards-for-holding-pt-or-yt).
- **Maker rewards:** `maker_rewards` reports what Pendle would have paid the simulated orders; see [Maker rewards](#maker-rewards).
- **Whole token units:** when `pt_decimals <= 8` (for example 6 or 8 decimals), amounts and fees settle in whole units of `10^-pt_decimals` (such as `0.000001` for 6 decimals), as in the contract. A seller's proceeds are rounded down, and a buyer pays the next unit, so a fill price can differ from its rate by up to `10^-pt_decimals / quantity`. The contract rounds in units of the market's `SY`, so where one `SY` is not worth exactly 1 `accountingAsset`, a simulated fill can be about one unit off the real one, and the fee of a `YT` purchase up to `10^-pt_decimals / yt_price` off. Tokens with more than 8 decimals (such as 18) are not rounded, because `f64` cannot hold their last units.
- **Taker fee:** makers pay nothing. Takers pay a fee on the PT value of the fill, even when they trade YT, and it falls with the time left. YT costs little, so the fee can be several percent of what a YT trade costs: on 24 December 2026, buying 518 YT-USDat on Monad for 1.93 USDat cost 0.058 more in fees (3%). Set `fees_bps` to the market's annual rate, for example `{"PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8": {"taker_per_year": 20.16}}`. The current rate is `feeRate` in Pendle's [market list](https://api-v2.pendle.finance/core/v1/143/markets/active) times 10,000. Pendle sets it per market and changes it every few days: this market moved between 13.8 and 23.6 bps from August to December 2026. For a past period, call `getLnFeeRateRoot(<YT address>)` on the limit router at a block of that period, then `feeRate = exp(result / 1e18) - 1`. A flat `taker` also works, but `fees_bps` must stay below 100 bps, too little for most YT. With `f = (1 + feeRate)^(years left)`, the fee is `pt_price * size` times:
  - `1 - 1/f` when the taker sells PT or buys YT.
  - `f - 1` when the taker buys PT or sells YT.
- **Receive time only:** `supports_venue_time` is `false` because Socket.IO snapshots have no venue timestamp. Block time determines the APY of a fill. Receive time determines when the simulator processes it.

See [Pendle LOB (APY-Keyed Levels)](../../concepts/simulator-fill-model/level-venues.md#pendle-lob-apy-keyed-levels) for details.

## Maker rewards

Pendle pays makers in its own token, PENDLE, for keeping limit orders close to
the market's implied APY, filled or not. On some markets this is worth more
than the spread, so a backtest without it can undervalue a maker. By default a
simulation leaves it out. Set `maker_rewards` on a `StrategySimulation` or
`StrategySimulationBatch` to add `maker_rewards_quote` to the summary, in the
`accountingAsset`:

```python
simulation = replace(
    simulation,
    maker_rewards={
        "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8": {
            "long_per_day": 14.5,   # what Pendle pays all makers on this side
            "short_per_day": 6.8,
        }
    },
)
summary = simulation.run(".").summary
print(summary["pnl"], summary["maker_rewards_quote"])
```

`maker_rewards_quote` is **not part of `pnl`**. It never changes what the
Strategy does, its positions or its drawdown.

### How Pendle splits the rewards

Each side of a market pays a fixed amount per day. The long side is makers who
sell `PT` or buy `YT`, the short side makers who buy `PT` or sell `YT`. An order
qualifies while its implied APY is within the side's range around the market's
current one. Makers share the side's amount by the `PT` value of their
qualifying orders:

```text
share   = ours / (ours + others)          (PT value = size * pt_price)
rewards = min(side amount * share, 100% a year of our capital)
```

**Our own orders lower the rate.** Pendle's website shows the return for the
makers already there. For example, a side pays 7 a day and holds 3.4 million of
qualifying orders. Adding 3 million earns `7 * 3 / 6.4 = 3.3` a day, not the `6.2`
that the displayed rate suggests. The simulator counts our orders in the total,
on top of the recorded ones.

The capital is what the orders commit: `size * price`, for a buy or a sell. The
limit applies to all our orders on one side together, `PT` and `YT`. `YT` costs
little, so a `YT` order reaches it first.

### Where the numbers come from

Nothing new is recorded. You give the amounts, and the rest is already in the
archive:

| Input | Source |
| --- | --- |
| Amount per day of each side | `long_per_day` and `short_per_day`, in quote. Default 0. |
| Width of each range | `long_range` and `short_range`, as a fraction of the market's implied APY. Default `0.035` and `0.07`, and never under 0.2 percentage points either way, as on Pendle. A few markets use other widths. |
| The market's implied APY | The market's recorded [`PENDLE`](pendle.md) pool, which a backfill can also provide. The run fails without it. |
| The other makers' orders | The recorded `PENDLELOB` book. |

List each market once, by its `PT` or its `YT`. When a simulation trades both,
their orders share the rewards.

Today's amounts and ranges are at
[`/v1/limit-orders/incentive/configs`](https://api-v2.pendle.finance/core/v1/limit-orders/incentive/configs).
A side pays `amountPerSec * 86400` PENDLE a day, so multiply by the PENDLE price
in the `accountingAsset`. Pendle changes the amounts often. For a past week, add up
what every maker received on that side in the
[leaderboard](https://api-v2.pendle.finance/core/docs)
(`/v1/limit-orders/incentive/leaderboard`, with `epochStart` the Unix time in
seconds of that week's Friday 00:00 UTC) and divide by 7.

### What the simulator does

Once a minute it checks which of our orders are resting and in range, counting
only their unfilled size, and applies the formula until the next check.

- **Orders are assumed funded.** Pendle ignores the part of an order the
  wallet cannot cover, but the simulator does not know the wallet's balance.
- **Amounts are constant over a run.** Split a long replay if they changed.
- **Pendle's reaction is not simulated.** A large new maker could lead Pendle to
  change a market's amounts over the following weeks.
- **Selling PENDLE is not modeled.** Lower the amounts if you expect to sell it
  for less.

::: details How the formula was checked

On 27 December 2026 we compared the formula with Pendle's public API:

- **Real payouts.** Over one hour and five markets, makers earned 14.06 PENDLE
  and the formula gave 14.07. Of 66 maker and side pairs, 52 were within 2%. We
  read the orders every four minutes and only for the last 44 minutes, so an
  order changed in the hour explains a larger gap.
- **Effect of our own size.** `/v1/limit-orders/incentive/estimate` gave the same
  rewards for eight sizes, including one that nearly doubled its side.
- **The other makers.** On 252 book sides, the levels in range add up to the
  quantity Pendle marks as qualifying, to the last unit.

Pendle's documentation gives a limit of 200% a year on the short side. Its API
applied 100% on both sides, which is what the simulator uses.
:::

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary & code:** `pendle_lob_recorder` (`crates/market_data_recorder/src/bin/recorder.rs`), market definitions in `crates/venues/src/pendle_lob.rs`, Socket.IO recorder and parser in `crates/market_data/src/pendle_lob/`, replay in `crates/market_data/src/replay/pendle_lob.rs`.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "pendle-lob",
    "binary": "pendle_lob_recorder",
    "instruments": [
      {
        "chain_id": 143,
        "market_address": "0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b",
        "kind": "both",
        "precision_decimal": 3,
        "expected_pt_instrument": "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C",
        "expected_yt_instrument": "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C",
        "comment": "Monad sUSDe 28Jan2027 PT+YT LOB"
      }
    ]
  }
  ```

  To add another market, append its object to the same `instruments` array. Use one precision per market for both PT and YT.

  `"kind"` defaults to `"both"` (`"pt"`, `"yt"`, or `"both"`); `"precision_decimal"` defaults to `3` (`0..=3`); `"comment"` is optional and ignored by the recorder; `"expected_instrument"` (for single-side entries) and `"expected_pt_instrument"` / `"expected_yt_instrument"` assert resolved instrument IDs at startup. For manual runs, set `MARKET_DATA_RECORDED_INSTRUMENTS` to the path of a JSON file containing that `{"instruments": [...]}` object. Restart `monte-recorder-<name>` after editing `instruments`.

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `PENDLE_LOB_REST_URL` | `https://api-v2.pendle.finance/core` | REST base URL for `/v1/{chain_id}/markets/{address}` startup resolution |
  | `PENDLE_LOB_WS_URL` | `wss://api-v2.pendle.finance/socket.io/?EIO=4&transport=websocket` | Engine.IO v4 / Socket.IO v4 WebSocket URL |
  | `PENDLE_LOB_SILENCE_SECONDS` | `60` | Maximum seconds without an order-book snapshot per subscribed room. Also caps read silence, and sets how long a chain's fills may make no progress before the recorder logs them as stalled. The deadline is `pingInterval + pingTimeout` (at least 15 s) capped by this value. Set below 15 to use that tighter bound as-is. Must be at least 1 |
  | `PENDLE_LOB_ENABLE_FILLS` | auto (unset) | `true` requires on-chain `OrderFilledV2` watching on every recorded chain (using default public RPCs if env vars are unset); `false` disables fills; unset enables fills on chains whose HTTP RPC env var (`ETHEREUM_RPC_URL`, `BSC_RPC_URL`, `RPC_URL`, `XLAYER_RPC_URL`, `HYPEREVM_RPC_URL`, `ROBINHOOD_RPC_URL`, `BASE_RPC_URL`, `PLASMA_RPC_URL`, `ARBITRUM_RPC_URL`) is set |
  | `PENDLE_LOB_FILLS_POLL_MS` | `1000` | HTTP `eth_getBlockByNumber` polling interval in milliseconds (minimum `50`) for active fill watchers; WebSocket `newHeads` is also subscribed (with bounded startup timeout and HTTP fallback) when `<CHAIN>_RPC_WEBSOCKET_URL` is set |
  | `PENDLE_LOB_FILLS_CATCH_UP_SECONDS` | `86400` | How far back to look at startup for [trades missing from the archive](#trades-missed-during-a-restart). `0` turns it off |
  | `PENDLE_LOB_LIMIT_ROUTER` | `0x000000000000c9b3e2c3ec88b1b4c0cd853f4321` | Optional override for the `PendleLimitRouter` contract address |

::: details Local smoke-test command
```bash
printf '{"instruments":[{"chain_id":143,"market_address":"0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b","kind":"both"}]}\n' > /tmp/pendle-lob-recorded.json
MARKET_DATA_ROOT=/tmp/pendle-lob-md \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS=/tmp/pendle-lob-recorded.json \
RUN_SECONDS=15 \
cargo run -p monte-market-data-recorder --bin recorder -- pendle_lob
```
:::

### Output

```text
MARKET_DATA_ROOT/pendlelob/events/<chain_id>_<market_address>_{pt,yt}/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- **Live stream:** source is `PENDLELOB`, subject is `md.pendlelob.<symbol>.default` (with `.` replaced by `_`, e.g. `md.pendlelob.143_pt_susde_28jan2027_9bf15c.default`).
- **Schema:** [pendle_lob_event.avsc](../../../crates/market_data/schemas/pendle_lob_event.avsc).

### Venue documentation

- [Pendle Hosted SDK & Limit Order Book API](https://api-v2.pendle.finance/core/docs)
- [Pendle Limit Order Documentation](https://docs.pendle.finance/pendle-v2-dev/LimitOrder/Overview)
