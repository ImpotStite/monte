# Uniswap v4 (UNIV4) Market Data

On-chain concentrated-liquidity AMM feed for Uniswap v4 pools across supported EVM chains (Ethereum `1`, Monad `143`, HyperEVM `999`, Base `8453`, Arbitrum One `42161`, and Elysium `99901`), drawing a 1-bp-per-level book with exact `CurveRange` pricing from PoolManager events and storage.

| | |
| --- | --- |
| **Products & IDs** | Multi-chain Uniswap v4 pools (`UNIV4.<chain ID>.<BASE><QUOTE>_<fee>`, e.g. `UNIV4.143.MONUSDC_500`, `UNIV4.143.CBBTCUSDC_500`) |
| **Chain & finality** | Ethereum (`1`), Monad (`143`), HyperEVM (`999`), Base (`8453`), Arbitrum One (`42161`), Elysium (`99901`) · `default` records **finalized** blocks; `proposed` publishes from proposed blocks |
| **Book** | **Level** book drawn at replay/live from pool state (1 level/tick out to 500 ticks / ~5% either side, with `CurveRange` per level); two streams (`incremental` + 1-minute `snapshot`s) |
| **Trades vs. book** | **Same packet** — each `Swap` emits a `TradeUpdate` (swapper's side) followed by a `MultiLevelBookUpdate`. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none. The pool holds no orders |
| **Per-event updates** | Yes for price/liquidity-moving pool logs — each `Swap`, `ModifyLiquidity`, and `ProtocolFeeUpdated` archives 1:1 and emits updates when touching the ±500-tick window (`Donate` is omitted). |
| **Same-event correlation** | Yes in Avro and on book updates via `(blockNumber, transactionIndex)` / `transactionHash` and `logIndex` (`BlockchainAttrs`); a `Swap`'s `TradeUpdate` carries no `BlockchainAttrs` and is paired positionally right before its `MultiLevelBookUpdate`. |
| **Venue time ⇒ distinct event** | Yes on archived block `timestampNs` (different whole-second block times ⇒ different blocks and transactions; `venue_timestamp_ns` is `None` downstream). |
| **Clock** | Following runs on `receivedTimestampNs`; backfills run on whole-second block time (`timestampNs`); `supports_venue_time`: **no** |
| **Seeding & backfill** | Seeds from PoolManager storage via `extsload` (auto-repairs on window-boundary mismatch); **backfillable** (~2 min for 6 h of MON/USDC) |
| **Simulation & trading** | CLMM fill model (no FIFO queue or book lead) · [UNIV4 Order Entry](../order-entry/univ4.md) |
| **Units** | Units of the named base (`currency0`, or `currency1` for an inverted pool; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart `monte-recorder-univ4` after editing `instruments` |

::: warning Watch out
- **Pools with hooks or dynamic fees are refused:** pools with hooks or a dynamic fee (which only hooks can set) are refused at startup rather than named.
- **Inverted pools flip `currency0`/`currency1` in the book:** when `currency0` has higher quote priority than `currency1` (e.g. `USDC`/`cbBTC` or `MON`/memecoin), the pool is recorded and tradeable with `currency1` as the named base and reciprocal level prices (while the pool key stays in address order).
- **Replay requires a preceding snapshot:** a pool replayed with no snapshot before its events is refused rather than drawn from nothing. Also note that dust swaps print rounded prices (a 0.003 MON swap moves ~27 raw units of USDC, where rounding alone can shift price by a few percent).
:::

Shared on-chain recording behavior (modes, windows, snapshots, resume, finalized blocks, proposed channel): [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

## How the Feed Works

### Instruments

- **Native ID:** the chain and the pool ID. Every v4 pool on a chain lives in one contract (the chain's PoolManager), which names it by the hash of its key: `currency0`, `currency1`, `fee`, `tick_spacing`, and `hooks`. Because nothing on chain maps a pool ID back to its key, recorded instruments list both:

  ```json
  {"chain_id": 143,
   "pool_id": "0x18a9fc874581f3ba12b7898f80a683c66fd5877fd74b26a85ba9a3a79c549954",
   "currency0": "0x0000000000000000000000000000000000000000",
   "currency1": "0x754704bc059f8c67012fed69bc8a327a5aafb603",
   "fee": 500, "tick_spacing": 10,
   "hooks": "0x0000000000000000000000000000000000000000",
   "expected_instrument": "UNIV4.143.MONUSDC_500",
   "comment": "UNIV4.143.MONUSDC_500"}
  ```

  Deployment validation and the recorder both refuse a key that does not hash to its `pool_id`, catching copy errors before recording starts. Optional `pool_manager_address` overrides the chain's default `PoolManager`, and optional `expected_instrument` asserts the instrument ID the recorder resolves on chain and refuses to start if it disagrees. A pool's key is in the `Initialize` event the PoolManager logged when the pool was created.
- **Instrument ID:** `UNIV4.<chain ID>.<BASE><QUOTE>_<fee>`, by the rule in `crates/venues/src/clmm/mod.rs` shared with [UNIV3](univ3.md). The base is `currency0` and the quote `currency1` unless the pool is inverted (below), each from its token's `symbol()` uppercased with only letters and digits kept (with `₮` normalized to `T`); the zero address and the chain's wrapped native token both display as the chain's native asset (`MON`, `ETH`, or `HYPE`). The fee is the pool's LP fee in pips (millionths), so the 0.05% MON/USDC pool on Monad is `UNIV4.143.MONUSDC_500`.
  - **Chain ID:** EIP-155 chain ID read from RPC (`eth_chainId`) and written into the market definition. Supported chains are Ethereum (`1`), Monad (`143`), HyperEVM (`999`), Base (`8453`), Arbitrum One (`42161`), and Elysium (`99901`); unknown chains are refused at startup.
  - **Fee in pips:** included because a pair has one pool per fee, and expressed in pips rather than basis points because basis points can be fractional (a 9-pip pool would be 0.9 bp).
  - **Name collisions:** a second pool that would take a name already listed (such as a wrapped native pool beside a native pool of the same fee) is refused at startup.
- **Inverted pools are recorded and tradeable:** Uniswap sorts `currency0 < currency1` lexicographically by token contract address rather than by trading base/quote convention, so a stablecoin or native token often lands in `currency0`. Quote currencies have two priority tiers — USD stables (`USDC`, `AUSD`, `USDT`, `USDT0`, `USDE`, `USDH`) above the chain's native asset (`MON`, `ETH`, or `HYPE`, native and wrapped), above everything else. When `currency0` has strictly higher quote priority than `currency1` (for example `USDC`/`cbBTC`, `USDC`/`WETH`, or `MON`/memecoin, while `MON`/`USDC` and `WETH`/`USDC` stay straight), the name puts `currency1` first (`CBBTCUSDC`, `ETHUSDC`, `MEMEMON`). The pool key stays in address order, while the book inverts prices so the named base is `currency1`: each level's price is the reciprocal, its quantity is the `currency1` the pool trades over that tick, and both sides stay best first. Uniswap v3 uses the same orientation rule.
- **Refused pools** (refused rather than named, so no name changes if supported later):
  - pools with hooks (whose hooks can change swap behavior);
  - pools with a dynamic fee (which only hooks can set).
- **Market definitions:** every segment header carries `market_definition`: the PoolManager address, pool ID, both tokens and their decimals (kept in pool key order), the fee, the tick spacing, the hooks address, and `inverted` (omitted when `false`).
- **Units:** quantities are in units of the named base (`currency0`, or `currency1` for an inverted pool), so UNIV4 needs no `instrument-metadata.json` entry.

### Book

The recorder fetches three PoolManager events filtered to the listed pool IDs, applied in chain order (`block_number`, `log_index`):

- **`Swap`:** what the swapper got and paid of each currency (positive = what the swapper got, the opposite of v3's sign), plus the pool's price, tick, and active liquidity after the swap.
- **`ModifyLiquidity`:** liquidity added or removed over a tick range. It carries no amounts and no post-state, so the recorder tracks the net liquidity at every tick itself.
- **`ProtocolFeeUpdated`:** updates the directional input fees and can change bid quantities. Tick prices stay fixed.

`Donate` changes no price or liquidity and is not recorded. The book is drawn at replay from the archived events by the same code that powers the live stream, so drawing logic can change without re-recording.

#### How the Book Is Drawn

Unlike a central limit order book (CLOB) with discrete resting orders at explicit prices, an AMM holds continuous liquidity along a bonding curve with no order book of its own. Monte discretizes each 1-bp tick of that curve into a synthetic price level so the Engine, signals, and simulator can consume AMM pools through the same book interface as CLOB venues.

A tick `t` covers prices `1.0001^t` to `1.0001^(t+1)` (one basis point), and the liquidity active over it is constant. Each level is keyed by its tick out to 500 ticks (about 5%) either side of the price. Base and quote here are the named base and quote; for a straight pool (`currency0` is base) a tick's price rises with `t`:

- **A tick below the price is a bid:** the base a seller can sell into it, including the fee the seller pays in base, at the tick's lower edge before fees.
- **A tick above the price is an ask:** the base a buyer can buy from it, at the tick's upper edge before fees.
- **The tick the price is in splits at the price:** a bid for the part below and an ask for the part above.

An **inverted pool's** own price is `currency1` per `currency0` (named base per quote, the reciprocal of the book's price). So a tick below the pool's price is an ask in the named base and a tick above it is a bid. Each level's price is the reciprocal, its quantity is the `currency1` the pool trades over the tick, and the fee stays on the input: a seller of the named base pays it in that base, and a buyer pays it in the quote.

Properties of the drawn book:

- **Conservative level prices:** every level's price is one a taker gets for all of its quantity. A swap within the touch tick prints up to a basis point inside the touch, never outside it.
- **Touch spread** is about one basis point (0.01%) in continuous liquidity, or two at a tick boundary.
- **Never crosses:** the drawn book cannot cross.
- **Swap fan-out:** a swap within a tick changes that tick's bid and ask. One that crosses `k` ticks changes about `k + 1` levels on each side, plus `k` ticks entering and `k` leaving the 500-tick depth.
- **Liquidity-change fan-out:** a liquidity change touches its whole range — a narrow range changes a few dozen levels, while one wider than the depth changes every level shown (on MON/USDC, about 45 of the day's 26,200 transactions on 2026-11-29).
- **Measured update size (MON/USDC, 6 hours on 2026-11-29):** a packet that changed the book changed 16 levels at the median, 52 at the 90th percentile, 198 at the 99th, and 1,016 at most.
- **Exact tick boundaries:** prices come from Uniswap's integer tick math, so a level's price is deterministic across runs.

#### Curve Ranges and Exact Prices

A level shows the marginal price at its far edge. The average execution price lies between the two edges. Each level therefore also carries its stretch of the curve, a `CurveRange`: `near_price` (where a taker starts) and `far_price` (where taking the whole level ends), both before the fee. For the tick the price is in, `near_price` is the pool's exact price.

Ranges travel beside the levels rather than on them: each `BookUpdate` carries `curve`, a book snapshot lists every level's range in `BookSnapshot::curves`, and a feed stores each side's ranges in a `CurveTable` (`BuyBook::curves`, `SellBook::curves`) keyed by level price. `FeedBookLevel` stays 32 bytes, and books without ranges allocate no table so other venues pay nothing.

- **Exact pool price:** `BookField(instrument, "ask", "near_price", 0)` (or `"bid"` — both equal the pool's price). Best bid and ask prices sit up to 1 bp further out, before fees.
- **Pre-fee average price:** `PriceForSize`, `PriceForNotional`, and `PriceForRestingQuantity` price levels with a `CurveRange` along their curve before fees. On MON/USDC this moved `PriceForNotional` by about 0.5 bp toward the taker compared with pricing every level at its far edge.
- **Level edges:** `BookField` exposes `near_price` and `far_price` at every level.
- **Fallback for range-unaware readers:** a reader that ignores ranges sees a conservative book where every price is one a taker gets or beats.
- **Scope:** only UNIV3, UNIV4, and SLIPSTREAM levels carry a range; on every other venue the range is `None` and `near_price` / `far_price` are invalid.
- **Tick spacing:** tick spacing (10 on the 0.05% pool) only limits where liquidity can start and end; drawn levels are always one tick wide.

What replay and live consumers receive (`SourceExchange::Univ4`, a level venue):

- **`ModifyLiquidity` and `ProtocolFeeUpdated`:** become a `MultiLevelBookUpdate`, or nothing when no shown level changed.
- **Snapshots:** every minute the recorder publishes the full book as `MarketDataUpdate::recorder_book_snapshot`; replay seeds with one, so a feed waits for it before becoming valid.
- **Live stream subjects:** publishes on `md.univ4.<symbol>.default`, with the symbol's dot written as an underscore (e.g. `md.univ4.143_monusdc_500.default`), and on `.proposed`.

### Using pre-fee prices

On both Uniswap v3 and v4, a buy immediate-or-cancel (IOC) limit of 100 lets the
pool price reach 100. The same price on a maker order selects a liquidity range
subject to tick spacing. The book, trades, order limits and fills all use prices
before fees. Slipstream still includes fees in its displayed prices.

For a liquidity provider (LP) fee of 3,000 millionths and a protocol fee of 500
millionths in the input direction, v4 charges
`3000 + 500 − floor(3000 × 500 / 1000000) = 3499` millionths. On v3 the protocol
takes its share from the LP fee. For an average fill at 100 and a fee fraction
`f`, buying one unit costs `100 / (1 − f)` in quote. Selling one unit returns
`100 × (1 − f)` because the fee comes out of the base supplied. The difference
from 100 is reported as `fee_quote`. Integer rounding at individual swap steps
can affect the split inferred from aggregate token amounts, especially for dust.

**Upgrade the recorder, consumers and order entry together.** Replay rebuilds
the book from stored pool snapshots and events, so raw recordings need no
migration. Regenerate cached samples, charts and simulations. Avoid mixing
old and new derived prices in research or feeding old book messages to a new bot.

**Review Strategy thresholds before trading.** An Aggressor comparing two
venues now sees the spread before either leg's fees. Include both costs and
gas in the required edge. A Quoter using the touch or a book-derived valuation
can move its quotes even with unchanged settings. Spread, fair value, trade
Signals, and Microprice markouts inherit the new inputs. Keep fill fees separate
in profit and loss (PnL) and avoid subtracting them twice.

### Trades and book alignment

- **Same-packet alignment:** each `Swap` becomes a `TradeUpdate` followed by a `MultiLevelBookUpdate` of the levels it moved, in one packet.
- **Trade side, size, and price:** the trade's side is the swapper's (a swapper who received the named base bought), its size is the named base's amount, and its price is the swap's average (quote per base in token units, before fees, after scaling each token by its decimals):
  - **Straight pool:** bought when `amount0 > 0`, size `|amount0|`, gross price `|amount1| / |amount0|`.
  - **Inverted pool:** bought when `amount1 > 0`, size `|amount1|`, gross price `|amount0| / |amount1|`.
  - Let `n` be the input amount in the token’s smallest units and `p` the combined fee in millionths from the v4 `Swap` event. Monte computes `net = floor(n × (1,000,000 − p) / 1,000,000)`. Multiply the gross price by `net / n` for buys or divide by that fraction for sells.
  - Monte rounds once per swap because the log reports totals. The pool rounds at each swap step. The continuous approximation `1 − p / 1,000,000` can be misleading for small inputs. At 500 millionths, two raw input units leave one after fees, so the fraction is 0.5.
  - A swap with zero net input or zero output prints no trade.
- **Dust-swap rounding:** a swap of 0.003 MON moves about 27 raw units of USDC, so integer rounding alone can move its printed price by a few percent.

### Clock and latency

- **Following vs. backfill timestamps:** a following recorder stamps each block on receipt and archives that as `receivedTimestampNs`; backfilled rows have no receive time and replay on whole-second block time (`timestampNs`). Snapshots are stamped on the minute of block time. See [Timestamp Basis](../../reference/market-data-spec/README.md#timestamp-basis).
- **Backfill batching:** because block time is whole seconds, a backfilled stretch replays every block sharing one second as a single packet.

## Gaps and Validity

- **No data loss on restarts:** on restart or disconnect, the recorder re-reads each pool from the chain and resumes into the same segment; see [Resume](../../reference/market-data-spec/onchain-engine.md#resume).
- **Backfillable:** any past range can be backfilled given an archive RPC endpoint serving historical state; six hours of MON/USDC backfill in about two minutes.
- **Quiet pools:** the recorder publishes only blocks that touch the pool plus 1-minute book snapshots; see [Feed Validity](../../architecture/feed-validity.md).
- **No reorg rewind on `default`:** only finalized blocks are recorded; `proposed` publishes from proposed blocks.

### Seeding

- **Storage seed via `extsload`:** seeding reads the PoolManager's storage through `extsload` — the pool's `Slot0` (`sqrtPriceX96`, Uniswap's Q64.96 fixed-point representation of `sqrt(currency1 / currency0)`, plus current tick and fees), active liquidity, every word of its tick bitmap, and the net liquidity of every marked tick (a few calls per pool).
- **Where it seeds:** for a bounded backfill, at the block before `START_BLOCK`. On a live resume, each pool at the block of its own newest archived snapshot. With nothing archived, at the block before `START_BLOCK`, or at the block before the finalized head when `START_BLOCK` is unset. If the block before `START_BLOCK` is not finalized yet, at the finalized head. Every configured pool must already exist and be initialized at the seed block, or the recorder refuses to start. An old `START_BLOCK` needs an RPC that serves state that far back.
- **Replay:** seeds from the latest snapshot at or before the requested start, then applies events after that snapshot's block. A pool replayed with no snapshot before its events is refused rather than drawn from nothing.

### Verification against the chain

- At each window boundary (for recent blocks, under a 10 s engine deadline), verification reads only the bitmap words and ticks covering `tick ± 500` (`DEPTH_TICKS`) and compares them with the recorder's book.
- Only on a mismatch does it fetch the full pool state to repair the book before the window is published. Old blocks are skipped, and RPC errors or timeouts are logged without stopping recording.
- Over a six-hour backfill of MON/USDC, no window boundary found a mismatch.

## Simulation

The simulator matches on receive time only. Block time serves as a replay clock for
backfills. Matching on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time) is
unavailable.

The `Clmm` fill model uses neither a FIFO queue nor a book lead. Each swap prints
before the updated curve in the same packet. IOC swaps walk the displayed tick
levels. Resting range orders have no quantity ahead and fill when the updated curve
crosses their price, for what traded past it. A swap's print fills nothing and
removes no level: it covers the whole swap, and rounding to raw units can put a
tiny swap's price several percent away from the pool's. The simulator prices each consumed part of a tick at
the geometric mean of its starting and ending prices, up to the submitted limit.
It reports fees separately. A fee change preserves the net base already
consumed on bids. The simulator checks post-only submissions and replacements
against the snapped range, using the pool tick and tick spacing carried by
the best levels. A passive order fills at the near edge of its range, when price
reaches that edge. The edge can be better than the submitted limit by up to one
tick spacing. This approximates a live position, which fills gradually across
its width, so its average price is further from the market, and which earns fees
until it is removed.
See [Uniswap pricing](univ4.md#using-pre-fee-prices).

Gas is left out unless you set [`gas`](../../reference/config-schema.md#gas).

## Recording and Development

Shared on-chain recorder setup: [On-chain Venue Recording](../../operations/recorder-setup/onchain.md) and [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

### Configuration

- **Binary & code:** `univ4_recorder` (`monte-market-data-recorder`), run as `monte-recorder-univ4.service`. `crates/market_data/src/univ4/` holds v4-specific events, archive rows, storage reads, and `ClmmProtocol` (`protocol.rs`). Recording (`clmm::venue`, `clmm::run`), replay (`clmm::replay`), tick math, pool state, and the drawn book are shared with [UNIV3](univ3.md) in `crates/market_data/src/clmm/`; `CurveRange` lives in `crates/feed/src/curve.rs`; the definition is in `crates/venues/src/univ4/` and the shared naming rule in `crates/venues/src/clmm/mod.rs`.
- **Batching:** log requests are chunked to `BATCH_BLOCKS` blocks because the RPC caps `eth_getLogs` at 100 blocks.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "univ4",
    "binary": "univ4_recorder",
    "extra_env": {
      "BATCH_BLOCKS": "100"
    },
    "instruments": [
      {
        "chain_id": 143,
        "pool_id": "0x18a9fc874581f3ba12b7898f80a683c66fd5877fd74b26a85ba9a3a79c549954",
        "currency0": "0x0000000000000000000000000000000000000000",
        "currency1": "0x754704bc059f8c67012fed69bc8a327a5aafb603",
        "fee": 500,
        "tick_spacing": 10,
        "hooks": "0x0000000000000000000000000000000000000000",
        "expected_instrument": "UNIV4.143.MONUSDC_500",
        "comment": "UNIV4.143.MONUSDC_500"
      }
    ]
  }
  ```

  `"comment"` is optional and ignored by the recorder; `"pool_manager_address"` optionally overrides the chain's default `PoolManager`; `"expected_instrument"` is optional and asserts the resolved instrument ID at startup. For manual runs or backfills, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Restart `monte-recorder-<name>` after changing `instruments`.

- **Chain selection & environment variables:**
  - Every entry in `instruments` must name the same chain (deployment validation and the recorder both refuse a unit that mixes chains). To record another chain on the same host, add a separate recorder entry with a distinct `"name"` (for example `"univ4-base"` with `"binary": "univ4_recorder"`). That chain picks the RPC variables and default `PoolManager`, and the RPC must serve that chain (`eth_chainId`) or the recorder refuses to start.
  - Keep RPC URLs (which may contain an API key) in `/etc/monte/monte.env`, not in the unit's `extra_env`, which deployment copies into the checked-in services config's generated example. Unknown chains are refused at startup (`onchain::resolve::chain_rpc` / `clmm::require_chain`).

  | Chain | ID | Native | UniV4 `PoolManager` | HTTP RPC Var (default) | Websocket Env Var (default) |
  | --- | --- | --- | --- | --- | --- |
  | Ethereum | `1` | `ETH` | `0x000000000004444c5dc75cb358380d2e3de08a90` | `ETHEREUM_RPC_URL` (`https://ethereum-rpc.publicnode.com`) | `ETHEREUM_RPC_WEBSOCKET_URL` (`—`) |
  | Monad | `143` | `MON` | `0x188d586ddcf52439676ca21a244753fa19f9ea8e` | `RPC_URL` (`https://rpc.monad.xyz`) | `RPC_WEBSOCKET_URL` (`wss://rpc.monad.xyz`) |
  | HyperEVM | `999` | `HYPE` | `0x12d4fd9c5dedd00ab8a0bce2cf0167bbf94b6b1f` | `HYPEREVM_RPC_URL` (`https://rpc.hyperliquid.xyz/evm`) | `HYPEREVM_RPC_WEBSOCKET_URL` (`—`) |
  | Base | `8453` | `ETH` | `0x498581ff718922c3f8e6a244956af099b2652b2b` | `BASE_RPC_URL` (`https://mainnet.base.org`) | `BASE_RPC_WEBSOCKET_URL` (`—`) |
  | Arbitrum One | `42161` | `ETH` | `0x360e68faccca8ca495c1b759fd9eee466db9fb32` | `ARBITRUM_RPC_URL` (`https://arb1.arbitrum.io/rpc`) | `ARBITRUM_RPC_WEBSOCKET_URL` (`—`) |
  | Elysium | `99901` | `HYPE` | `0xe2e105d3f7209a9da11f83ccf3e7398a753823f1` | `ELYSIUM_RPC_URL` (`https://rpc.elysium.kinetiq.xyz`) | `ELYSIUM_RPC_WEBSOCKET_URL` (`—`) |

### Output

```text
MARKET_DATA_ROOT/
  univ4/
    <chain_id>/
      incremental/<pool_id>/<YYYY>/<MM>/<DD>/<first>_<last>.avro
      snapshot/<pool_id>/<YYYY>/<MM>/<DD>/<first>_<last>.avro
```
*(Legacy Monad archives written directly under `univ4/{incremental,snapshot}/<pool_id>/` remain readable by replay and the catalog.)*

- **`incremental` (`Univ4PoolEvent`):** one row per event, with block, transaction, and log index, event type, and fields as logged. Amounts and liquidity are raw integers as decimal strings.
- **`snapshot` (`Univ4PoolSnapshot`):** the pool's `sqrtPriceX96`, tick, active liquidity, protocol fee, and the net liquidity of every initialized tick, after a pinned block.
- **Typical size:** a 15-minute MON/USDC window is 20 to 120 KB of events and about 9 KB of snapshots.
