# Aerodrome / Aero Slipstream (SLIPSTREAM) Market Data

On-chain concentrated-liquidity AMM feed for Aerodrome Slipstream on Base (`8453`) and Aero Slipstream on Elysium (`99901`), using Uniswap v3's bit-level pool state and `Swap`/`Mint`/`Burn` logs with `CLPool` storage slots that depend on the factory, `tickSpacing`-keyed factories, and dynamic `fee()`/`unstakedFee()` tracking.

| | |
| --- | --- |
| **Products & IDs** | Multi-chain Slipstream pools (`SLIPSTREAM.<chain ID>.<BASE><QUOTE>_<tick_spacing>`, e.g. `SLIPSTREAM.99901.KNTQHYPE_200`, `SLIPSTREAM.8453.ETHUSDC_100`) |
| **Chain & finality** | Base (`8453`), Elysium (`99901`) · `default` records **finalized** blocks; `proposed` publishes from proposed blocks |
| **Book** | **Level** book drawn from pool state (1 level/tick out to 500 ticks either side, priced at the far edge before fees, with a `CurveRange` carrying the swap fee per level); two streams (`incremental` events + 1-minute `snapshot`s) |
| **Trades vs. book** | **Same packet** — each `Swap` emits a `TradeUpdate` (signs flipped to swapper's side) followed by a `MultiLevelBookUpdate`. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none. The pool holds no orders |
| **Per-event updates** | Yes for price/liquidity-moving pool logs — each `Swap`, `Mint`, and `Burn` archives 1:1 and emits updates when touching the ±500-tick window (non-book logs are omitted; window-boundary `fee()`/`unstakedFee()` changes emit a `MultiLevelBookUpdate`). |
| **Same-event correlation** | Yes in Avro and on book updates via `(blockNumber, transactionIndex)` / `transactionHash` and `logIndex` (`BlockchainAttrs`); a `Swap`'s `TradeUpdate` carries no `BlockchainAttrs` and is paired positionally right before its `MultiLevelBookUpdate`. |
| **Venue time ⇒ distinct event** | Yes on archived block `timestampNs` (different whole-second block times ⇒ different blocks and transactions; `venue_timestamp_ns` is `None` downstream). |
| **Clock** | Following runs on `receivedTimestampNs`; backfills run on whole-second block time (`timestampNs`); `supports_venue_time`: **no** |
| **Seeding & backfill** | Seeds from batched `eth_getStorageAt` plus `fee()`/`unstakedFee()` (refreshes dynamic fees across 15m window boundaries on live follow, bounded backfill, and multi-window replay, and auto-repairs recent-block state mismatches); **backfillable** with an archive RPC endpoint |
| **Simulation & trading** | Simulatable (`Clmm`): IOC swaps pay the pool's fee as of its last swap, and range orders rest with no maker fee or rebate by default ([Simulation](#simulation)) · No order entry |
| **Units** | Units of the named base (`token0`, or `token1` for an inverted pool; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart `monte-recorder-<name>` (e.g. `monte-recorder-slipstream-base` / `monte-recorder-slipstream-elysium`) after editing `instruments` |

::: warning Watch out
- **Instrument suffix is `tickSpacing`, not `fee`:** Slipstream pools adjust swap fees dynamically, through a fee module or, in Aero's pools, a swap hook, while `CLFactory.getPool(token0, token1, int24)` keys each pool by `tickSpacing` (the minimum step between initialized LP price ticks — e.g. `100` ticks ≈ 1%). `SLIPSTREAM.<chain>.<BASE><QUOTE>_<tick_spacing>` therefore suffixes immutable `tickSpacing` rather than fee. Active fee lives on `PoolState.dynamic_fee_pips`, archived `SlipstreamPoolSnapshot.fee`, and each level's `CurveRange::swap_fee_pips`.
- **Storage slots differ per factory:** because Slipstream inserts `stakedLiquidity` (LP positions staked in reward gauges, separate from unstaked positions that pay `unstakedFee` to the protocol) and chain upgrades vary, Base (`8453`) places `(slot0, liquidity, ticks, tickBitmap)` at `(6, 16, 17, 18)` (slot `15` is `stakedLiquidity`), whereas Elysium (`99901`) and Aero's newer factory on Base place them at `(6, 13, 14, 15)` (slot `12` is `stakedLiquidity`). `monte_venues::slipstream::storage` picks the layout by factory. Verify slot offsets before enabling any new chain or factory.
- **Swap signs are inverted in the raw archive:** like [UNIV3](univ3.md), raw `incremental` `Swap` rows keep pool-side signs while replay flips them to the swapper's side.
- **The book's fee is the last swap's, not the next one's:** a pool's fee moves with its price and, on some pools, within seconds. See [Swap Fees](#swap-fees).
- **Inverted pools flip `token0`/`token1` in the book:** when `token0` has higher quote priority than `token1` under the two-tier rule (USD stables above native asset, above other tokens — e.g. `WHYPE`/`KNTQ` or `USDC`/`WHYPE`), the book names `token1` as base with reciprocal level prices (while `base_token`/`quote_token` stay in pool order).
:::

Shared on-chain recording behavior: [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

## How the Feed Works

### Instruments

- **Native ID:** chain ID and pool contract address, optionally with `factory_address` (to override the chain's default `CLFactory`, such as Aero's `0x9cb220581b91b0c83223012fe69688b92ad07a76` on Base) and `expected_instrument` (asserting the resolved instrument ID at startup and refusing to start if it disagrees):
  `{"chain_id": 99901, "pool_address": "0x5ecB73050f35D8bD67231512C3bef91ad0b3dcc7", "expected_instrument": "SLIPSTREAM.99901.KNTQHYPE_200", "comment": "SLIPSTREAM.99901.KNTQHYPE_200"}`.
- **Instrument ID:** `SLIPSTREAM.<chain ID>.<BASE><QUOTE>_<tick_spacing>`, using `orient_pair` in `crates/venues/src/clmm/mod.rs` shared with [UNIV3](univ3.md) and [UNIV4](univ4.md#instruments): chain ID from RPC (`8453` Base, `99901` Elysium), `token0` as base and `token1` as quote unless inverted (below), wrapped native normalized to native (`WETH` → `ETH`, `WHYPE` → `HYPE`), and positive `int24 tickSpacing`:
  - Base `WETH/USDC` (`0xb2cc224c1c9fee385f8ad6a55b4d94e92359dc59`, `tickSpacing = 100`) → `SLIPSTREAM.8453.ETHUSDC_100` (`inverted = false`).
  - Elysium `WHYPE/KNTQ` (`0x5ecB73050f35D8bD67231512C3bef91ad0b3dcc7`, `tickSpacing = 200`) → `SLIPSTREAM.99901.KNTQHYPE_200` (`inverted = true`).
  - Elysium `USDC/WHYPE` (`0x97796d80b6a1db78632f7451196b04f307329eb6`, `tickSpacing = 100`) → `SLIPSTREAM.99901.HYPEUSDC_100` (`inverted = true`).
- **Factory check:** the pool's `factory()` must match the chain's configured `CLFactory` (or `factory_address` override), and `CLFactory.getPool(token0, token1, int24 tickSpacing)` must return the pool address.
- **Several factories on Base:** besides the default one, Aerodrome used `0xade65c38cd4849adba595a4323a8c7ddfe89716a` and `0xf8f2eb4940cfe7d13603dddd87f123820fc061ef`. It merged with Velodrome into Aero on 2026-10-21, and most volume moved to pools of a new factory, `0x9cb220581b91b0c83223012fe69688b92ad07a76`. To record a pool of any but the default, set its factory as `factory_address`.
- **Same ID, different pools:** the instrument ID does not name the factory. WETH/USDC with `tickSpacing = 100`, for example, exists on the default factory and on Aero's, and both are `SLIPSTREAM.8453.ETHUSDC_100`. One recorder refuses the two together. Do not record them from two recorders, or switch from one to the other, under the same `MARKET_DATA_ROOT`: replay would read only one of them.
- **Inverted pools:** Slipstream sorts `token0 < token1` lexicographically by hex contract address rather than by base/quote convention, so a stablecoin or native token can land in `token0`. Under the shared two-tier quote priority (USD stables above `MON`/`ETH`/`HYPE`, above other tokens), if `token0` has strictly higher priority than `token1`, `token1` becomes the named base and prices invert accordingly while `base_token`/`quote_token` stay in pool order.
- **Market definitions:** segment headers store `factory`, `pool_address`, `base_token`, `quote_token`, decimals, observed `fee` and `unstaked_fee` (in pips), `tick_spacing`, and `inverted` (omitted when `false`).

### Book

Slipstream shares Uniswap v3's bit-level `slot0`, active `liquidity`, and `ticks` word packing, so the shared [`PoolBook`](../../../crates/market_data/src/clmm/book.rs) draws the same one-tick-wide book out to 500 ticks (`DEPTH_TICKS`) each side with per-level `CurveRange`s (`near_price`, `far_price`); see [How the Book Is Drawn](univ4.md#how-the-book-is-drawn) and [Curve Ranges and Exact Prices](univ4.md#curve-ranges-and-exact-prices). Prices are before the swap fee, as on Uniswap, and each level's range carries the fee ([Using pre-fee prices](univ4.md#using-pre-fee-prices)).

Three pool events decoded by `crate::univ3::events` change the book:

- **`Swap`:** pool-side token deltas, post-swap `sqrtPriceX96`, `tick`, and `liquidity`.
- **`Mint` and `Burn`:** liquidity additions and removals across `[tickLower, tickUpper)`, emitted as a `MultiLevelBookUpdate` (or omitted when no shown level changes).
- **Snapshots:** every minute the recorder writes a full state snapshot (`SlipstreamPoolSnapshot`, carrying `fee` and `unstakedFee`) and publishes `MarketDataUpdate::recorder_book_snapshot`; replay seeds from the latest snapshot at or before start.
- **Live stream subjects:** publishes on `md.slipstream.<symbol>.default` (with `.` replaced by `_`, e.g. `md.slipstream.99901_hypeusdc_100.default`) and on `.proposed`.

### Trades and book alignment

- **Same-packet alignment:** as on [UNIV3](univ3.md) and [UNIV4](univ4.md), each `Swap` produces a `TradeUpdate` followed by a `MultiLevelBookUpdate` in one packet. It holds the moved ticks, or every level shown (up to about 1,000) when the swap paid a new fee, because each level carries it.
- **Sign reversal:** replay flips Slipstream's pool-side swap signs so `TradeUpdate::side` is the swapper's side and price is quote per named base, before the fee the swap paid.

### Clock and latency

- **Following vs. backfill timestamps:** follows the [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md) convention — `receivedTimestampNs` when following live blocks, whole-second block time (`timestampNs`) on backfill (`receivedTimestampNs` null), and minute-aligned block time on snapshots. See [Timestamp Basis](../../reference/market-data-spec/README.md#timestamp-basis).
- **Finality:** `default` records only finalized blocks; `proposed` publishes from proposed blocks.

## Gaps and Validity

- **No data loss on restarts:** on restart or disconnect, the recorder re-reads each pool from chain storage and resumes into the segment. Any missed window is **backfillable** via `START_BLOCK` / `END_BLOCK` from an archive RPC.
- **Quiet pools:** publishes only blocks that touch a tracked pool plus 1-minute book snapshots; see [Feed Validity](../../architecture/feed-validity.md).

### Seeding

- Seeding reads pool storage via batched `eth_getStorageAt` (`100` slots per JSON-RPC batch) using the slot layout of the pool's factory plus view calls for `fee()` and `unstakedFee()`:
  - Bounded backfill: at the block before `START_BLOCK`.
  - Live resume: at each pool's newest archived snapshot block.
  - Fresh live start: at the finalized head.
- Replay seeds from the latest archived `SlipstreamPoolSnapshot` (including its recorded `fee` and `unstakedFee`) at or before start and refuses to replay events with no preceding snapshot.

### Verification against the chain

- At each 15-minute window boundary:
  - **Live follow (recent blocks under the engine deadline):** verification reads header slots plus bitmap/tick words covering `tick ± 500` (`DEPTH_TICKS`), queries `fee()` and `unstakedFee()`, updates the live `PoolBook` (emitting a level diff and advancing `verify_generation` to resync speculative state), and fetches full pool storage only on a state mismatch.
  - **Bounded backfill (historical blocks):** verification skips storage comparison and runs a lightweight `fee()`/`unstakedFee()` read at the boundary so multi-window backfills track evolving pool fees cleanly.
  - **Multi-window replay:** when continuing into the next 15-minute window, `PoolReplay::refresh_on_continue` seeds the live book's `dynamic_fee_pips` and `unstaked_fee_pips` from that window's opening snapshot.
  - **Between boundaries:** each swap updates the fee (below), so minute snapshots carry the fee the last swap paid.

### Swap Fees

A Slipstream pool charges more while its price is moving. Its fee, counted in
pips (1 pip is 0.01 bps, or 0.0001%), adds to a base fee an amount proportional to how far the current tick is from the
pool's average tick over the last few minutes, up to a cap. No log reports the
fee, and `fee()` is only read every 15 minutes.

Each `Swap` still reveals what it paid. Its log gives the total input and the
price it ended at. The pool's liquidity says how much input that price move
needed, and the rest is the fee. `PoolState::charged_fee_pips` does this in
integers, so the answer is exact except for swaps too small to tell, which
keep the previous fee. For example, in the Elysium fixture swaps paid 501 to 534
pips while every snapshot said 549.

The book then shows that fee until the next swap or boundary read. The next
swap may pay a different one, because the price or the average moved in
between. On 28 Base pools with moving fees (5,765 swaps from 20:30 to 23:27 UTC on
2026-12-16, each compared with the fee the contract returned to it):

| Fee used for the next swap | Mean absolute error | Mean signed error |
| --- | --- | --- |
| The last swap's | 0.53 bps | -0.01 bps |
| The first of its 15-minute window | 1.04 bps | -0.42 bps |

The pools of Aero's newer factory on Base behave the same way. Their fee comes from
a `DynamicSwapFeeHook` that averages over 120 seconds and sets one fee for all the
swaps of a block. (Two of its pools use another hook.) On 73 of them whose fee moves (14,433 swaps from 19:50 to 21:29
UTC on 2026-12-16), the last swap's fee was off by 0.54 bps on average, against
2.20 bps for the first of its 15-minute window. The hook can also charge a tax on
high-priority transactions. It was switched off when checked on 2026-12-25.

On WETH/USDC (`tickSpacing = 100`, mean fee 1.7 bps) the last swap's fee is off by
0.08 bps on average. It is off by about 1 bp on pools that average over
seconds rather than minutes.

Recordings made before the book followed each swap's fee hold the last 15-minute
reading in every snapshot. A replay of one that starts within a window shows
that reading until its first swap, so start at a quarter hour.

## Simulation

The simulator uses the same `Clmm` model as [UNIV3](univ3.md) and
[UNIV4](univ4.md); see the [Simulator Fill Model](../../concepts/simulator-fill-model/README.md).
It works on existing recordings, on receive time only.

- **Immediate-or-cancel (IOC) swaps** walk the drawn levels and pay the fee the
  book carries ([Swap Fees](#swap-fees)). Leave `fees_bps` unset for this. A
  `taker` override charges that flat rate instead.
- **Resting orders** snap to the pool's `tickSpacing`, which is wide: on a
  `_100` pool a position can only start or end every 1%, so an order rests
  up to that far from its limit.
- **Makers earn nothing by default.** Slipstream liquidity staked for AERO
  rewards gives up its swap fees. Unstaked liquidity keeps the swap fee less the
  `unstakedFee()` share. To model that, set a negative `maker` in `fees_bps`,
  as a flat rate. Rewards are not simulated.
- **Not modeled:** fee discounts some addresses get, the lower opening fee a
  pool may charge at the start of a block, and the tax on high-priority
  transactions. After a swap that paid such a rate, the book shows that rate
  until the next swap.

## Recording and Development

Shared on-chain recorder setup: [On-chain Venue Recording](../../operations/recorder-setup/onchain.md).

### Configuration

- **Binary & code:** `slipstream_recorder` (`monte-market-data-recorder`), run as a per-chain unit such as `monte-recorder-slipstream-base.service` or `monte-recorder-slipstream-elysium.service`. `crates/market_data/src/slipstream/` implements chain storage reads (`chain.rs`), Avro encoding (`store.rs`), and `ClmmProtocol` (`protocol.rs`); shared book drawing, event loop, and replay live in `crates/market_data/src/clmm/` and `crates/market_data/src/univ3/`; market definitions and chain slot layouts live in `crates/venues/src/slipstream/` and `crates/venues/src/clmm/mod.rs`.
- **RPC & batching:** requires an RPC serving historical state at past blocks and JSON-RPC batches (100 slots per batch); log fetches chunk to `BATCH_BLOCKS`.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "slipstream-elysium",
    "binary": "slipstream_recorder",
    "extra_env": {
      "BATCH_BLOCKS": "100"
    },
    "instruments": [
      {
        "chain_id": 99901,
        "pool_address": "0x5ecB73050f35D8bD67231512C3bef91ad0b3dcc7",
        "expected_instrument": "SLIPSTREAM.99901.KNTQHYPE_200",
        "comment": "SLIPSTREAM.99901.KNTQHYPE_200"
      }
    ]
  }
  ```

  `"comment"` is optional and ignored by the recorder; `"factory_address"` optionally overrides the chain's default `CLFactory`; `"expected_instrument"` optionally asserts the resolved instrument ID at startup. For manual runs or backfills, pass the same `{"instruments": [...]}` JSON via `MARKET_DATA_RECORDED_INSTRUMENTS`. Restart `monte-recorder-<name>` after editing `instruments`.

- **Chain selection & environment variables:**
  - Every entry in `instruments` must use the same chain (mixed chains are refused by both deployment validation and the recorder). To record another chain on the same host, add a separate recorder entry with a distinct `"name"` (for example `"slipstream-base"` and `"slipstream-elysium"` with `"binary": "slipstream_recorder"`, producing `monte-recorder-slipstream-base.service` and `monte-recorder-slipstream-elysium.service`). Keep RPC URLs with API keys in `/etc/monte/monte.env`, not in `extra_env`.

  | Chain | ID | Native | Default `CLFactory` | HTTP RPC Env Var (default) | Websocket Env Var (default) |
  | --- | --- | --- | --- | --- | --- |
  | Base | `8453` | `ETH` | `0x5e7bb104d84c7cb9b682aac2f3d509f5f406809a` | `BASE_RPC_URL` (`https://mainnet.base.org`) | `BASE_RPC_WEBSOCKET_URL` (`—`) |
  | Elysium | `99901` | `HYPE` | `0xefd7a089d3057f05189b05f74ffcf30610c42891` | `ELYSIUM_RPC_URL` (`https://rpc.elysium.kinetiq.xyz`) | `ELYSIUM_RPC_WEBSOCKET_URL` (`—`) |

::: details Storage slot layouts and Avro schemas
| Chain | ID | Storage slots `(slot0, liquidity, ticks, tickBitmap)` | Notes |
| --- | --- | --- | --- |
| Base (Aerodrome's three factories) | `8453` | `(6, 16, 17, 18)` | Slot `15` is `stakedLiquidity` |
| Base (Aero's factory) | `8453` | `(6, 13, 14, 15)` | Slot `12` is `stakedLiquidity` |
| Elysium | `99901` | `(6, 13, 14, 15)` | Slot `12` is `stakedLiquidity` |

- **`crates/market_data/schemas/slipstream_pool_event.avsc` (`SlipstreamPoolEvent`):** `Swap`, `Mint`, and `Burn` event rows sharing `Univ3PoolEvent`'s field layout (`timestampNs`, `blockNumber`, `transactionIndex`, `logIndex`, `transactionHash`, `eventType`, amounts, post-swap `sqrtPriceX96`/`liquidity`/`tick`, `tickLower`/`tickUpper`/`amount`, `receivedTimestampNs`).
- **`crates/market_data/schemas/slipstream_pool_snapshot.avsc` (`SlipstreamPoolSnapshot`):** `snapshotTimestampNs`, `blockNumber`, `blockHash`, `sqrtPriceX96`, `tick`, `liquidity`, dynamic `fee` (pips), `unstakedFee` (pips), and initialized `ticks` (`tick`, `liquidityNet`).
:::

### Output

```text
MARKET_DATA_ROOT/
  slipstream/
    <chain_id>/
      incremental/<pool_address>/<YYYY>/<MM>/<DD>/<first>_<last>.avro
      snapshot/<pool_address>/<YYYY>/<MM>/<DD>/<first>_<last>.avro
```

- **`incremental` (`SlipstreamPoolEvent`):** one row per `Swap`, `Mint`, or `Burn` with block, transaction, and log index; amounts and liquidity are decimal strings keeping pool-side signs.
- **`snapshot` (`SlipstreamPoolSnapshot`):** pool `sqrtPriceX96`, `tick`, active `liquidity`, active `fee`, `unstakedFee`, and every initialized tick's `liquidityNet`.
