# Aerodrome / Aero Slipstream (SLIPSTREAM) Market Data

On-chain concentrated-liquidity AMM feed for Aerodrome Slipstream on Base (`8453`) and Aero Slipstream on Elysium (`99901`), using Uniswap v3's bit-level pool state and `Swap`/`Mint`/`Burn` logs with chain-specific `CLPool` storage slots, `tickSpacing`-keyed factories, and dynamic `fee()`/`unstakedFee()` tracking.

| | |
| --- | --- |
| **Products & IDs** | Multi-chain Slipstream pools (`SLIPSTREAM.<chain ID>.<BASE><QUOTE>_<tick_spacing>`, e.g. `SLIPSTREAM.99901.KNTQHYPE_200`, `SLIPSTREAM.8453.ETHUSDC_100`) |
| **Chain & finality** | Base (`8453`), Elysium (`99901`) · `default` records **finalized** blocks; `proposed` publishes from proposed blocks |
| **Book** | **Level** book drawn from pool state (1 level/tick out to 500 ticks either side at far edge net of active fee, with `CurveRange` per level); two streams (`incremental` events + 1-minute `snapshot`s) |
| **Trades vs. book** | **Same packet** — each `Swap` emits a `TradeUpdate` (signs flipped to swapper's side) followed by a `MultiLevelBookUpdate`. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none. The pool holds no orders |
| **Per-event updates** | Yes for price/liquidity-moving pool logs — each `Swap`, `Mint`, and `Burn` archives 1:1 and emits updates when touching the ±500-tick window (non-book logs are omitted; window-boundary `fee()`/`unstakedFee()` changes emit a `MultiLevelBookUpdate`). |
| **Same-event correlation** | Yes in Avro and on book updates via `(blockNumber, transactionIndex)` / `transactionHash` and `logIndex` (`BlockchainAttrs`); a `Swap`'s `TradeUpdate` carries no `BlockchainAttrs` and is paired positionally right before its `MultiLevelBookUpdate`. |
| **Venue time ⇒ distinct event** | Yes on archived block `timestampNs` (different whole-second block times ⇒ different blocks and transactions; `venue_timestamp_ns` is `None` downstream). |
| **Clock** | Following runs on `receivedTimestampNs`; backfills run on whole-second block time (`timestampNs`); `supports_venue_time`: **no** |
| **Seeding & backfill** | Seeds from batched `eth_getStorageAt` plus `fee()`/`unstakedFee()` (refreshes dynamic fees across 15m window boundaries on live follow, bounded backfill, and multi-window replay, and auto-repairs recent-block state mismatches); **backfillable** with an archive RPC endpoint |
| **Simulation & trading** | Signals / market data only (`Simulation`: **No** — `QueueModel` is disabled for dynamic-fee `SLIPSTREAM`; `default_fee_bps` returns `None`, so any future simulator entry requires explicit `fees_bps`) · No order entry |
| **Units** | Units of the named base (`token0`, or `token1` for an inverted pool; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart `monte-recorder-<name>` (e.g. `monte-recorder-slipstream-base` / `monte-recorder-slipstream-elysium`) after editing `instruments` |

::: warning Watch out
- **Instrument suffix is `tickSpacing`, not `fee`:** Slipstream pools adjust swap fees dynamically via `swapFeeManager`, while `CLFactory.getPool(token0, token1, int24)` keys each pool by `tickSpacing` (the minimum step between initialized LP price ticks — e.g. `100` ticks ≈ 1%). `SLIPSTREAM.<chain>.<BASE><QUOTE>_<tick_spacing>` therefore suffixes immutable `tickSpacing` rather than fee (`monte_venues::fees::default_fee_bps` returns `None`, so explicit `fees_bps` would be required if simulated; today `Simulation` is **No** because `QueueModel` is disabled for dynamic-fee pools). Active fee lives on `PoolState.dynamic_fee_pips` and archived `SlipstreamPoolSnapshot.fee`.
- **Storage slots differ per chain:** because Slipstream inserts `stakedLiquidity` (LP positions staked in reward gauges, separate from unstaked positions that pay `unstakedFee` to the protocol) and chain upgrades vary, Base (`8453`) places `(slot0, liquidity, ticks, tickBitmap)` at `(6, 16, 17, 18)` (slot `15` is `stakedLiquidity`), whereas Elysium (`99901`) places them at `(6, 13, 14, 15)` (slot `12` is `stakedLiquidity`). Verify slot offsets before enabling any new chain.
- **Swap signs are inverted in the raw archive & fees refresh on 15m window boundaries:** like [UNIV3](univ3.md), raw `incremental` `Swap` rows keep pool-side signs while replay flips them to the swapper's side. Dynamic `fee()`/`unstakedFee()` (expressed in pips, where `1 pip = 1e-6`, so `500 pips = 0.05%`) refresh at 15-minute window boundaries across live follow, bounded backfill, and multi-window replay, so intra-window volatility fees can drift between boundary samples (as seen in the Elysium fixture where swaps realized `501–529 pips` vs the `549 pips` window-start snapshot fee).
- **Inverted pools flip `token0`/`token1` in the book:** when `token0` has higher quote priority than `token1` under the two-tier rule (USD stables above native asset, above other tokens — e.g. `WHYPE`/`KNTQ` or `USDC`/`WHYPE`), the book names `token1` as base with reciprocal level prices (while `base_token`/`quote_token` stay in pool order).
:::

Shared on-chain recording behavior: [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

## How the Feed Works

### Instruments

- **Native ID:** chain ID and pool contract address, optionally with `factory_address` (to override the chain's default `CLFactory`, such as Base Slipstream v2 `0xade65c38cd4849adba595a4323a8c7ddfe89716a`) and `expected_instrument` (asserting the resolved instrument ID at startup and refusing to start if it disagrees):
  `{"chain_id": 99901, "pool_address": "0x5ecB73050f35D8bD67231512C3bef91ad0b3dcc7", "expected_instrument": "SLIPSTREAM.99901.KNTQHYPE_200", "comment": "SLIPSTREAM.99901.KNTQHYPE_200"}`.
- **Instrument ID:** `SLIPSTREAM.<chain ID>.<BASE><QUOTE>_<tick_spacing>`, using `orient_pair` in `crates/venues/src/clmm/mod.rs` shared with [UNIV3](univ3.md) and [UNIV4](univ4.md#instruments): chain ID from RPC (`8453` Base, `99901` Elysium), `token0` as base and `token1` as quote unless inverted (below), wrapped native normalized to native (`WETH` → `ETH`, `WHYPE` → `HYPE`), and positive `int24 tickSpacing`:
  - Base `WETH/USDC` (`0xb2cc224c1c9fee385f8ad6a55b4d94e92359dc59`, `tickSpacing = 100`) → `SLIPSTREAM.8453.ETHUSDC_100` (`inverted = false`).
  - Elysium `WHYPE/KNTQ` (`0x5ecB73050f35D8bD67231512C3bef91ad0b3dcc7`, `tickSpacing = 200`) → `SLIPSTREAM.99901.KNTQHYPE_200` (`inverted = true`).
  - Elysium `USDC/WHYPE` (`0x97796d80b6a1db78632f7451196b04f307329eb6`, `tickSpacing = 100`) → `SLIPSTREAM.99901.HYPEUSDC_100` (`inverted = true`).
- **Factory check:** the pool's `factory()` must match the chain's configured `CLFactory` (or `factory_address` override), and `CLFactory.getPool(token0, token1, int24 tickSpacing)` must return the pool address.
- **Inverted pools:** Slipstream sorts `token0 < token1` lexicographically by hex contract address rather than by base/quote convention, so a stablecoin or native token can land in `token0`. Under the shared two-tier quote priority (USD stables above `MON`/`ETH`/`HYPE`, above other tokens), if `token0` has strictly higher priority than `token1`, `token1` becomes the named base and prices invert accordingly while `base_token`/`quote_token` stay in pool order.
- **Market definitions:** segment headers store `factory`, `pool_address`, `base_token`, `quote_token`, decimals, observed `fee` and `unstaked_fee` (in pips), `tick_spacing`, and `inverted` (omitted when `false`).

### Book

Slipstream shares Uniswap v3's bit-level `slot0`, active `liquidity`, and `ticks` word packing, so the shared [`PoolBook`](../../../crates/market_data/src/clmm/book.rs) draws the same one-tick-wide book out to 500 ticks (`DEPTH_TICKS`) each side with per-level `CurveRange`s (`near_price`, `far_price`); see [How the Book Is Drawn](univ4.md#how-the-book-is-drawn) and [Curve Ranges and Exact Prices](univ4.md#curve-ranges-and-exact-prices). Level prices are drawn net of `PoolState.dynamic_fee_pips` (`Fees::Slipstream`, read from `fee()` and falling back to `default_fee`).

Three pool events decoded by `crate::univ3::events` change the book:

- **`Swap`:** pool-side token deltas, post-swap `sqrtPriceX96`, `tick`, and `liquidity`.
- **`Mint` and `Burn`:** liquidity additions and removals across `[tickLower, tickUpper)`, emitted as a `MultiLevelBookUpdate` (or omitted when no shown level changes).
- **Snapshots:** every minute the recorder writes a full state snapshot (`SlipstreamPoolSnapshot`, carrying `fee` and `unstakedFee`) and publishes `MarketDataUpdate::recorder_book_snapshot`; replay seeds from the latest snapshot at or before start.
- **Live stream subjects:** publishes on `md.slipstream.<symbol>.default` (with `.` replaced by `_`, e.g. `md.slipstream.99901_hypeusdc_100.default`) and on `.proposed`.

### Trades and book alignment

- **Same-packet alignment:** as on [UNIV3](univ3.md) and [UNIV4](univ4.md), each `Swap` produces a `TradeUpdate` followed by a `MultiLevelBookUpdate` of the moved ticks in one packet.
- **Sign reversal:** replay flips Slipstream's pool-side swap signs so `TradeUpdate::side` is the swapper's side and price is quote per named base, fee included.

### Clock and latency

- **Following vs. backfill timestamps:** follows the [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md) convention — `receivedTimestampNs` when following live blocks, whole-second block time (`timestampNs`) on backfill (`receivedTimestampNs` null), and minute-aligned block time on snapshots. See [Timestamp Basis](../../reference/market-data-spec/README.md#timestamp-basis).
- **Finality:** `default` records only finalized blocks; `proposed` publishes from proposed blocks.

## Gaps and Validity

- **No data loss on restarts:** on restart or disconnect, the recorder re-reads each pool from chain storage and resumes into the segment. Any missed window is **backfillable** via `START_BLOCK` / `END_BLOCK` from an archive RPC.
- **Quiet pools:** publishes only blocks that touch a tracked pool plus 1-minute book snapshots; see [Feed Validity](../../architecture/feed-validity.md).

### Seeding

- Seeding reads pool storage via batched `eth_getStorageAt` (`100` slots per JSON-RPC batch) using the chain's configured slot layout plus view calls for `fee()` and `unstakedFee()`:
  - Bounded backfill: at the block before `START_BLOCK`.
  - Live resume: at each pool's newest archived snapshot block.
  - Fresh live start (nothing archived): at the block before `START_BLOCK`, or at the block before the finalized head when `START_BLOCK` is unset. If the block before `START_BLOCK` is not finalized yet, at the finalized head. Every configured pool must already exist and be initialized at the seed block, or the recorder refuses to start. An old `START_BLOCK` needs an RPC that serves state that far back.
- Replay seeds from the latest archived `SlipstreamPoolSnapshot` (including its recorded `fee` and `unstakedFee`) at or before start and refuses to replay events with no preceding snapshot.

### Verification against the chain

- At each 15-minute window boundary:
  - **Live follow (recent blocks under the engine deadline):** verification reads header slots plus bitmap/tick words covering `tick ± 500` (`DEPTH_TICKS`), queries `fee()` and `unstakedFee()`, updates the live `PoolBook` (emitting a level diff and advancing `verify_generation` to resync speculative state), and fetches full pool storage only on a state mismatch.
  - **Bounded backfill (historical blocks):** verification skips storage comparison and runs a lightweight `fee()`/`unstakedFee()` read at the boundary so multi-window backfills track evolving pool fees cleanly.
  - **Multi-window replay:** when continuing into the next 15-minute window, `PoolReplay::refresh_on_continue` seeds the live book's `dynamic_fee_pips` and `unstaked_fee_pips` from that window's opening snapshot.
  - **Intra-window volatility fees:** because Slipstream fees adjust dynamically per swap/window rather than emitting `FeeUpdated` logs, intra-window fee moves between 15m boundary samples are not reflected until the next window boundary (for example, in the Elysium fixture window, swaps realized `501–529 pips` against a `549 pips` window-start fee).

## Simulation

The simulator cannot match orders on receive time or on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time). Slipstream
can change swap fees while a pool is active. The CLMM fill model assumes a fixed
rate, so setting explicit fees cannot enable it. The feed can still drive Signals in
strategy simulation.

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
| Base | `8453` | `(6, 16, 17, 18)` | Slot `15` is `stakedLiquidity` |
| Elysium | `99901` | `(6, 13, 14, 15)` | Slot `12` is `stakedLiquidity` |

- **`crates/market_data/schemas/slipstream_pool_event.avsc` (`SlipstreamPoolEvent`):** `Swap`, `Mint`, and `Burn` event rows sharing `Univ3PoolEvent`'s field layout (`timestampNs`, `blockNumber`, `transactionIndex`, `logIndex`, `transactionHash`, `eventType`, amounts, post-swap `sqrtPriceX96`/`liquidity`/`tick`, `tickLower`/`tickUpper`/`amount`, `receivedTimestampNs`).
- **`crates/market_data/schemas/slipstream_pool_snapshot.avsc` (`SlipstreamPoolSnapshot`):** `snapshotTimestampNs`, `blockNumber`, `blockHash`, `sqrtPriceX96`, `tick`, `liquidity`, dynamic `fee` (pips), `unstakedFee` (pips), initialized `ticks` (`tick`, `liquidityNet`), and `receivedTimestampNs`.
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
