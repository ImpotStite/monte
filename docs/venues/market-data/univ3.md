# Uniswap v3 (UNIV3) Market Data

On-chain concentrated-liquidity AMM feed for Uniswap v3 pools across supported EVM chains (Ethereum `1`, Monad `143`, HyperEVM `999`, Base `8453`, Arbitrum One `42161`, and Elysium `99901`), recorded for prices and depth using the same drawn-book model as [Uniswap v4](univ4.md); live trading is documented in [UNIV3 Order Entry](../order-entry/univ3.md).

| | |
| --- | --- |
| **Products & IDs** | Multi-chain Uniswap v3 pools (`UNIV3.<chain ID>.<BASE><QUOTE>_<fee>`, e.g. `UNIV3.143.MONUSDC_3000`) |
| **Chain & finality** | Ethereum (`1`), Monad (`143`), HyperEVM (`999`), Base (`8453`), Arbitrum One (`42161`), Elysium (`99901`) · `default` records **finalized** blocks; `proposed` publishes from proposed blocks |
| **Book** | **Level** book drawn from pool state (1 level/tick out to 500 ticks either side, with `CurveRange` per level); two streams (`incremental` events + 1-minute `snapshot`s) |
| **Trades vs. book** | **Same packet** — each `Swap` emits a `TradeUpdate` (signs flipped to swapper's side) followed by a `MultiLevelBookUpdate`. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none. The pool holds no orders |
| **Per-event updates** | Yes for price/liquidity-moving pool logs — each `Swap`, `Mint`, and `Burn` archives 1:1 and emits updates when touching the ±500-tick window (non-book logs like `Collect`/`Flash` are omitted). |
| **Same-event correlation** | Yes in Avro and on book updates via `(blockNumber, transactionIndex)` / `transactionHash` and `logIndex` (`BlockchainAttrs`); a `Swap`'s `TradeUpdate` carries no `BlockchainAttrs` and is paired positionally right before its `MultiLevelBookUpdate`. |
| **Venue time ⇒ distinct event** | Yes on archived block `timestampNs` (different whole-second block times ⇒ different blocks and transactions; `venue_timestamp_ns` is `None` downstream). |
| **Clock** | Following runs on `receivedTimestampNs`; backfills run on whole-second block time (`timestampNs`); `supports_venue_time`: **no** |
| **Seeding & backfill** | Seeds from batched `eth_getStorageAt` (auto-repairs on window-boundary mismatch); **backfillable** with an archive RPC endpoint |
| **Simulation & trading** | CLMM fill model (no FIFO queue or book lead) · [UNIV3 Order Entry](../order-entry/univ3.md) |
| **Units** | Units of the named base (`token0`, or `token1` for an inverted pool; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart `monte-recorder-univ3` after editing `instruments` |

::: warning Watch out
- **Inverted pools flip `token0`/`token1` in the book:** when `token0` has higher quote priority than `token1` under the two-tier rule (USD stables above `MON`/`ETH`/`HYPE`, above other tokens — e.g. `USDC`/`WHYPE` or `WMON`/memecoin), the pool is recorded and tradeable with `token1` as the named base and reciprocal level prices (while `base_token`/`quote_token` stay in pool order).
- **Factory verification & overrides:** by default, the pool's `factory()` must match the chain's configured Uniswap v3 factory (`0x204faca1...` on Monad, `0x1f98431c...` on Ethereum/Arbitrum, `0x33128a8f...` on Base, `0xf0db7b58...` on HyperEVM, `0x1707327f...` on Elysium) and `getPool(token0, token1, fee)` must name it. Optional `factory_address` overrides the chain's default factory for compatible v3 forks.
- **Swap signs are inverted in the raw archive:** v3 logs swap amounts from the pool's perspective (positive = pool received, negative = pool paid), the opposite of v4. Raw `incremental` rows preserve v3's sign; replay flips them so trade sides match the swapper's side.
:::

Shared on-chain recording behavior: [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

## How the Feed Works

### Instruments

- **Native ID:** chain ID and pool contract address, optionally with `factory_address` (to override the chain's default factory) and `expected_instrument` (asserting the resolved instrument ID at startup and refusing to start if it disagrees):
  `{"chain_id": 143, "pool_address": "0x659b...", "expected_instrument": "UNIV3.143.MONUSDC_3000", "comment": "UNIV3.143.MONUSDC_3000"}`.
- **Instrument ID:** `UNIV3.<chain ID>.<BASE><QUOTE>_<fee>`, using the same rule as [UNIV4's naming](univ4.md#instruments) (`crates/venues/src/clmm/mod.rs`): chain ID from RPC (`1` Ethereum, `143` Monad, `999` HyperEVM, `8453` Base, `42161` Arbitrum One, `99901` Elysium), `token0` as base and `token1` as quote unless the pool is inverted (below), each chain's wrapped native token named as its native asset (`WMON` → `MON`, `WETH` → `ETH`, `WHYPE` → `HYPE`), and the fee in pips (millionths; 0.3% = `3000`). The WMON/USDC 0.3% pool on Monad is `UNIV3.143.MONUSDC_3000` (about \$0.9M/day in late November 2026; its 0.05% and 0.01% pools are nearly empty).
- **Factory check:** by default, the pool's `factory()` must be Uniswap's v3 factory configured for that chain, and that factory's `getPool(token0, token1, fee)` must name the pool. Setting optional `factory_address` overrides the chain's default factory for compatible v3 forks.
- **Inverted pools are recorded and tradeable:** Uniswap sorts `token0 < token1` lexicographically by hex contract address rather than by base/quote convention, so a stablecoin or native token can land in `token0`. Quote currencies have two priority tiers — USD stables (`USDC`, `AUSD`, `USDT`, `USDT0`, `USDE`, `USDH`) above the chain's native asset (`MON`, `ETH`, or `HYPE`, native and wrapped), above everything else. When `token0` has strictly higher quote priority than `token1` (for example `USDC`/`WHYPE` or `WMON`/memecoin, while `WMON`/`USDC` and `WETH`/`USDC` stay straight), the name puts `token1` first (`HYPEUSDC`, `MEMEMON`). `base_token` and `quote_token` stay in pool order, and the book inverts the price so the named base is `token1`: quantities are in units of the named base.
- **Market definitions:** every segment header carries the factory, pool address, both tokens and their decimals (kept in pool order), the fee, the tick spacing, and `inverted` (omitted when `false`).

### Book

Pool state and tick math are the same in v3 and v4, so a v3 pool is drawn by the exact same code: one level per tick out to 500 ticks either side, priced at the tick's far edge before fees, with each level carrying the `CurveRange` it covers. See [How the Book Is Drawn](univ4.md#how-the-book-is-drawn) and [Curve Ranges and Exact Prices](univ4.md#curve-ranges-and-exact-prices).

What differs from v4 is where the pool lives and what it logs: each v3 pool is its own contract, a swap is signed from the pool's side, liquidity changes are `Mint` and `Burn`, and the protocol's cut comes out of the pool's fee rather than on top of it.

Three pool events change the book:

- **`Swap`:** what the pool received (positive) and paid (negative) of each token, followed by its price, tick, and active liquidity.
- **`Mint`** and **`Burn`:** liquidity added and removed over a tick range; each becomes a `MultiLevelBookUpdate`.

`Collect` (LP fee withdrawals), `Flash` (intra-transaction flash loans), and the oracle and protocol-fee events change no price or liquidity and are not recorded. A protocol-fee change does not reprice the book because v3 takes the protocol's cut from the pool's fee, so a swapper pays the pool's fee either way.

- **Touch width:** in continuous liquidity the best bid and ask are about one tick apart, or two at a tick boundary.
- **Snapshots:** the recorder publishes a full book snapshot every minute.

### Trades and book alignment

- **Same-packet alignment:** as on UNIV4, each `Swap` becomes a `TradeUpdate` followed by a `MultiLevelBookUpdate` of the levels it moved.
- **Sign reversal:** replay flips v3's pool-side swap signs so a trade's side is the swapper's, matching UNIV4.

### Clock and latency

- **Following vs. backfill timestamps:** follows the [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md) convention — `receivedTimestampNs` when following, whole-second block time (`timestampNs`) on backfill, and minute-aligned block time on snapshots.
- **Finality:** only finalized blocks are recorded on `default`; a `proposed` channel publishes from proposed blocks.

## Gaps and Validity

- **No data loss on restarts:** on restart or disconnect, the recorder re-reads each pool from the chain and resumes into the same segment.
- **Quiet pools:** the recorder publishes only blocks that touch the pool plus a 1-minute book snapshot.

### Seeding

- Seeding reads the pool's full storage state via batched `eth_getStorageAt` (`slot0`, `liquidity`, the pool's tick bitmap — about 116 words for a 60-spacing pool — and every initialized tick):
  - Bounded backfill: at the block before `START_BLOCK`.
  - Live resume: at each pool's newest archived snapshot block.
  - Fresh live start (nothing archived): at the block before `START_BLOCK`, or at the block before the finalized head when `START_BLOCK` is unset. If the block before `START_BLOCK` is not finalized yet, at the finalized head. Every configured pool must already exist and be initialized at the seed block, or the recorder refuses to start. An old `START_BLOCK` needs an RPC that serves state that far back.

### Verification against the chain

- At each window boundary (for recent blocks, under a 10 s engine deadline), verification reads only the pool's header and the bitmap words and ticks covering `tick ± 500` (`DEPTH_TICKS`), 100 slots per JSON-RPC batch (Monad's RPC refuses a batch of 1,000).
- Only on a mismatch does it fetch the full pool state to repair the book. Old blocks are skipped, and RPC errors or timeouts are logged without stopping recording.
- Over six hours of MON/USDC on 2026-11-29, no window boundary found a mismatch.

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

Shared on-chain recorder setup: [On-chain Venue Recording](../../operations/recorder-setup/onchain.md).

### Configuration

- **Binary & code:** `univ3_recorder` (`monte-market-data-recorder`), run as `monte-recorder-univ3.service`. `crates/market_data/src/univ3/` holds v3-specific events, archive rows, storage reads, and `ClmmProtocol` (`protocol.rs`); recording, replay, and the drawn book are shared with UNIV4 in `crates/market_data/src/clmm/`; the definition lives in `crates/venues/src/univ3/`.
- **RPC & batching:** requires an RPC that serves historical state at past blocks and supports JSON-RPC batches (100 slots per batch). Log requests are chunked to `BATCH_BLOCKS` blocks because the RPC caps `eth_getLogs` at 100 blocks.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "univ3",
    "binary": "univ3_recorder",
    "extra_env": {
      "BATCH_BLOCKS": "100"
    },
    "instruments": [
      {
        "chain_id": 143,
        "pool_address": "0x659bd0bc4167ba25c62e05656f78043e7ed4a9da",
        "expected_instrument": "UNIV3.143.MONUSDC_3000",
        "comment": "UNIV3.143.MONUSDC_3000"
      }
    ]
  }
  ```

  `"comment"` is optional and ignored by the recorder; `"factory_address"` optionally overrides the chain's default factory; `"expected_instrument"` optionally asserts the resolved instrument ID at startup. For manual runs or backfills, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Restart `monte-recorder-<name>` after changing `instruments`.

- **Chain selection & environment variables:**
  - Every entry in `instruments` must name the same chain (deployment validation and the recorder both refuse a unit that mixes chains). To record another chain on the same host, add a separate recorder entry with a distinct `"name"` (for example `"univ3-base"` with `"binary": "univ3_recorder"`). That chain selects the RPC variables and default factory, and the RPC must serve that chain (`eth_chainId`) or the recorder refuses to start.
  - Keep RPC URLs (which may contain an API key) in `/etc/monte/monte.env`, not in the unit's `extra_env`, which deployment copies into the checked-in services config's generated example. Unknown chains are refused at startup (`onchain::resolve::chain_rpc` / `clmm::require_chain`).

  | Chain | ID | Native | UniV3 Factory | HTTP RPC Var (default) | Websocket Env Var (default) |
  | --- | --- | --- | --- | --- | --- |
  | Ethereum | `1` | `ETH` | `0x1f98431c8ad98523631ae4a59f267346ea31f984` | `ETHEREUM_RPC_URL` (`https://ethereum-rpc.publicnode.com`) | `ETHEREUM_RPC_WEBSOCKET_URL` (`—`) |
  | Monad | `143` | `MON` | `0x204faca1764b154221e35c0d20abb3c525710498` | `RPC_URL` (`https://rpc.monad.xyz`) | `RPC_WEBSOCKET_URL` (`wss://rpc.monad.xyz`) |
  | HyperEVM | `999` | `HYPE` | `0xf0db7b58379503491d857db50ac9ece64c653918` | `HYPEREVM_RPC_URL` (`https://rpc.hyperliquid.xyz/evm`) | `HYPEREVM_RPC_WEBSOCKET_URL` (`—`) |
  | Base | `8453` | `ETH` | `0x33128a8fc17869897dce68ed026d694621f6fdfd` | `BASE_RPC_URL` (`https://mainnet.base.org`) | `BASE_RPC_WEBSOCKET_URL` (`—`) |
  | Arbitrum One | `42161` | `ETH` | `0x1f98431c8ad98523631ae4a59f267346ea31f984` | `ARBITRUM_RPC_URL` (`https://arb1.arbitrum.io/rpc`) | `ARBITRUM_RPC_WEBSOCKET_URL` (`—`) |
  | Elysium | `99901` | `HYPE` | `0x1707327f626496a7b5b3872e7e4d2879df7d7a9f` | `ELYSIUM_RPC_URL` (`https://rpc.elysium.kinetiq.xyz`) | `ELYSIUM_RPC_WEBSOCKET_URL` (`—`) |

### Output

```text
MARKET_DATA_ROOT/
  univ3/
    <chain_id>/
      incremental/<pool_address>/<YYYY>/<MM>/<DD>/<first>_<last>.avro
      snapshot/<pool_address>/<YYYY>/<MM>/<DD>/<first>_<last>.avro
```
*(Legacy Monad archives written directly under `univ3/{incremental,snapshot}/<pool_address>/` remain readable by replay and the catalog.)*

- **`incremental` (`Univ3PoolEvent`):** one row per `Swap`, `Mint`, or `Burn`, with block, transaction, and log index and fields as logged. Amounts and liquidity are raw integers as decimal strings; swap amounts keep v3's pool-side sign.
- **`snapshot` (`Univ3PoolSnapshot`):** the pool's `sqrtPriceX96`, tick, active liquidity, and the net liquidity of every initialized tick.
- **Typical size:** a 15-minute MON/USDC 0.3% window is 2 to 11 KB of events and about 6.5 KB of snapshots.
