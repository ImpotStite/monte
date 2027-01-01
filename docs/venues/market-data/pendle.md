# Pendle V2 AMM (PENDLE) Market Data

On-chain yield-tokenization AMM feed for Pendle V2 markets (`PendleMarketV7` and compatible factories), projecting each pool's logit-curve state into coupled Principal Token (`PT`) and Yield Token (`YT`) order books quoted in the Standardized Yield (`SY`) token's `accountingAsset`.

| | |
| --- | --- |
| **Products & IDs** | Multi-chain Pendle PT and YT instruments (`PENDLE.<chain ID>.<PT\|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>`, e.g. `PENDLE.143.PT_SUSDE_28JAN2027_9BF15C`, `PENDLE.143.YT_SUSDE_28JAN2027_9BF15C`) |
| **Chain & finality** | Ethereum (`1`), BNB Smart Chain (`56`), Monad (`143`), X Layer (`196`), HyperEVM (`999`), Robinhood Chain (`4663`), Base (`8453`), Plasma (`9745`), Arbitrum One (`42161`) · `default` records **finalized** blocks. With the default endpoints, only Monad can publish earlier updates on `.proposed`. |
| **Book** | **Level** book drawn from `MarketMathCore` on a 2-tier implied-APY grid (100 × `0.5 bp` near touch + 100 × `5.0 bp` deep, ≤ 200 levels/side) with marginal telescoping prices in `accountingAsset` (`caps_book_depth: false`); two streams (`incremental` events + 1-minute `snapshot`s) |
| **Trades vs. book** | Each instrument has its own packet. Only the packet for the traded instrument includes a `TradeUpdate` before the book update. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none. The pool holds no orders |
| **Per-event updates** | Yes for pool-state-moving logs: correlated `Swap`, `Mint`, `Burn`, standalone `UpdateImpliedRate`, and deduplicated `YT.NewInterestIndex` rows (every one from maturity on) archive and redraw the book; minute snapshots capture `timeToExpiry` drift and dynamic `pyIndex` / router fee overrides |
| **Same-event correlation** | Yes in Avro and on book updates via `(blockNumber, transactionIndex)` / `transactionHash` and `logIndex` (`BlockchainAttrs`); a `Swap`'s `TradeUpdate` is paired positionally right before its `MultiLevelBookUpdate` |
| **Venue time ⇒ distinct event** | Yes on archived block `timestampNs` (`venue_timestamp_ns` is `None` downstream) |
| **Clock** | Following runs on `receivedTimestampNs`; backfills run on whole-second block time (`timestampNs`); `supports_venue_time`: **no** |
| **Seeding & backfill** | Seeds from `market.readState(router)` + `yt.pyIndexCurrent()` (2 `eth_call`s per market and router, deduplicated across paired `PT`/`YT`); **backfillable** with an archive RPC endpoint |
| **Simulation & trading** | **Simulatable** (`QueueModel::PendleAmm`, IOC swaps only; passive orders rejected; `default_fee_bps` is `0/0` because swap fees are baked into the drawn levels) · No order entry |
| **Units** | Natural `PT` or `YT` units (`10^pt_decimals`), quoted in `accountingAsset`. Prices lie in `(0, 1)`. No `instrument-metadata.json` entry is needed. |
| **Config hot-reload** | No (restart `monte-recorder-<name>` after editing `instruments`) |

::: warning Watch out
- **Three distinct assets (`SY`, `yieldToken`, `accountingAsset`):** `1 PT + 1 YT = 1 accountingAsset` (`SY.assetInfo().assetAddress`, e.g. `USDe` for Monad `sUSDe`) `= 1 / pyIndex SY`. Both `PT` and `YT` books are quoted in `accountingAsset` with prices in `(0, 1)`. Because `MarketMathCore.sol` computes `totalAsset = totalSy * pyIndex / 1e18` in the same raw scale (`10^pt_decimals`) as `totalPt`, both standard and `Scaled18` SY wrappers normalize identically.
- **Router fee override (`readState(ROUTER_V4)`):** `market.readState(0x0)` returns the base `lnFeeRateRoot`, whereas `market.readState(ROUTER_V4)` applies `factory.getMarketConfig(market, router)` (`overriddenFee`, often more than 2× lower). Recording passes the configured router address (the chain's `PendleRouterV4` by default) and persists `lnFeeRateRoot` and `reserveFeePercent` on every minute snapshot.
- **`caps_book_depth` is `false`:** `YT` tokens trade near zero (e.g. `~0.0057 USDe` with ~600 bps spread on Monad `sUSDe` at 43 days to expiry), where bps-based depth capping would truncate nearly the entire YT book.
- **Exact PT vs. YT trade attribution:** Both PT swaps and YT flash-swaps emit `PendleMarket.Swap`. The recorder correlates `YT.Mint` / `YT.Burn` logs strictly between `Market.UpdateImpliedRate` and `Market.Swap` within the same transaction (ignoring unrelated `YT.Mint`/`YT.Burn` logs earlier in multi-step zap transactions) and persists `isYtTrade` and `ytAmount` in Avro so live and replay match bit-for-bit without double-counting volume.
- **Reserve accounting includes `netSyToReserve`:** On every `Swap`, `totalSy -= (netSyOut + netSyToReserve)` (the treasury skim leaves pool liquidity immediately).
:::

Shared on-chain recording behavior: [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md). Off-chain Pendle limit orders on the same markets: [Pendle Limit Order Book (PENDLELOB)](pendle-lob.md).

## How the Feed Works

### Instruments

The recorder resolves a Pendle market on-chain from its chain ID and market contract address. By default it records both the Principal Token (PT) and the Yield Token (YT). Set `kind` to `"pt"` or `"yt"` to record just one.

For example, this recorder entry selects the sUSDe market on Monad that matures on 28 January 2027.

```json
{"chain_id": 143, "market_address": "0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b"}
```

| Instrument | Resolved instrument ID |
| --- | --- |
| Principal Token | `PENDLE.143.PT_SUSDE_28JAN2027_9BF15C` |
| Yield Token | `PENDLE.143.YT_SUSDE_28JAN2027_9BF15C` |

Here `SUSDE` identifies the yield-bearing asset (sUSDe). **Both books quote prices in USDe**, the SY's `accountingAsset`. The instrument ID omits the quote asset.

Each instrument ID follows the form `PENDLE.<chain_id>.<PT|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>`.

- `<ASSET>` is the sanitized `SY.symbol()` with leading `SY-` and trailing `-scaled18` stripped.
- `<DDMMMYYYY>` is `market.expiry()` formatted in UTC.
- `<ADDR6>` is the first six hex digits after `0x` in `market_address`, uppercased. This reduces the chance of an ID collision when multiple pools share the same asset and expiry. Two addresses can still share the same prefix.

- **Factory check:** by default, `market.factory()` must match one of the chain's official Pendle market factories (`V6` down to `V1` from `pendle-core-v2-public/deployments/<chain>-core.json`) and `factory.isValidMarket(market)` must return `true`. Setting `"factory_address"` pins validation to that single factory.
- **Archive layout:** each instrument gets its own directory (`<market_address>_pt` and `<market_address>_yt`) under `pendle/<chain_id>/{incremental,snapshot}/`, while `PendleVenue` deduplicates RPC calls per unique `(market_address, router_address)`.

### Book

[`PendlePoolBook`](../../../crates/market_data/src/pendle/book.rs) evaluates [`MarketMathCore`](../../../crates/market_data/src/pendle/math.rs) (ported strictly with `libm` for determinism) on a fixed 2-tier implied-APY grid:

1. **Near touch:** 100 steps × `0.5 bp` (`0.00005`) implied APY per side (±0.50% APY).
2. **Deep book:** 100 steps × `5.0 bp` (`0.0005`) implied APY per side (out to ±5.50% APY), capped by Pendle's hard contract limits (`MAX_MARKET_PROPORTION = 0.96` when selling PT, and `postFeeExchangeRate >= 1.0` when buying PT).
3. **Marginal telescoping prices:** each slice `[Q_{k-1}, Q_k]` carries `ΔC_k / ΔQ_k` (asks) or `ΔR_k / ΔQ_k` (bids) so walking to a grid point reproduces the continuous single-swap cost. A partial fill inside a slice pays that slice's average price: levels carry no curve metadata, so neither signals nor the simulator interpolate within a slice. A swap after earlier ones is priced differently, see [Consumed liquidity invariants](#consumed-liquidity-invariants). Token rounding and the V7 minimum LP fee can make small swaps unavailable on chain, particularly near maturity. Above 1000% spot implied APY (near maturity or on distressed pools), `PendlePoolBook` switches from fixed APY steps to a dimensionless 2-tier logit grid so depth does not collapse under floating-point precision or `expm1` overflow. Exact PT/YT duality (`P_YT_bid = 1 - P_PT_ask`, `P_YT_ask = 1 - P_PT_bid`) holds at every level when the books use the same pool state and effective fee; near maturity, any sub-`1e-9` prefix slices on `YT` asks (and zero-fee top-of-book collisions on `YT` bids) merge into the first valid level to keep both telescoping and strict `best_bid < best_ask`. Separate PT and YT entries may use different routers. If their fees differ, opposite-side prices need not sum to one.
4. **Time decay and `pyIndex`:** `YT.NewInterestIndex` updates `pyIndex` on the exact block it occurs; minute snapshots and `PendleReplay::refresh_on_continue` redraw the book across 1-minute continuation windows as `timeToExpiry` shrinks and whenever `verify()` picks up updated `pyIndex` or router fee overrides.
5. **`pyIndex` for Signals:** both instruments carry the index as the scalar `py_index`, what one `SY` is worth in the accounting asset in whole tokens. It comes with the first book and each time it changes, and live also with every minute snapshot. Read it with [`ExternalScalar`](../../signals/external-scalar.md), or get the yield it implies with [`RealizedApy`](../../signals/realized-apy.md).
6. **Live stream subjects:** publishes on `md.pendle.<symbol>.default` (with `.` replaced by `_`, e.g. `md.pendle.143_pt_susde_28jan2027_9bf15c.default`) and on `.proposed`.

### Trades and book alignment

- For a `PendleMarket.Swap`, the traded instrument receives a `TradeUpdate` followed by its resulting `MultiLevelBookUpdate` in the same packet. The other instrument receives its book update in a separate packet at the same timestamp.
- **PT vs. YT attribution:** the recorder correlates `YT.Mint` and `YT.Burn` logs strictly between `Market.UpdateImpliedRate` and `Market.Swap` inside each transaction (`isYtTrade` and `ytAmount` persisted in Avro). A flash-swap `YT` Buy (`netPtOut < 0` + `YT.Mint`) emits `Side::Buy` on `YT` at `1 - pt_price`; a flash-swap `YT` Sell (`netPtOut > 0` + `YT.Burn`) emits `Side::Sell` on `YT` at `1 - pt_price`; pure `PT` swaps emit on `PT` at `pt_price`. A direct swap between PT and YT moves both through one pool swap: `ytAmount` is the YT part, and the rest of the pool's PT prints on `PT`.

### Clock and latency

- **Following vs. backfill timestamps:** follows the [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md) convention: `receivedTimestampNs` when following live blocks, whole-second block time (`timestampNs`) on backfill (`receivedTimestampNs` null), and minute-aligned block time on snapshots. See [Timestamp Basis](../../reference/market-data-spec/README.md#timestamp-basis).
- **Finality:** `.default` publishes only finalized blocks. For earlier updates, `.proposed` needs a source of block proposals, such as Monad’s `monadNewHeads` WebSocket subscription. The other eight chains use HTTP polling by default, so `.proposed` forwards the same updates as `.default` at finality.

## Gaps and Validity

- **No data loss on restarts:** on restart or disconnect, the recorder re-reads each pool from the chain at its newest archived snapshot block and resumes into the segment. Any missed window is **backfillable** via `START_BLOCK` / `END_BLOCK` from an archive RPC.
- **Quiet pools:** publishes updates for blocks that touch a tracked pool. At each minute boundary both live channels publish any time-decay level changes before processing the incoming block. The periodic snapshots use the same levels as the incremental feed; see [Feed Validity](../../architecture/feed-validity.md).
- **Expired markets:** once `block_ts_s >= expiry`, `PendlePoolBook` clears both sides cleanly with zero-quantity removals (emitting an empty book rather than stale or negative-time quotes).

### Seeding

- Seeding runs 2 concurrent `eth_call`s per unique `(market_address, router_address)` (`market.readState(router)` and `yt.pyIndexCurrent()`), deduplicated across paired `PT`/`YT` instruments:
  - Bounded backfill: at the block before `START_BLOCK`.
  - Live resume: at each instrument's newest archived snapshot block.
  - Fresh live start (nothing archived): at the block before `START_BLOCK`, or at the block before the finalized head when `START_BLOCK` is unset. If the block before `START_BLOCK` is not finalized yet, at the finalized head. Every configured pool must already exist and be initialized at the seed block, or the recorder refuses to start. An old `START_BLOCK` needs an RPC that serves state that far back.
- Replay seeds from the newest archived `PendlePoolSnapshot` at or before start and refuses to replay events with no preceding snapshot.

### Verification against the chain

- At each 15-minute window boundary, `PendleVenue::verify()` reads `market.readState(router)` and `yt.pyIndexCurrent()` once per unique `(market_address, router_address)`:
  - **Live follow (recent blocks):** detects and repairs any drift in `pyIndex`, router-overridden `lnFeeRateRoot`, `reserveFeePercent`, or core pool reserves (`totalPt`, `totalSy`, `totalLp`, `lastLnImpliedRate`), bumping `verify_generation` so `.proposed` resyncs.
  - **Bounded backfill (historical blocks):** keeps reserve replay exact while refreshing out-of-band `pyIndex` and router fee overrides when the RPC serves archive state. Verification skips state-lag retries for historical blocks so a pruned read does not delay other pools. A decoding or pool update error stops the backfill before the incomplete window is published.
  - **Multi-window replay:** `PendleReplay::refresh_on_continue` reconciles the full pool state, including repaired reserves and router fees, and redraws for `timeToExpiry` drift at each minute boundary, independent of replay chunk size.

## Simulation

The simulator matches on receive time only. Block time serves as a replay clock
for backfills. Matching on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time)
is unavailable.

The `PendleAmm` fill model uses neither a FIFO queue nor a book lead. IOC swaps
(`Aggressor`) walk the drawn PT or YT marginal telescoping levels directly at
their recorded fee-inclusive prices without de-grossing (a swap after earlier
ones pays less, see below), and `default_fee_bps`
is `0 / 0` so swap fees are not double-counted (simulations can still pass an
explicit `fees_bps` override).

### Consumed liquidity invariants

Each side has its own cumulative quantity axis, starting at the best price.
For a limit covering `Q` tokens, let `C(Q)` be the amount already taken
within that prefix of the curve.

A snapshot that repeats the current book, such as a recorder checkpoint,
changes nothing: what was taken stays taken.

- **IOC.** Fill at most `Q - C(Q)`, taking the earliest available units.
  A fill of `f` increases consumption at every prefix `x` to
  `min(x, C(x) + f)`. Repeating an exhausted order fills zero.
- **Price of a later swap.** The contract charges a whole swap at the average
  price at its end. With `P(x)` the average price of the first `x` tokens
  drawn, a swap of `q` after `c` already taken costs `q * P(c + q)`. It is
  never worse than the levels it takes. This ignores the small change in the
  pool's total reserves, so on 6,000 random later swaps the price was off by
  0.25 bp of the asset at the median and 1.7 bp at the 95th percentile. The
  remaining levels alone were off by 9.4 and 36.5 bp.
- **Trading back.** On chain, selling tokens back refills the pool, unlike
  selling into the bids of an order book. So a sale first gives back what our
  purchases still hold of the asks, starting where the last one ended, then
  takes the drawn bids. Buying after selling works the same way. The whole
  swap pays the price at its end: with `c` bought before, a sale of `q < c`
  gets `q * P(c - q) / f^2` on `PT`, where `f` is the pool's fee factor, read
  from the gap between the two drawn sides. A `YT` price is 1 minus the `PT`
  price. The limit applies to that one price, as on chain. Repeated round trips therefore do not exhaust the pool. When fees
  hide the asks, the sale pays the price at the drawn pool instead, which is
  lower. On 40 live pools on 1 January 2027, selling back `YT` worth 2% of
  the pool's `PT` was 0.003% off the contract at the median, 0.027% at worst.
- **Time, index and fee changes.** Keep `C` unchanged. A redraw can move
  prices, merge levels or hide the entire book. Restoring visibility alone
  cannot restore consumed tokens.
- **Mint and Burn.** Use the visible slices immediately before the change
  and the last observed boundaries for hidden slices. A single interior
  quote counts as the first visible slice. Deeper levels retain their
  previous ends unless a merged level covers them. Even an empty book
  must receive the resize. For each slice `[a, b]` and PT reserve scale `s`,
  charge `min(C(b) - C(a), s * (b - a))` from the start of the new slice
  at `s * a`. This makes the result independent of how many orders took
  the same quantity inside a merged level. Two fills of 40 and 20 PT in
  a slice shrinking from 100 to 75 PT leave 15 PT available. Excess
  consumption never spills into another slice.
- **Swap.** Both instruments receive the swap marker and the PT that left
  the pool, even though only one receives a trade print. A swap of `d` PT
  moves the start of both sides by `d`, so what we took stays taken at the
  same place on the curve. A small swap does not refill the pool. Older
  updates without the size clear consumption.

Replay can infer a missed proportional resize from the LP supply and both
reserves when the implied rate is unchanged. Integer rounding may leave
each reserve within one raw token unit of the proportional amount.

For snapshots and older updates without a redraw cause, the simulator
estimates which levels correspond by projecting prices at constant implied
rate. Unlike the tagged changes above, such an update loses the consumption of
levels it does not show, for example on a side hidden by fees. Those levels
are fresh when they return.

When replay or live delivery restamps a Pendle update, the header retains the
original block time for pricing. Receive time still controls order scheduling
and expiry.

The simulator parses UTC maturity from
the canonical instrument ID and invalidates the book as soon as simulated time
reaches maturity even without a new snapshot. An empty non-seed `BookSnapshot`
signals a lost book and blocks partial level diffs until a fresh snapshot
reseeds it, while an empty `RecorderBookSnapshot` (a newly seeded pool awaiting
its first `Mint`) still accepts subsequent diffs. Passive resting orders
(`Quoter`, GTC, or `post_only`) are rejected because Pendle AMM pools hold no
resting limit orders; use [`PENDLELOB`](pendle-lob.md) for limit-order books.
Each instrument has its own simulator instance, so simultaneous fills on paired
`PT` and `YT` books in the same block do not deduct from each other's pool
liquidity.

### Yield and maturity

A Yield Token (`YT`) pays its holder the interest its asset earns until
maturity, then is worth nothing. A Principal Token (`PT`) pays no interest and
redeems for 1 `accountingAsset` at maturity. By default a simulation counts
neither, so a strategy that holds `YT` looks worse than it was. Set
`include_yield=True` on a `StrategySimulation` or `StrategySimulationBatch` to
settle both, on `PENDLE` and `PENDLELOB` instruments alike.

For example, `pyIndex` goes from 1.200 to 1.206 while a strategy holds 1,000
`YT`. The interest is `1000 * (1.206 / 1.200 - 1) = 5`, Pendle keeps 5% of
it, and the strategy receives 4.75 in the `accountingAsset`.

- **Interest.** Each archived rise of `pyIndex` in `[start_ns, end_ns)` pays
  `position * (new / old - 1)` on the position held at that moment. The
  summary's `yield_quote` is the total, already included in `pnl`.
- **Pendle's fee.** A holder receives the interest minus `yield_fee_rate`,
  default `0.05`. That is `interestFeeRate()` on the current yield contract
  factories. Older ones charge `0.03`. A short position pays the interest in
  full: Pendle's fee comes out of the holder's share.
- **Maturity.** From the maturity in the instrument ID, the PnL mark is 1 for
  `PT` and 0 for `YT`, in place of the mark signal, whose book is gone. The
  position stays open at that mark. The contract settles `YT` on the first
  call after maturity, so the last interest is the `pyIndex` of the first call
  archived in the hour that follows, or the first higher one in the snapshots
  if there is no call. `end_ns` must be later than maturity to include it, and a run that starts
  at or after maturity fails.
  The run fails if the archive holds no such call and stops before the end of
  that hour, because the last interest is then unknown. A remote run fetches
  data only up to `end_ns`, so set `end_ns` at least an hour after maturity.
  Archives recorded before the recorder kept calls that leave `pyIndex`
  unchanged can count one rise too many when it moves in steps, such as once a
  day. Backfill the hour after maturity again to fix it.
- **Data.** Interest is read from the market's `PENDLE` archive under
  `market_data_root`, from its `YT` or else its `PT` directory. A `PENDLELOB`
  archive does not store `pyIndex`, so record or
  [backfill](../../operations/data-backfill/README.md) the same market on
  `PENDLE`. For a remote run, also list that `PENDLE` instrument in
  `instruments` so that it is fetched. The run fails if more than an hour
  passes without a reading.

Reward tokens are counted only if you give their rate, as
[below](#rewards-for-holding-pt-or-yt), and points never are. Interest is booked as cash when the
index rises, so it does not itself earn interest before being claimed. On
chain, a claim also uses the index at the exact purchase block, while a
simulation uses the last archived one, at most 15 minutes old while the
recorder follows the chain.

Simulate with a submit latency above zero. At zero, an order sent on the same
snapshot that shows a rise can fill before the interest is paid, and so earn
interest it did not hold the `YT` for.

### Rewards for holding PT or YT

Some markets pay an extra reward, often in another token such as MON, to
whoever holds their `YT`. `pyIndex` does not include it, and Monte does not
record it. Give its rate in `holder_rewards` instead:

```python
YT = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8"
StrategySimulation(
    ...,
    holder_rewards={
        YT: [
            {"apr": 0.0285},  # 3% in USDC, minus Pendle's 5% fee
            {"apr": 0.0401, "end_ns": 1_798_416_000_000_000_000},  # MON, until 28 December
        ]
    },
)
```

Holding 10,000 `YT` for a day earns `10000 * (0.0285 + 0.0401) / 365 = 1.88`
in the `accountingAsset`. The summary reports the total as
`holder_rewards_quote`.

- **Rate.** `apr` is the yearly reward per token held, divided by one
  `accountingAsset`, not by the token's price. Sites that divide by the price
  of a `YT` show hundreds of percent for the same reward.
- **Dates.** A reward applies from `start_ns` to `end_ns`, by default the whole
  run, and always stops at maturity. Rewards on the same token add up. When a
  rate changes during the run, list one entry per period.
- **Position.** Each position earns for exactly as long as it is held. A short
  position earns and pays nothing.
- **Outside `pnl`.** The reward changes no order, `pnl` or drawdown. Add
  `holder_rewards_quote` to `pnl` for the total. It values the reward token at
  the price behind your `apr`, and ignores any later move.

**Where to find today's rate:**

- **Pendle's API.** `underlyingRewardApyBreakdown` in a market's
  [data](https://api-v2.pendle.finance/core/v1/143/markets/0x88c5d8a908834e44b421cb67aec9a931782f9538)
  lists each reward as `absoluteApy`:

  | Entry | Who earns it |
  | --- | --- |
  | `lpExclusive: true` | Liquidity providers only: leave it out |
  | `ytExclusive: true` | `YT` holders |
  | `source: "DYNAMIC_INCENTIVE"` without `ytExclusive` | `PT` holders ([Dynamic Incentives](https://docs.pendle.finance/pendle-v2/ProtocolMechanics/Mechanisms/DynamicIncentives)) |
  | `source: "EXTERNAL_REWARD"` | `YT` holders, minus Pendle's 5% fee: multiply by 0.95 |

- **[Merkl](https://app.merkl.xyz/protocols/pendle)**, which pays some of these
  rewards. Its APR for a `YT` is divided by the `YT` price, so use
  `daily rewards / YT supply / accountingAsset price * 365` instead, with the
  rewards and the price in dollars. In December 2026 it showed 354% for `YT`
  earnAUSD on Monad, which is 2.3% by this measure. The same campaign can also
  be in Pendle's API: count it once.

Do not skip the `accountingAsset` price unless it is about $1. If it is ETH at
$3,000, a reward of $0.30 a year per `YT` is an `apr` of `0.30 / 3000 = 0.0001`.
Entering `0.30` would pass the 0 to 1 check and count 3,000 times too much.

**For a past period**, Pendle publishes most of what it paid, usually week by
week, in
[merkle-distributions](https://github.com/pendle-finance/merkle-distributions/tree/main/external-rewards).
Since mid-September 2026, each entry of a `campaign.json` names the market
(`assetId`), who was paid (`position`: `PT`, `YT` or `LP`), the dates and the
total (`sumAmount`, in the token's smallest unit). The rate is then
`tokens paid * token price / PT or YT supply / accountingAsset price * 365 / days`,
with both prices in dollars. For example, 3,292,900 MON at $0.00914 over 14 days,
shared by 19.5 million `YT` whose `accountingAsset` is worth $1, is 4.0% a year.
The total is often fixed, so the rate falls as more `YT` is minted.
Rewards paid through Merkl are not in that repository.

## Recording and Development

Shared on-chain recorder setup: [On-chain Venue Recording](../../operations/recorder-setup/onchain.md).

### Configuration

- **Binary & code:** `pendle_recorder` (`monte-market-data-recorder`), run as a per-chain unit such as `monte-recorder-pendle-monad.service`. Market definitions live in `crates/venues/src/pendle/`; curve math, book projection, event correlation, recorder, and replay live in `crates/market_data/src/pendle/`; Avro schemas live in `crates/market_data/schemas/`.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "pendle-monad",
    "binary": "pendle_recorder",
    "extra_env": {
      "BATCH_BLOCKS": "100"
    },
    "instruments": [
      {
        "chain_id": 143,
        "market_address": "0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b",
        "kind": "both",
        "expected_pt_instrument": "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
        "expected_yt_instrument": "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
        "comment": "Monad sUSDe 28Jan2027 PT+YT"
      }
    ]
  }
  ```

  `"kind"` defaults to `"both"` (`"pt"`, `"yt"`, or `"both"`); `"comment"` is optional and ignored by the recorder; `"factory_address"` and `"router_address"` optionally override the chain's defaults; `"expected_instrument"` (for single-side entries) and `"expected_pt_instrument"` / `"expected_yt_instrument"` assert resolved instrument IDs at startup. For manual runs or backfills, set `MARKET_DATA_RECORDED_INSTRUMENTS` to the path of a JSON file containing that `{"instruments": [...]}` object. Restart `monte-recorder-<name>` after editing `instruments`.

- **Chain deployments & environment variables:**

  | Chain | ID | Primary Market Factory (`V6`) | Older Official Factories | Router (`ROUTER_V4`) | HTTP RPC Env Var (default) | Websocket Env Var (default) |
  | --- | --- | --- | --- | --- | --- | --- |
  | Ethereum | `1` | `0x6d247b1c044fa1e22e6b04fa9f71baf99eb29a9f` | `V5`, `V4`, `V3`, `V1` | `0x888888888889758f76e7103c6cbf23abbf58f946` | `ETHEREUM_RPC_URL` (`https://ethereum-rpc.publicnode.com`) | `ETHEREUM_RPC_WEBSOCKET_URL` (none) |
  | BNB Smart Chain | `56` | `0x80ce46449df1c977f6ba60495125ce282f83ddfb` | `V5`, `V4`, `V3`, `V1` | `0x888888888889758f76e7103c6cbf23abbf58f946` | `BSC_RPC_URL` (`https://bsc-rpc.publicnode.com`) | `BSC_RPC_WEBSOCKET_URL` (none) |
  | Monad | `143` | `0xa3cb62a49b66eb2536cf6f3c7ac82293784888a3` | none | `0x888888888889758f76e7103c6cbf23abbf58f946` | `RPC_URL` (`https://rpc.monad.xyz`) | `RPC_WEBSOCKET_URL` (`wss://rpc.monad.xyz`) |
  | X Layer | `196` | `0x544bf81c855ae84c1e8b65d5e38770898d01eee2` | none | `0x888888888889758f76e7103c6cbf23abbf58f946` | `XLAYER_RPC_URL` (`https://rpc.xlayer.tech`) | `XLAYER_RPC_WEBSOCKET_URL` (none) |
  | HyperEVM | `999` | `0xb5cd902cbef8461b8d6fa852f93784f090fd7beb` | `V5` | `0x888888888889758f76e7103c6cbf23abbf58f946` | `HYPEREVM_RPC_URL` (`https://rpc.hyperliquid.xyz/evm`) | `HYPEREVM_RPC_WEBSOCKET_URL` (none) |
  | Robinhood Chain | `4663` | `0x544bf81c855ae84c1e8b65d5e38770898d01eee2` | none | `0x888888888889758f76e7103c6cbf23abbf58f946` | `ROBINHOOD_RPC_URL` (`https://rpc.mainnet.chain.robinhood.com`) | `ROBINHOOD_RPC_WEBSOCKET_URL` (none) |
  | Base | `8453` | `0x81e80a50e56d10c501ff17b5fe2f662bd9ea4590` | `V5` | `0x888888888889758f76e7103c6cbf23abbf58f946` | `BASE_RPC_URL` (`https://mainnet.base.org`) | `BASE_RPC_WEBSOCKET_URL` (none) |
  | Plasma | `9745` | `0x84a240fa784e7f03cb99ba3716065961c5d0d531` | `V5` | `0x888888888889758f76e7103c6cbf23abbf58f946` | `PLASMA_RPC_URL` (`https://rpc.plasma.to`) | `PLASMA_RPC_WEBSOCKET_URL` (none) |
  | Arbitrum One | `42161` | `0x49f2f7002669e0e4425fa0203975625ab4af3143` | `V5`, `V4`, `V3`, `V1` | `0x888888888889758f76e7103c6cbf23abbf58f946` | `ARBITRUM_RPC_URL` (`https://arb1.arbitrum.io/rpc`) | `ARBITRUM_RPC_WEBSOCKET_URL` (none) |

  Public endpoints that prune historical state ahead of `finalized` (such as Ethereum or Robinhood Chain) require pointing `<CHAIN>_RPC_URL` at an archive RPC for `pendle_recorder` seeding, verification, and backfills.

  In follow mode `pendle_recorder` also accepts the shared event-stream variables `ONCHAIN_EVENT_STREAM_URL` and `ONCHAIN_EVENT_STREAM_READ_TIMEOUT_SECS`; see [Chain Event Stream Integration](../../operations/recorder-setup/chain-event-stream.md).

::: details Avro schemas
- **`crates/market_data/schemas/pendle_pool_event.avsc` (`PendlePoolEvent`):** correlated `Swap`, `Mint`, `Burn`, standalone `UpdateImpliedRate`, and `NewInterestIndex` rows (only when the index moves before maturity) carrying `timestampNs`, `blockNumber`, `transactionIndex`, `logIndex`, `transactionHash`, `eventType`, addresses (`caller`, `receiver`), raw integer amounts as decimal strings (`netPtAmount`, `netSyAmount`, `netLpAmount`, `netSyFee`, `netSyToReserve`), `lastLnImpliedRate`, `pyIndex`, `isYtTrade`, `ytAmount` (absent in older recordings), and `receivedTimestampNs`.
- **`crates/market_data/schemas/pendle_pool_snapshot.avsc` (`PendlePoolSnapshot`):** `snapshotTimestampNs`, `blockNumber`, `blockHash`, `totalPt`, `totalSy`, `totalLp`, `scalarRoot`, `lnFeeRateRoot`, `lastLnImpliedRate`, `pyIndex`, `expiry`, `reserveFeePercent`, and `receivedTimestampNs`.
:::

### Output

```text
MARKET_DATA_ROOT/
  pendle/
    <chain_id>/
      incremental/<market_address>_{pt,yt}/<YYYY>/<MM>/<DD>/<first>_<last>.avro
      snapshot/<market_address>_{pt,yt}/<YYYY>/<MM>/<DD>/<first>_<last>.avro
```

- **`incremental` (`PendlePoolEvent`):** one row per correlated `Swap`, `Mint`, `Burn`, standalone `UpdateImpliedRate`, or `NewInterestIndex` with block, transaction, and log index.
- **`snapshot` (`PendlePoolSnapshot`):** complete pool reserves, immutable `scalarRoot`/`expiry`, active router-overridden `lnFeeRateRoot`/`reserveFeePercent`, `lastLnImpliedRate`, and `pyIndex`.
