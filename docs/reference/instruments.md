# Instruments

An **instrument** is one specific tradable market (one order book) on one
specific venue.

In `monte`, every instrument has a unique canonical **instrument ID** shaped
like `VENUE.SYMBOL` — for example `BINANCE.BTCUSDT` or `KURU2.MONUSDC`. You
pass that string everywhere: to Signals, Actors, Strategies, `feed_replay`, and
simulations.

## Contents

- [What Is an Instrument?](#what-is-an-instrument)
- [Product Types in monte](#product-types-in-monte)
- [Canonical IDs](#canonical-ids)
- [Canonical ID vs. Native ID](#canonical-id-vs-native-id)
- [Units, Tick Sizes, and Contract Multipliers](#units-tick-sizes-and-contract-multipliers)
- [How monte Discovers Instruments](#how-monte-discovers-instruments)
- [Which instruments exist](#which-instruments-exist)
- [Using Instruments in Code](#using-instruments-in-code)

## What Is an Instrument?

"Bitcoin" is an **asset**, not an instrument. The same asset can trade on many
venues, against different currencies, and as different financial contracts —
each with its own order book, price, liquidity, and rules:

- `BINANCE.BTCUSDT` — spot Bitcoin priced in Tether (`USDT`) on Binance.
- `COINBASE.BTCUSD` — spot Bitcoin priced in US dollars (`USD`) on Coinbase.
- `BINANCE.BTCUSDTP` — Bitcoin perpetual futures on Binance.

Those are **three distinct instruments** with three separate
[Feeds](../concepts/market-data.md), even though their prices move closely
together.

### Base asset vs. quote asset

Every instrument trades one asset (**base**) priced in another (**quote**).
Take `KURU2.MONUSDC`:

- **Base asset (`MON`):** the thing you are buying or selling.
- **Quote asset (`USDC`):** the currency the price is expressed in.

If the price is **`0.025`**, then `1 MON = 0.025 USDC`:

- Buying `1,000` units increases your position by **`+1,000 MON`** and spends
  **`25 USDC`** (`1,000 × 0.025`, called the **quote notional**).
- Selling `1,000` units decreases your position by **`-1,000 MON`** and
  receives **`25 USDC`**.

Across all of `monte`, **order sizes and positions are always in base units**,
while **prices, quote notional (`price × quantity`), and PnL are always in
quote units**.

## Product Types in monte

Different venues list different kinds of markets. Here is what you will see in
practice:

| Product type | Plain-English meaning | Naming pattern | Real examples |
| --- | --- | --- | --- |
| **Spot** | Direct exchange of actual tokens or assets. To sell spot, your account must hold the base asset. | `VENUE.<BASE><QUOTE>` | `BINANCE.BTCUSDT`, `COINBASE.MONUSD`, `KURU2.MONUSDC` |
| **Perpetual ("perp")** | A margin-backed derivative with no expiry date that tracks an asset's price. Lets you go long or short easily using collateral. | Symbol ends in **`P`** | `BINANCE.BTCUSDTP`, `HYPERLIQUID.BTCUSDCP`, `OKX.XAUUSDTP` |
| **AMM pool** | An on-chain Automated Market Maker (no resting orders; liquidity sits on a price curve). `monte` turns the curve into price levels. | `VENUE.<chain_id>.<BASE><QUOTE>_<fee_or_tick>` (CLMM) · `PENDLE.<chain_id>.<PT\|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>` | `UNIV4.143.MONUSDC_500`, `UNIV3.143.WETHUSDC_500`, `SLIPSTREAM.8453.ETHUSDC_100`, [`PENDLE.143.PT_SUSDE_28JAN2027_9BF15C`](../venues/market-data/pendle.md#instruments) |
| **Yield-token limit book** | Off-chain limit orders on Pendle Principal Tokens (`PT`) and Yield Tokens (`YT`), quoted in the market's `accountingAsset` in `(0, 1)`. | `PENDLELOB.<chain_id>.<PT\|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>` | [`PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C`](../venues/market-data/pendle-lob.md#instruments), `PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C` |
| **US equities (via Databento)** | Stock market feeds. One stock recorded under multiple feeds/schemas is multiple instruments. | `DB.EQUSM.<TICKER>` (composite) or `<MIC>.<SCHEMA>.<TICKER>` | `DB.EQUSM.SPY`, `XNAS.DBMBP10.SPY`, `XNAS.DBMBO.SPY` |
| **Prediction market** | Binary outcome shares priced between `$0.00` and `$1.00` (representing implied probability). | `POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>` · `HYPERLIQUID.OUTCOME.<ID>_<SIDE>` | `POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172`, `HYPERLIQUID.OUTCOME.71338_YES`, `HYPERLIQUID.OUTCOME.67562_LONG`, `HYPERLIQUID.OUTCOME.70373_NOP` |
| **Aggregated price feed** | Reference-only oracle prices (no order sizes; used as Signal inputs, cannot be traded directly). | `PYTH.<ASSET_CLASS>.<SYMBOL>` | `PYTH.METAL.XAUUSD`, `PYTH.FX.EURUSD` |

## Canonical IDs

Every instrument ID has the form **`VENUE.SYMBOL`**, produced by the venue's
naming rule in `crates/venues/src/` (see
[Market Definitions](../architecture/market-definitions.md#naming)).

| Instrument ID | Venue | Symbol | What the parts mean |
| --- | --- | --- | --- |
| `KURU2.MONUSDC` | `KURU2` | `MONUSDC` | Spot `MON/USDC` on Kuru v2 |
| `BINANCE.BTCUSDTP` | `BINANCE` | `BTCUSDTP` | Perpetual `BTC/USDT` on Binance (`P` = perpetual) |
| `HYPERLIQUID.XYZ.TSLAUSDCP` | `HYPERLIQUID` | `XYZ.TSLAUSDCP` | Builder-dex (`XYZ`) perpetual on Hyperliquid |
| `HYPERLIQUID.OUTCOME.71338_YES` | `HYPERLIQUID` | `OUTCOME.71338_YES` | HIP-4 outcome `71338`, side `0` (`YES`) on Hyperliquid (native ID `#713380`, where `encoding = 10 * outcome + side`) |
| `XNAS.DBMBP10.SPY` | `XNAS` | `DBMBP10.SPY` | NASDAQ (`XNAS`) 10-level Databento book for `SPY` |
| `UNIV4.143.MONUSDC_500` | `UNIV4` | `143.MONUSDC_500` | Uniswap v4 pool on chain `143` (Monad), `500` pips (`0.05%`) fee |
| `PYTH.METAL.XAUUSD` | `PYTH` | `METAL.XAUUSD` | Pyth Pro metals feed for gold (`XAU/USD`) |

Rules to remember when handling instrument IDs in code:

- **Always split on the first dot only:** the **symbol** is everything after
  the first dot (`instrument.split(".", 1)` in Python, `split_once('.')` in
  Rust). A dot inside a symbol separates a **namespace** (such as a Hyperliquid
  builder dex, Hyperliquid's `OUTCOME` namespace, a Databento schema, a chain
  ID, or a Pyth asset class). Never take only the last segment — `TSLAUSDCP` or
  `SPY` alone can refer to a different market.
- **Perpetual suffix `P`:** perpetual symbols normally end in `P` (`BINANCE.BTCUSDT`
  is spot; `BINANCE.BTCUSDTP` is perpetual). The `P` is part of the symbol.
  `PENDLE.`, `PENDLELOB.`, and `POLYMARKET.` instruments, and Hyperliquid HIP-4
  outcomes under the `OUTCOME.` namespace, are never perpetuals even when a
  symbol or side label ends in `P` (for example, `HYPERLIQUID.OUTCOME.70373_NOP`).
- **Never use venue display names or legacy aliases:** always write canonical
  IDs in Signals, Strategies, and CLI flags — not `BTC/USD`, `BTC-USDT-SWAP`,
  or the retired `KURU` alias.

## Canonical ID vs. Native ID

Every trading venue names markets differently in its own API or smart
contracts: Coinbase uses dashes (`MON-USD`), OKX appends `-SWAP`
(`BTC-USDT-SWAP`), Binance requires a separate `category` field to distinguish
spot from perpetuals, and on-chain venues identify markets by contract address
or integer ID.

`monte` keeps those two concepts strictly separate:

| Venue | Native ID (in recorder config) | Canonical Instrument ID (everywhere else) |
| --- | --- | --- |
| KURU2 | `{"market_address": "0x..."}` | `KURU2.MONUSDC` |
| Binance | `{"category": "perp", "symbol": "BTCUSDT"}` | `BINANCE.BTCUSDTP` |
| Coinbase | `{"product_id": "MON-USD"}` | `COINBASE.MONUSD` |
| Hyperliquid (perp) | `{"coin": "xyz:TSLA"}` | `HYPERLIQUID.XYZ.TSLAUSDCP` |
| Hyperliquid (HIP-4) | `{"coin": "#713380"}` | `HYPERLIQUID.OUTCOME.71338_YES` |
| OKX | `{"inst_id": "BTC-USDT-SWAP"}` | `OKX.BTCUSDTP` |
| Databento | `{"raw_symbol": "SPY"}` (+ dataset/schema) | `XNAS.DBMBP10.SPY` |
| Pyth Pro | `{"pyth_lazer_id": 346}` | `PYTH.METAL.XAUUSD` |

- **Recorders take native IDs** because they subscribe directly to the venue's
  API or chain contracts.
- **Code maps native ID → canonical ID** deterministically using the venue's
  resolver in `crates/venues/src/`, so every machine sharing an archive agrees
  on names.
- **Everything downstream** (Signals, Actors, Strategies, `feed_replay`,
  simulations, LiveViewer, Data Dashboard) uses only the canonical
  `VENUE.SYMBOL` ID.

## Units, Tick Sizes, and Contract Multipliers

Two practical venue quirks that surprise engineers new to trading:

### 1. Discrete prices and sizes (ticks and lots)

Venues do not accept arbitrary floating-point orders like `0.123456789` units
at `$1.00000003`. Each instrument enforces:

- **Tick size:** the minimum price increment (for example, `$0.0001`).
- **Size grid (lot size):** the minimum quantity step.
- **Minimum order quantity & minimum quote notional:** orders too small are
  rejected by the venue (for example, a `$10` minimum notional).

Live trading reads these rules from the venue at startup, and recorders embed
price and size units (plus order limits where reported) in each segment's
`market_definition` header so strategy simulations enforce the same rules.

### 2. Base units vs. contract-sized venues

Most venues (`BASE_UNIT_VENUES`) report book sizes and trades directly in **base
units** — a size of `2.5` on `BINANCE.BTCUSDTP` means `2.5 BTC`.

Three derivatives venues (`CONTRACT_SIZED_VENUES`) instead report perpetual
sizes in **contracts**, where one contract represents a fixed fraction or
multiple of the base asset:

- **Gate** USDT perpetuals (`quanto_multiplier`)
- **KuCoin** linear perpetuals (`unitSize`)
- **OKX** swaps (`ctVal`) — for example, `OKX.XAUUSDTP` has
  `quantity_multiplier = 0.001`, so `10` contracts on OKX's wire format equals
  `0.01 XAU`.

`monte` converts contract quantities into base units automatically during both
replay and live consumption using
`crates/market_data/config/instrument-metadata.json`. That way every Signal and
Strategy always operates in base units across every venue.

When adding a new contract-sized instrument, add its entry to
`instrument-metadata.json` (recorders refuse to start without it), and never
delete entries for delisted instruments so historical archives remain readable.
See [Instrument metadata](instrument-metadata.md) for the full rules and API
verification script.

## How monte Discovers Instruments

New markets launch on venues every day. Rather than maintaining a giant
checked-in `instruments.json` registry that constantly goes stale, `monte`
makes every recorded archive file **self-describing**:

```mermaid
flowchart LR
    Host["Host services config (native IDs)"] --> Rec["Recorder startup"]
    Rec -->|"Queries venue API / contract"| Def["MarketDefinition (canonical ID + units + limits)"]
    Def -->|"Embedded in Avro header"| Seg[("Avro Segments")]
    Seg --> Replay["Replay & Catalog (no repo commit needed)"]
```

1. A host lists **native IDs** in its recorder configuration.
2. At startup, the recorder looks each market up on the venue, computes its
   canonical `VENUE.SYMBOL` ID, and builds a `MarketDefinition` (native ID,
   spot/perp kind, base/quote, precision, and order limits).
3. The recorder writes that JSON `market_definition` into the header of **every
   Avro segment** it produces.
4. Replay and the catalog read the `market_definition` directly from the
   segments, so any newly recorded instrument can be indexed and replayed
   immediately with no code change.

Full contract and legacy sidecar fallback:
[Market Definitions](../architecture/market-definitions.md).

### Validating asset symbols

The shared ERC-20 `symbol()` decoder and the venue resolvers that use
`symbol_part` check the original spelling before deriving an instrument ID.
They accept 1–64 UTF-8 bytes of ASCII letters, digits and `₮`, with periods,
hyphens, underscores and spaces allowed internally. This preserves spellings
such as `USD₮0`, `PT-sUSDE-28JAN2027` and `BRK B`. A required symbol that fails
validation stops market resolution. Existing archive headers are unchanged.

Venues that require uppercase ASCII letters and digits keep that stricter
rule. Tardis applies the same length limits as live recording. For example,
OKX counts the full symbol including the perpetual suffix, while Coinbase
checks the base and quote separately.

A valid symbol does not authenticate a token. Check the chain ID and contract
address when identifying an asset. Keep escaping labels for their output
context, including when displaying historical data.

## Which instruments exist

Because no master list of instruments is checked in and no venue config defines
one, where you look depends on what you want to inspect:

- **Recorded archives (production / research):** the
  [Data Dashboard](../operations/dashboard.md) and the Postgres segment index
  (`market_data_segments`, one row per segment with its `instrument_id`). Every
  instrument any installation has recorded and registered is listed there.
- **Bundled local test data:** explore `tests/fixtures/market_data/` for
  checked-in segments you can replay locally right away (such as
  `KURU2.MONUSDC`, `COINBASE.MONUSD`, `BINANCE.MONUSDTP`).
- **What a host is recording right now:** each recorder unit's recorded
  instruments file (`MARKET_DATA_RECORDED_INSTRUMENTS`, generated from
  `instruments` in the host's production services config). It lists native IDs;
  the recorder resolves each into its canonical ID at startup.
- **What one market directory on disk holds:** its segments'
  `market_definition` Avro header — or, for older segments recorded before
  headers carried definitions, its `legacy-market.json` sidecar beside them.

**Retired venue note:** `KURU1` (the original Kuru spot protocol on Monad,
archived on disk under `KURU`) is retired. Nothing trades or records it, and
its instruments exist only in archived segments; new strategies and code target
`KURU2`.

## Using Instruments in Code

Once you know an instrument's canonical ID, you pass it directly to Signals and
Actors in Python:

```python
from monte.signals import Midpoint
from monte.strategy import Quoter

# Reference price from Coinbase spot MON/USD
fair_value = Midpoint("COINBASE.MONUSD")

# Market-making Actor quoting MON/USDC on KURU2
quoter = Quoter(
    instrument="KURU2.MONUSDC",
    valuation=fair_value,
    quantity=1_000,         # 1,000 MON (base units)
    baseline_edge_bps=5,    # quote 5 bps around fair_value
    iterations_widen=20,
    iterations_max=50,
    prop_skew_entry=0.2,
    prop_skew_exit=0.1,
    prop_maintain=0.1,
)
```

**Next steps:**

- [Market Data](../concepts/market-data.md) — how order books, trades, clocks,
  and feed validity work for each instrument.
- [Instrument metadata](instrument-metadata.md) — contract quantity
  multipliers and how to check or update them.
- [Market Definitions](../architecture/market-definitions.md) — how recorders
  resolve native IDs and embed definitions in Avro segments.
- [Market Data by Venue](../venues/market-data/README.md) — every supported
  venue and its exact naming rules.
