# Instruments

An **instrument** is one specific tradable market (one order book) on one
specific venue.

In `monte`, every instrument has one **instrument ID** of the form
`VENUE.SYMBOL`, such as `BINANCE.BTCUSDT` or `KURU2.MONUSDC`. You use that string
everywhere: in Signals, Actors, Strategies, simulations, and command-line tools.

This page explains how to read an ID, what kinds of instruments there are, what
units their sizes are in, and how to find which ones have been recorded.

## Contents

- [What Is an Instrument?](#what-is-an-instrument)
- [Product Types in monte](#product-types-in-monte)
- [Canonical IDs](#canonical-ids)
- [Canonical ID vs. Native ID](#canonical-id-vs-native-id)
- [Units, Tick Sizes, and Contract Multipliers](#units-tick-sizes-and-contract-multipliers)
- [How monte Discovers Instruments](#how-monte-discovers-instruments)
  - [Validating asset symbols](#validating-asset-symbols)
- [Which instruments exist](#which-instruments-exist)
- [Using Instruments in Code](#using-instruments-in-code)

## What Is an Instrument?

"Bitcoin" is an **asset**, not an instrument. The same asset can trade on many
venues, against different currencies, and as different financial contracts —
each with its own order book, price, liquidity, and rules:

- `BINANCE.BTCUSDT` — spot Bitcoin priced in Tether (`USDT`) on Binance.
- `COINBASE.BTCUSD` — spot Bitcoin priced in US dollars (`USD`) on Coinbase.
- `BINANCE.BTCUSDTP` — Bitcoin perpetual futures on Binance: contracts that track
  Bitcoin's price and never expire.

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

| Product type | What it is | ID pattern | Examples |
| --- | --- | --- | --- |
| **Spot** | Trading the asset itself. To sell, your account must hold it. | `VENUE.<BASE><QUOTE>` | `BINANCE.BTCUSDT`, `COINBASE.MONUSD`, `KURU2.MONUSDC` |
| **Perpetual ("perp")** | A contract that tracks an asset's price and never expires. You post collateral instead of holding the asset, so you can go short as easily as long. | Symbol ends in **`P`** | `BINANCE.BTCUSDTP`, `HYPERLIQUID.BTCUSDCP`, `OKX.XAUUSDTP` |
| **AMM pool** | An Automated Market Maker: an on-chain pool that trades against anyone at prices set by a formula, with no resting orders. `monte` turns the formula into price levels, so a pool looks like an order book. | `VENUE.<chain_id>.<BASE><QUOTE>_<fee_or_tick>` | `UNIV4.143.MONUSDC_500`, `UNIV3.143.WETHUSDC_500`, `SLIPSTREAM.8453.ETHUSDC_100` |
| **Pendle yield token** | Pendle splits an asset that earns interest into a Principal Token (`PT`), worth the asset at a maturity date, and a Yield Token (`YT`), which collects the interest until then. `PENDLE` is Pendle's AMM pools; `PENDLELOB` is its order book, quoted between 0 and 1. | `<VENUE>.<chain_id>.<PT\|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>` | [`PENDLE.143.PT_SUSDE_28JAN2027_9BF15C`](../venues/market-data/pendle.md#instruments), [`PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C`](../venues/market-data/pendle-lob.md#instruments) |
| **US equities (via Databento)** | Prices for US stocks, bought from the data vendor Databento. Market data only. The same stock from two feeds is two instruments. | `DB.EQUSM.<TICKER>` (all exchanges combined) or `<EXCHANGE>.<SCHEMA>.<TICKER>` | `DB.EQUSM.SPY`, `XNAS.DBMBP10.SPY`, `XNAS.DBMBO.SPY` |
| **Prediction market** | A share that pays $1 if an event happens and $0 if not, so its price is roughly the market's probability of it. | `POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>` · `HYPERLIQUID.OUTCOME.<ID>_<SIDE>` · `KALSHI.<TICKER>` | `POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172`, `HYPERLIQUID.OUTCOME.71338_YES` |
| **Aggregated price feed** | A reference price that Pyth combines from many publishers. It has no order sizes and can't be traded; use it as an input to Signals. | `PYTH.<ASSET_CLASS>.<SYMBOL>` | `PYTH.METAL.XAUUSD`, `PYTH.FX.EURUSD` |

## Canonical IDs

Every instrument ID has the form **`VENUE.SYMBOL`**. Each venue has a naming rule
in `crates/venues/src/` that turns the venue's own name for a market into this
form (see [Market Definitions](../architecture/market-definitions.md#naming)).

| Instrument ID | Venue | Symbol | What the parts mean |
| --- | --- | --- | --- |
| `KURU2.MONUSDC` | `KURU2` | `MONUSDC` | Spot `MON/USDC` on Kuru v2 |
| `BINANCE.BTCUSDTP` | `BINANCE` | `BTCUSDTP` | Perpetual `BTC/USDT` on Binance (`P` = perpetual) |
| `HYPERLIQUID.XYZ.TSLAUSDCP` | `HYPERLIQUID` | `XYZ.TSLAUSDCP` | Tesla stock perpetual on `XYZ`, a "builder dex": an exchange run by a third party on Hyperliquid |
| `HYPERLIQUID.OUTCOME.71338_YES` | `HYPERLIQUID` | `OUTCOME.71338_YES` | The `YES` side of prediction market `71338` on Hyperliquid, which calls these HIP-4 outcomes |
| `XNAS.DBMBP10.SPY` | `XNAS` | `DBMBP10.SPY` | The `SPY` fund on NASDAQ (`XNAS`), from Databento's feed of the best 10 price levels |
| `UNIV4.143.MONUSDC_500` | `UNIV4` | `143.MONUSDC_500` | Uniswap v4 pool on blockchain `143` (Monad) with a fee of `500` pips. A pip is a millionth, so this is 0.05% |
| `PYTH.METAL.XAUUSD` | `PYTH` | `METAL.XAUUSD` | Pyth's price for gold (`XAU`) in US dollars |

Rules to remember when handling instrument IDs in code:

- **Always split on the first dot only:** the **symbol** is everything after
  the first dot (`instrument.split(".", 1)` in Python, `split_once('.')` in
  Rust). A symbol can contain dots too, which separate a **namespace** from the
  rest, such as a chain ID or a Databento schema. Never take only the last part:
  `SPY` alone could be any of several markets.
- **A final `P` means perpetual:** `BINANCE.BTCUSDT` is spot and
  `BINANCE.BTCUSDTP` is perpetual. Some instruments are never
  perpetual, whatever their last letter: those of `PENDLE`, `PENDLELOB` and
  `POLYMARKET`, and Hyperliquid's prediction markets, where a side's name can
  end in `P`, as in `HYPERLIQUID.OUTCOME.70373_NOP`.
- **Always write the instrument ID**, not the venue's own name for the market,
  such as `BTC/USD` or `BTC-USDT-SWAP`.

## Canonical ID vs. Native ID

Every trading venue names markets differently in its own API or smart
contracts: Coinbase uses dashes (`MON-USD`), OKX appends `-SWAP`
(`BTC-USDT-SWAP`), Binance requires a separate `category` field to distinguish
spot from perpetuals, and on-chain venues identify markets by contract address
or integer ID.

The venue's own name is the **native ID**. Recorders use it, because they talk to
the venue directly. Everything else uses the instrument ID:

| Venue | Native ID (in recorder config) | Instrument ID (everywhere else) |
| --- | --- | --- |
| KURU2 | `{"market_address": "0x..."}` | `KURU2.MONUSDC` |
| Binance | `{"category": "perp", "symbol": "BTCUSDT"}` | `BINANCE.BTCUSDTP` |
| Coinbase | `{"product_id": "MON-USD"}` | `COINBASE.MONUSD` |
| Hyperliquid (perp) | `{"coin": "xyz:TSLA"}` | `HYPERLIQUID.XYZ.TSLAUSDCP` |
| Hyperliquid (prediction market) | `{"coin": "#713380"}` | `HYPERLIQUID.OUTCOME.71338_YES` |
| OKX | `{"inst_id": "BTC-USDT-SWAP"}` | `OKX.BTCUSDTP` |
| Databento | `{"raw_symbol": "SPY"}` (+ dataset/schema) | `XNAS.DBMBP10.SPY` |
| Pyth Pro | `{"pyth_lazer_id": 346}` | `PYTH.METAL.XAUUSD` |

Code turns a native ID into an instrument ID by a fixed rule, so every machine
gives a market the same name.

## Units, Tick Sizes, and Contract Multipliers

Two rules often surprise engineers new to trading.

### Discrete prices and sizes (ticks and lots)

Venues do not accept arbitrary floating-point orders like `0.123456789` units
at `$1.00000003`. Each instrument enforces:

- **Tick size:** the minimum price increment (for example, `$0.0001`).
- **Size grid (lot size):** the minimum quantity step.
- **Minimum order quantity & minimum quote notional:** orders too small are
  rejected by the venue (for example, a `$10` minimum notional).

Live trading reads these rules from the venue at startup. Recorders save the
price and size steps, and order limits where the venue reports them, with the
data. A simulation applies the recorded size rules, but usually takes its tick size
from its own [config](config-schema.md#fields).

### Base units vs. contract-sized venues

Most venues report sizes in **base units**: a size of `2.5` on `BINANCE.BTCUSDTP`
means 2.5 BTC. Three venues report perpetual sizes in **contracts** instead, each
worth a fixed amount of the base asset: Gate, KuCoin and OKX. On `OKX.XAUUSDTP`
one contract is 0.001 XAU, so `10` contracts are `0.01` XAU.

`monte` converts contracts to base units for you, in replay and live. You only
need to act when recording a new perpetual on one of those venues: it needs an
entry in `instrument-metadata.json`, or its recorder refuses to start. See
[Instrument Metadata](instrument-metadata.md).

## How monte Discovers Instruments

New markets launch every day, so `monte` has no central list of instruments to
keep up to date. Instead, each recorded file, called a **segment**, describes the
market it holds:

```mermaid
flowchart LR
    Host["Host services config (native IDs)"] --> Rec["Recorder startup"]
    Rec -->|"Queries venue API / contract"| Def["MarketDefinition (canonical ID + units + limits)"]
    Def -->|"Embedded in Avro header"| Seg[("Avro Segments")]
    Seg --> Replay["Replay & Catalog (no repo commit needed)"]
```

1. A host lists **native IDs** in its recorder configuration.
2. At startup, the recorder looks each market up on the venue, computes its
   instrument ID, and builds a `MarketDefinition`: its native ID, whether it is
   spot or perpetual, its base and quote assets, its price and size steps, and its
   order limits.
3. The recorder writes that JSON `market_definition` into the header of **every
   Avro segment** it produces.
4. Replay reads the `market_definition` from the segments, so a newly recorded
   instrument usually needs no code change. (Contract-sized perpetuals need the
   [metadata entry](#base-units-vs-contract-sized-venues) above.)

See [Market Definitions](../architecture/market-definitions.md) for the full
rules, and for older segments that don't describe themselves.

### Validating asset symbols

This matters only if you add a venue or a token with an unusual name.

An instrument ID is built from asset names that come from outside, such as an
on-chain token's `symbol()`. Anyone can create a token with any name, so
recorders check each name first and refuse to record a market that fails.

- **By default**, a name is 1 to 64 bytes of ASCII letters, digits and `₮`, with
  periods, hyphens, underscores and spaces allowed inside it. That accepts
  `USD₮0`, `PT-sUSDE-28JAN2027` and `BRK B`.
- **Some venues are stricter** and allow only uppercase ASCII letters and digits.
- **What is measured varies.** OKX counts the whole symbol, including the final
  `P`, while Coinbase checks the base and quote separately. Data imported from
  Tardis, a market data vendor, has the same length limits as live recording.
- **Existing recordings aren't changed or checked again**, so escape names when
  you display them.

A valid name doesn't prove that a token is genuine. Check its chain ID and
contract address.

## Which instruments exist

There is no single list, so where to look depends on what you want to know:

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
- **What one directory of segments holds:** the `market_definition` in any
  segment's header or, for older segments, the `legacy-market.json` file beside
  them.

**Kuru and KURU2:** `KURU1`, the original Kuru protocol on Monad, is retired. Its
recordings are stored under `KURU`. Nothing trades or records it, and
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
    iterations_max=50,      # stop adding to a position at 50 orders' worth
    prop_skew_entry=0.2,
    prop_skew_exit=0.1,
    prop_maintain=0.1,
)
```

The other parameters control how the Quoter reacts to its position and to price
changes; see [Quoter](../concepts/actors/quoter.md#parameters).

**Next steps:**

- [Market Data](../concepts/market-data.md) — how order books, trades, clocks,
  and feed validity work for each instrument.
- [Instrument metadata](instrument-metadata.md) — contract quantity
  multipliers and how to check or update them.
- [Market Definitions](../architecture/market-definitions.md) — how recorders
  resolve native IDs and embed definitions in Avro segments.
- [Market Data by Venue](../venues/market-data/README.md) — every supported
  venue and its exact naming rules.
