# Instrument metadata

The per-instrument quantity multipliers in
`crates/market_data/config/instrument-metadata.json`: what they mean, the
current values, and how to check and change them.

Most venues report order and trade quantities directly in the instrument's base
asset — for example, a size of `1` on a BTC market means `1 BTC`. Some
derivatives venues instead size perpetuals in fixed-size **contracts**, where
each contract represents a constant fraction or multiple of the base asset (for
example, on `OKX.XAUUSDTP`, `1` contract equals `0.001 XAU`).
`quantity_multiplier` converts those raw contract counts into uniform base
units so that Signals, cross-venue models, and position limits see consistent
quantities across every venue without hardcoding venue quirks.

```json
{
  "schema_version": 1,
  "instruments": {
    "OKX.XAUUSDTP": { "quantity_multiplier": 0.001 }
  }
}
```

## Rules

- The catalog lists only instruments that need an entry: every instrument
  that can size in contracts, and any other whose multiplier is not 1. One
  entry per instrument ID (`VENUE.SYMBOL`); keep delisted instruments so
  their archives still replay.
- Every venue is in one of two lists in `instrument_metadata.rs`, and a venue
  in neither is an error, so a new venue has to choose:
  - `BASE_UNIT_VENUES`: quantities are always base units, so the multiplier
    is 1 without an entry. Hyperliquid, Binance spot and USD-M perpetuals,
    Bybit spot and linear perpetuals, CDC spot and perpetuals, Coinbase,
    Kraken, Lighter, Polymarket, Upbit, HelloTrade, Databento, Pyth, Kuru, KURU2, Crystal,
    PENDLE, PENDLELOB, SLIPSTREAM, UNIV3, and UNIV4; each resolver refuses the markets that would size
    otherwise.
  - `CONTRACT_SIZED_VENUES`: instruments that can size in contracts, each of
    which needs an entry. Gate USDT perpetuals, KuCoin linear perpetuals, and
    OKX swaps (all three naming rules end a perpetual's symbol, and only a
    perpetual's, with `P`; spot sizes in the base).
- A contract-sized instrument without an entry fails in replay and in live
  consumption alike: a strategy reading it off the live stream drops every
  envelope as unparseable, and the feed never becomes valid. Replay reads
  only this catalog, never a segment's `market_definition`, so the two
  always scale alike.
- Recorders refuse to start rather than publish what consumers cannot scale:
  the Gate recorder on a perpetual whose `quanto_multiplier`, the KuCoin
  recorder on a perpetual whose `unitSize`, and the OKX recorder on a swap
  whose `ctVal` has no entry or differs from it. The error says which entry to
  add or fix.
- Nonpositive multipliers fail explicitly.
- One value applies to all history. A contract change would need an
  effective-dated schema and a book-state conversion at the boundary; neither
  is implemented.
- `quantity_multiplier` converts the adapter's **decoded venue quantity** into
  underlying units. Apply it after integer/decimal decoding, not to the wire
  integer. Prices are unchanged, so quote notional is
  `decoded_quantity * quantity_multiplier * price`.
- Wire encodings (such as `size_precision` or `size_decimals`)
  stay in their venues' market definitions; this factor does not replace
  them.

## Catalog values

The catalog lists every contract-sized perpetual the three venues list, not
only the ones recorded today, so a recorder can start on any of them without
a code change. All three lists were taken from the venues' APIs on 2026-12-07:

- **Gate:** every USDT-settled linear (`type == "direct"`) perpetual on
  [Gate's public futures contracts API](https://api.gateio.ws/api/v4/futures/usdt/contracts),
  at its `quanto_multiplier`: 1,033 contracts. The 5 contracts whose names
  are not uppercase ASCII letters and digits (such as `牛逼_USDT`) are left
  out, because the naming rule refuses them.
- **KuCoin:** every linear (`contractType == "0"`, `isInverse == false`,
  `settlementCurrency == quoteCurrency`) perpetual on
  [KuCoin's UTA futures instrument API](https://api.kucoin.com/api/ua/v1/market/instrument?tradeType=FUTURES),
  at its `unitSize`: 729 contracts (USDT- and USDC-settled).
- **OKX:** every live linear swap with a `ctMult` of 1 on
  [OKX's public instruments API](https://www.okx.com/api/v5/public/instruments?instType=SWAP),
  at its `ctVal`: 544 swaps, all USDT-settled.

A contract listed after that date needs its entry added before it can be
recorded. Run the checker below to find entries whose contract has changed.

These are **linear** perpetuals: margin and PnL are settled in the quote
currency (such as USDT), and each contract represents a fixed amount of the
base asset, so converting contracts to base units is a constant multiplier. By
contrast, an **inverse** perpetual settles in the base asset with a fixed quote
face value per contract (for example, `$100` of BTC per contract), so its base
size varies as `1 / price` and cannot be represented by a constant multiplier.

## Check values

The checker compares each catalog entry with its venue's API. It does not
edit the catalog, and reads no market-data config.

```sh
PYTHONPATH=src python3 scripts/market_data/check_instrument_metadata.py --exchanges OKX
```

- Omit `--exchanges` to check every entry.
- Gate: the USDT-settled linear (`type == "direct"`) perpetual the naming
  rule names and its `quanto_multiplier`.
- KuCoin: the linear (`contractType == "0"`, `isInverse == false`) perpetual
  the naming rule names and its `unitSize`.
- OKX: the swap the naming rule names, its `ctVal`, linear `ctType`, and
  `ctMult` of 1.
- `OK`: the API agrees with the catalog.
- `FIXED`: a fixed unit convention was used without an API check.
  `--require-api` rejects these.
- `CHANGED`: the observed multiplier differs.
- `ERROR`: the check could not complete, or the venue has no checker.

## Application

- Replay and live NATS consumers apply the same conversion to snapshots,
  level deltas, order quantities, and trades. Venue-specific decoded quantity
  fields and notionals are converted too; raw fields, prices, and identifiers
  are kept.
- Segments (Avro) and NATS publisher envelopes keep decoded venue units, so
  existing archives work without rewriting and nothing is converted twice.
- Replay resolves the multiplier once per instrument load; a multiplier of 1
  passes packets through untouched.
- The catalog is embedded in the binaries: rebuild to pick up edits, or set
  `INSTRUMENT_METADATA_PATH` to a full replacement JSON file before starting a
  process. It is loaded once per process, so changing an override needs a
  restart. No API access is needed during replay or live consumption.

## Recompute derived data

When a multiplier changes:

- Recompute statistics that used the old value: volume, buy/sell notionals,
  and notional-depth spreads. Trade counts and prices do not change. Stats
  already in a deployed database are not updated automatically.
- Refit valuation configs with absolute size or notional thresholds on OKX
  swaps (for example `scripts/research/kuru_xaut0usdc/`).
