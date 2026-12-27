# Instrument Metadata

On most venues, a trade of size `1` on a BTC market means 1 BTC. Gate, KuCoin
and OKX instead size their perpetuals (derivatives with no expiry date) in
**contracts**, each worth a fixed amount of the asset. On `OKX.XAUUSDTP`, a gold
market, one contract is 0.001 ounces (XAU), so a trade of size `10` is only 0.01
ounces.

Monte converts contracts to the asset itself, called **base units**, so that
Signals, order sizes and position limits mean the same thing on every venue. The
conversion factors are in
[`crates/market_data/config/instrument-metadata.json`](../../crates/market_data/config/instrument-metadata.json):

```json
{
  "schema_version": 1,
  "instruments": {
    "OKX.XAUUSDTP": { "quantity_multiplier": 0.001 }
  }
}
```

`base quantity = venue quantity × quantity_multiplier`

Prices don't change, so an order's value in the quote currency is
`venue quantity × quantity_multiplier × price`.

You need this page when a recorder refuses to start because of a missing or
changed entry, or when you add a venue. Otherwise the conversion is automatic.

## Contents

- [Which instruments need an entry](#which-instruments-need-an-entry)
- [Add or fix an entry](#add-or-fix-an-entry)
- [Check values](#check-values)
- [What happens without a correct entry](#what-happens-without-a-correct-entry)
- [Where the conversion happens](#where-the-conversion-happens)
- [Limits](#limits)
- [Where the current values came from](#where-the-current-values-came-from)

## Which instruments need an entry

| Instrument | Entry | Multiplier comes from |
| --- | --- | --- |
| Gate USDT perpetuals | Required | `quanto_multiplier` in Gate's API |
| KuCoin linear perpetuals | Required | `unitSize` in KuCoin's API |
| OKX swaps (its name for perpetuals) | Required | `ctVal` in OKX's API |
| Spot on those three venues | None | Always 1 |
| Every other venue | None, unless its multiplier isn't 1 | 1 |

On those three venues, a symbol ending in `P` is a perpetual.

In code, every venue is in one of two lists in
[`instrument_metadata.rs`](../../crates/market_data/src/instrument_metadata.rs):
`CONTRACT_SIZED_VENUES` for the three above, or `BASE_UNIT_VENUES`. A new venue
must be added to one of them, since a venue in neither is an error. Venues in
`BASE_UNIT_VENUES` refuse to record any market sized another way.

## Add or fix an entry

1. Find the contract's value in the venue's API, or in the recorder's error,
   which names the entry and the value it expects.
2. Add or edit the instrument's line in `instrument-metadata.json`. Use its
   [instrument ID](instruments.md), such as `OKX.XAUUSDTP`. The multiplier must
   be above zero.
3. [Check it](#check-values) against the venue.
4. Rebuild. The file is compiled into the binaries.
5. If you changed an existing value, redo anything computed with the old one:
   - **Volume, order values and spreads measured at a given order value.** Trade
     counts and prices don't change. Stats already in a deployed database aren't
     updated for you.
   - **Fitted models that use an absolute size or order value**, such as a
     Signal that prices a 10,000 USDT order.

Never delete an entry, even for a delisted instrument: its old recordings still
need it to replay.

To try a change without rebuilding, set `INSTRUMENT_METADATA_PATH` to a JSON file
before starting the process. It replaces the whole file, so include every entry
you need. It is read once, so changing it needs a restart.

## Check values

This compares entries with the venues' public APIs. It never edits the file.

```sh
PYTHONPATH=src python3 scripts/market_data/check_instrument_metadata.py --exchanges OKX
```

Leave out `--exchanges` to check all three venues.

| Result | Meaning |
| --- | --- |
| `OK` | The venue's API agrees. |
| `CHANGED` | The venue reports a different multiplier. |
| `ERROR` | The check couldn't finish, or there is no checker for that venue. |
| `FIXED` | The value follows a fixed rule and wasn't checked against an API. `--require-api` makes this an error. |

The command fails if any entry is `CHANGED` or `ERROR`.

## What happens without a correct entry

| Program | Missing entry | Entry differs from the venue |
| --- | --- | --- |
| Recorder | Refuses to start | Refuses to start |
| Replay | Fails | Uses the entry |
| Live Strategy | Drops every message for that instrument, so its feed never becomes valid | Uses the entry |

Replay and live Strategies read only this file. They don't use the
`market_definition` stored with each recording, so both always convert the same
way.

## Where the conversion happens

Recordings and the live stream both keep the venue's own quantities. Each reader
converts them, so old recordings never need rewriting and nothing is converted
twice.

- **Converted:** order book quantities, order quantities, trades, and any value
  computed from them.
- **Not converted:** prices, identifiers, and fields that keep the venue's raw
  message.

The multiplier applies after the venue's number format is decoded. Some venues
send `1.5` as the integer `150` with two decimals, for example. Those decimal
settings (such as `size_decimals`) are separate, and are part of each venue's
[market definition](../architecture/market-definitions.md).

## Limits

- **One value covers all of history.** If a venue changes a contract's size, old
  and new recordings can't both be right. Supporting that would need entries with
  dates, which don't exist yet.
- **Only linear perpetuals work.** A **linear** perpetual pays out in the quote
  currency, such as USDT, and each contract is a fixed amount of the base asset.
  An **inverse** perpetual pays out in the base asset, and each contract is a
  fixed amount of the quote currency, such as $100 of BTC. That is a different
  amount of BTC at every price, so no single multiplier fits.

## Where the current values came from

The file lists every contract-sized perpetual these venues offered on
2026-12-07, not only the ones being recorded, so a recorder can start on any of
them. A contract listed later needs an entry first.

| Venue | Entries | Source |
| --- | --- | --- |
| Gate | 1,033 | Linear (`type == "direct"`) contracts in the [futures contracts API](https://api.gateio.ws/api/v4/futures/usdt/contracts). Five are left out because their names aren't all uppercase ASCII letters and digits, such as `牛逼_USDT`. |
| KuCoin | 729 | Linear (`contractType == "0"`, `isInverse == false`, `settlementCurrency == quoteCurrency`) contracts in the [futures instrument API](https://api.kucoin.com/api/ua/v1/market/instrument?tradeType=FUTURES), settled in USDT or USDC. |
| OKX | 544 | Live linear swaps with a `ctMult` of 1 in the [instruments API](https://www.okx.com/api/v5/public/instruments?instType=SWAP), all settled in USDT. |
