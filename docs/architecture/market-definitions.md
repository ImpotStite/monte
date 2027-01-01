# Market Definitions

- **No market is configured in the repository.** A host lists native IDs in
  each recorder's recorded instruments file; the recorder looks each one up on
  the venue at startup and refuses one the venue does not list.
- **Code names every market,** by a naming rule checked in with the venue's
  resolver, so every installation sharing a bucket agrees on names. A rule
  must reproduce every name already recorded, pinned by a test.
- **Every segment carries its market definition** in its Avro header
  (`market_definition`), so replay and the catalog read a market from its
  segments alone, without a commit.
- **Older segments are named by a `legacy-market.json` sidecar** beside them,
  the only place those facts live. Readers check the header, then the sidecar,
  never a config. Do not add a sidecar by hand.
- **Quantities scale by `instrument-metadata.json` alone,** never by the
  definition. Gate USDT perpetuals, KuCoin linear perpetuals, and OKX swaps
  need an entry there; without one, replay and live consumption fail and their
  recorders refuse to start.

The reference implementation is Hyperliquid. Adding a venue:
[adding a market data source](../../skills/adding-a-market-data-source/SKILL.md).
Recorder contract: [Recording](recording.md). Multipliers:
[Instrument Metadata](../reference/instrument-metadata.md).

## Contents

- [The contract](#the-contract)
- [Naming](#naming)
- [Where each piece lives](#where-each-piece-lives)
- [Older segments: sidecars](#older-segments-sidecars)
- [Quantity units](#quantity-units)
- [Adding a venue](#adding-a-venue)

## The contract

1. **The host lists native IDs.** Each recorder unit's recorded instruments
   file (`MARKET_DATA_RECORDED_INSTRUMENTS`, from `instruments` in the
   production services config) lists markets in the venue's own terms:
   `{"coin": "xyz:ANT"}` on Hyperliquid, a market address on chain. Never an
   instrument ID, and never precisions or decimals.
2. **The recorder resolves a definition.** At startup, and whenever the file
   changes, it looks each market up on the venue (an info API, a contract
   call) and refuses to start on one the venue does not list.
3. **Code names it.** The instrument ID comes from a naming rule checked in
   with the venue's resolver, so every installation sharing a bucket agrees
   on names. A host never configures one.
4. **Every segment carries it.** The recorder writes the definition as JSON
   into each segment's Avro header under `market_definition`. It is repeated
   in every segment on purpose: each segment reads on its own, and a change
   such as a new tick size is recorded where it happened.
5. **Readers use the segment.** Replay finds an instrument's market
   directory from those headers (`replay::recorded_markets`), and the segment
   catalog names a market directory's segments from them
   (`catalog.header_instrument`), so a market any installation recorded
   replays and registers without a commit. A market directory holds one
   market's segments for one stream, such as `crystal/incremental/0x.../`.

Every definition has `schema_version` and `instrument` (the full instrument
ID). The rest is the venue's, with `deny_unknown_fields`, and at least what
reading the recording needs: the native ID, kind (spot or perp), base (the
traded asset) and quote (the pricing currency), and the venue's price and size
units (such as tick size, the minimum price step). A definition may also carry
the order limits the venue reported, which simulating orders needs: KURU2's
`min_quote_notional` (minimum order value, `price × quantity`, in quote
currency), Kuru's `min_size` and `max_size`, Crystal's `min_size`
and `max_price`, and HelloTrade's `min_quantity`, `max_quantity`,
`quantity_increment`, and `max_order_value`. A simulation sizes reducing
orders (orders that shrink an open position) by a recording's size grid
(minimum quantity step) and minimums (`replay::recorded_size_rules`), as live
trading does by the venue's.
Limits that change while a market trades, such as its status or maximum
leverage, are not recorded: a definition is resolved once, so it would go
stale.

A field added to a definition is optional when read, so older segments still
parse, and is absent from JSON written without it. Because every reader
refuses an unknown field, readers must be running the new code before a
recorder writes it.

## Naming

An instrument ID is `VENUE.SYMBOL`; the symbol is everything after the first
dot. A rule must:

- reproduce every name already recorded, pinned by a test that runs every
  recorded market's native ID through it and checks the instrument ID its
  segments carry (the pairs live inline in the test). Where it cannot,
  rename the market in its sidecars too, so its older segments move with it,
  and say so in the PR: the segment index needs those rows re-registered;
- give two markets the same name never: the resolver refuses a duplicate;
- use only uppercase ASCII letters and digits, plus a dot where a venue has
  namespaces within it (a Hyperliquid builder dex: `HYPERLIQUID.XYZ.TSLAUSDCP`;
  a Databento subscription: `DB.EQUSM.SPY`, `XNAS.DBMBP10.SPY`; a Pyth Pro
  feed keeps its symbol's asset class: `PYTH.METAL.XAUUSD`).

## Where each piece lives

| Piece | Location |
| --- | --- |
| Resolver, definition type, naming rule | `crates/venues/src/<venue>` (shared with order entry) |
| Reading the recorded instruments file | `recorded_instruments::load_recorded` |
| Writing the header | the recorder's writer metadata |
| Replay lookup | `replay::recorded_markets::recorded_market` (header, then sidecar) |
| Catalog lookup | `classify_partition` in `src/monte/market_data/catalog.py` (header, then sidecar) |
| Sidecar reader | `replay::recorded_markets::LegacyMarket`, `src/monte/market_data/legacy_market.py` |
| Deployment shape check | `NATIVE_ID_RECORDERS` in `src/monte/deployment/recorded_instruments.py` |

Hyperliquid is the reference implementation: `crates/venues/src/hyperliquid/mod.rs`
and `crates/market_data/src/hyperliquid.rs`.

Venues that resolve their own markets, and the entry each lists:

| Venue | Entry |
| --- | --- |
| KURU2 | `{"market_address": "0x..."}` |
| HelloTrade | `{"native_id": "BTC"}` |
| Crystal | `{"market_address": "0x..."}` |
| SLIPSTREAM | `{"chain_id": 99901, "pool_address": "0x..."}`; named `SLIPSTREAM.<chain ID>.<BASE><QUOTE>_<tick_spacing>` |
| Arcus | `{"market": "BTC-USD"}` |
| Based (Atlas) | `{"category": "spot" \| "perp", "symbol": "BTCUSDT"}` |
| Binance | `{"category": "spot" \| "perp", "symbol": "BTCUSDT"}` |
| Bitget | `{"category": "spot" \| "perp", "symbol": "BTCUSDT"}` |
| Bullet | `{"symbol": "BTC-USD"}` |
| BULK | `{"symbol": "BTC-USD"}` |
| Bybit | `{"category": "spot" \| "linear", "symbol": "BTCUSDT"}` |
| Coinbase | `{"product_id": "MON-USD"}` |
| CDC | `{"instrument_name": "BTC_USD"}` or `{"instrument_name": "BTCUSD-PERP"}` |
| Extended | `{"market": "BTC-USD"}` (perp) or `{"market": "BTCSPOT-USD"}` (spot) |
| Gate | `{"category": "spot" \| "perp", "symbol": "BTC_USDT"}` |
| Gum Perps | `{"symbol": "BTC"}` |
| Hyperliquid | `{"coin": "xyz:ANT"}` |
| Kraken | `{"pair": "BTC/USD"}` |
| KuCoin | `{"category": "spot", "symbol": "BTC-USDT"}` / `{"category": "perp", "symbol": "XBTUSDTM"}` |
| Lighter | `{"market_index": 91}` |
| OKX | `{"inst_id": "BTC-USDT-SWAP"}` |
| PENDLE | `{"chain_id": 143, "market_address": "0x...", "kind": "both" \| "pt" \| "yt"}`; named `PENDLE.<chain ID>.<PT\|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>` |
| PENDLELOB | `{"chain_id": 143, "market_address": "0x...", "kind": "both" \| "pt" \| "yt", "precision_decimal": 3}`; named `PENDLELOB.<chain ID>.<PT\|YT>_<ASSET>_<DDMMMYYYY>_<ADDR6>` |
| Polymarket | `{"token_id": "<clob_token_id>"}`; named `POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>` |
| QFEX | `{"symbol": "AAPL-USD"}` |
| Kalshi | `{"category": "event", "ticker": "KXBTC-26DEC31-T100000"}` or `{"category": "perp", "ticker": "KXBTCPERP"}` |
| Travix | `{"symbol": "BTC-USDC"}` |
| UNIV3 | `{"chain_id": 143, "pool_address": "0x..."}`; named `UNIV3.<chain ID>.<BASE><QUOTE>_<fee in pips>` (`1 pip = 1e-6`, e.g. `500 = 0.05%`) |
| UNIV4 | `{"chain_id": 143, "pool_id": "0x...", "currency0": "0x...", "currency1": "0x...", "fee": 500, "tick_spacing": 10, "hooks": "0x..."}`: the pool ID and the key it hashes from; named `UNIV4.<chain ID>.<BASE><QUOTE>_<fee in pips>` |
| Upbit | `{"market": "KRW-BTC"}` |
| Databento | `{"raw_symbol": "SPY"}`, within `DATABENTO_DATASET` / `DATABENTO_SCHEMA`; named `DB.EQUSM.<symbol>` for `EQUS.MINI` and `<MIC>.<schema namespace>.<symbol>` (e.g. `XNAS.DBCMBP1.<symbol>`, `XNAS.DBMBP10.<symbol>`, `XNAS.DBMBO.<symbol>`) for single-exchange feeds |
| Pyth Pro | `{"pyth_lazer_id": 346}`; named `PYTH.<dotted symbol>` from Pyth's `/v1/symbols` (`Metal.XAU/USD` is `PYTH.METAL.XAUUSD`) |
| Kuru | `{"market_address": "0x..."}` |

Any entry may also carry a `comment` string naming its market for whoever
reads the file, as in `{"market_address": "0xc9dE…", "comment": "KURU2.MONUSDC"}`.
Recorders and deployment validation ignore it: it is never checked against the
market the recorder resolves, so keep it in step with the ID beside it.

Every venue resolves its own markets: no recorder reads a checked-in config,
and the deployment config refuses an instrument ID as an entry.

The on-chain venues (Kuru, KURU2, Crystal, PENDLE, SLIPSTREAM, UNIV3, UNIV4) resolve from
contract views; UNIV4 first checks each listed pool key hashes to its pool
ID. Their resolvers share `evm::market_definition` in `crates/venues`
(view calls, tokens, name parts), the shared engine writes the header from
`MarketKey::definition`, and `onchain::resolve` decides the block: the latest
when following the chain, `START_BLOCK` for a bounded backfill, or
`END_BLOCK` for a market deployed inside the range.

## Older segments: sidecars

Segments recorded before a venue resolved its own markets have no
`market_definition`. Those markets used to be named by a checked-in config,
`crates/market_data/config/<venue>-market-data.json`. Those configs are
deleted. A one-time migration, since removed, wrote what each config said
about each market directory into a sidecar beside its segments,
`legacy-market.json`. Sidecars are the only place these
legacy market facts live. Do not add a new one by hand: a market recorded
today names itself in its headers.

Every reader looks in this order, and never at a checked-in config:

1. The segment's own header: `market_definition` (the newest segment's, for
   replay, which looks a market directory up by instrument; the segment's
   own, for the catalog).
2. The market directory's sidecar.

With neither, replay reports no market recorded for the instrument, and the
catalog leaves the segment unresolved. Spool ingestion keeps its event
queued. The daily catalog build logs the market directory once and skips its
segments.

A sidecar is JSON, schema version 1, with exactly these fields:

```json
{
  "schema_version": 1,
  "venue": "crystal",
  "instrument": "CRYSTAL.MONUSDC",
  "market": {"address": "0x...", "symbol": "MONUSDC", "price_decimals": 6, "size_decimals": 18},
  "venue_config": {"chain_id": 143, "router_address": "0x..."}
}
```

| Field | Meaning |
| --- | --- |
| `schema_version` | `1`. A reader refuses any other. |
| `venue` | The archive's top-level directory for the venue (`crystal`). |
| `instrument` | The full instrument ID the market's segments are named by. |
| `market` | The market's entry in the retired config, verbatim. For a market directory no config named whose segments carry only the `market_symbol` header some recorders wrote before definitions, `{"market_symbol": ...}`. |
| `venue_config` | The retired config's venue-level keys, verbatim (Crystal's `router_address`); `{}` for most venues. |

It is not a full market definition: the old configs never held tick sizes and
the like, so a sidecar holds only what they did. Replay reads the units it
needs from `market` where the venue needs any (KURU2 and Crystal
precisions); every other venue needs only the market directory's name.

A copy of the archive needs the sidecars too. Prefetch
(`signal_sampling/cloud_prefetch.py`, through `market_data/sync.py`) fetches a
market directory's sidecar with the segments it downloads.

The migration script was removed once it had written every sidecar
(f0422ce0). A local market-data root fetched before the migration has
segments but no sidecars, and prefetch will not fetch them; copy them from
the bucket. A market
directory that spool ingestion or the catalog build reports as unresolved
needs its sidecar written by hand. The uploader copies segments, not
sidecars, so copy a new sidecar to the bucket by hand with
`rclone copy --include '*/legacy-market.json' --ignore-existing`.

## Quantity units

Some derivatives venues report perpetual order and trade sizes in fixed-size
**contracts** rather than base tokens (for example, 1 contract = `0.001` XAU),
so every consumer must multiply raw contract counts by a constant factor to get
base units. Replay and the live stream scale quantities to base units by the
instrument's quantity multiplier, read from `instrument-metadata.json` alone,
never from a segment's definition, so the two always agree. Every venue is in
one of two lists in `instrument_metadata.rs`, and a venue in neither is an
error:

- `BASE_UNIT_VENUES`: quantities are always base units, so instruments need
  no entry. Every venue except Gate, KuCoin, and OKX; each resolver refuses its
  contract-sized kinds of market.
- `CONTRACT_SIZED_VENUES`: Gate USDT perpetuals, KuCoin linear perpetuals, and
  OKX swaps, each of which needs an entry; a missing one is an error in replay
  and live consumption. Their recorders refuse to start without it (and when a
  contract's multiplier differs from its entry). `instrument_metadata_check`
  checks the entries against the venues.

See [instrument metadata](../reference/instrument-metadata.md).

## Adding a venue

Follow the Hyperliquid pattern above, and the
[adding a market data source](../../skills/adding-a-market-data-source/SKILL.md)
skill. Do not check in a market config. Test the resolver against trimmed
real responses, pin every existing name, and run the recorder end to end
against fakes: a segment carries the definition, and the market replays and
catalogs from its segments alone.
