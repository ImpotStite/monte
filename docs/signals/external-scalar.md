# ExternalScalar

Exposes a keyed numeric scalar published on an instrument's market-data feed.
For end-to-end publishing, archiving, and replay instructions, see the
[External Feeds & Archiving Guide](../operations/external-feeds.md).

- **Feed subscription:** scalar updates for `instrument`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `instrument` | `str` | required | Canonical instrument ID (for example, `EXT_MODEL.MONUSDC` or an existing venue instrument) |
| `key` | `str` | required | Non-empty scalar key name |

## Behavior And Validity

- Subscribes to scalar updates (`ScalarUpdate`) for `instrument` and tracks the
  latest value stored under `key`. Updates for other keys on the same
  instrument do not change this Signal's output.
- Emits a numeric value (`Number`) when the feed holds a finite value for
  `key`.
- Works both on scalar-only feeds (instruments that publish no order book) and
  on feeds that publish book updates, trades, and scalar updates together.
- Starts invalid until the first valid `ScalarUpdate` for `key` arrives.
- **Invalid when:**
  - no finite update for `key` has arrived yet; or
  - a `ScalarUpdate` for `key` carries no value (`null` / omitted `value`) or a
    non-finite floating-point value.
- **Feed health and seeding:**
  - Feed-level staleness and sequence-gap holds in live mode are enforced
    uniformly through `MarketDataEngine::feed_is_valid` (matching [`Midpoint`](midpoint.md)
    and other book/trade Signals), holding Actors and cancelling open orders
    while any configured feed is invalid.
  - A scalar-only feed (with only scalar subscribers and no Actor reading its
    order book) seeds only once at least one finite `ScalarUpdate` arrives; a
    leading `null` invalidation does not seed the feed. Feeds with book or
    trade subscribers, or traded by an Actor, still wait for their order book
    to seed.
- Standard downstream Signals ([`Expression`](expression.md), [`EMA`](ema.md),
  [`LinearCombination`](linear-combination.md), [`Cond`](cond.md)) observe its
  validity automatically.

## Python Usage

```python
from monte.signals import Cond, Expression, ExternalScalar, Invalid, Midpoint

fair = ExternalScalar("EXT_MODEL.MONUSDC", key="fair_value")
confidence = ExternalScalar("EXT_MODEL.MONUSDC", key="confidence")
mid = Midpoint("KURU2.MONUSDC")

edge = fair - mid
gated_fair = Cond(Expression("s0 >= 0.5", [confidence]), fair, Invalid())
```

## Publishing And Archiving

External publishers can publish `Scalar` updates on NATS using the standard
live envelope format (see the
[External Feeds & Archiving Guide](../operations/external-feeds.md) and
[Live deployment design](../architecture/live-deployment-design.md#envelope)),
archive them to `MARKET_DATA_ROOT/external/` with `envelope_archiver`, and
replay them identically in `signal_sampling`, `strategy_simulation`, and
`feed_replay`.

Example `Scalar` wire envelope published to `md.ext_model.monusdc.default`
(set `"value": null` or omit `"value"` to explicitly invalidate a key):

```json
{
  "schema_version": 1,
  "feed_id": "EXT_MODEL.MONUSDC.default",
  "exchange": "EXT_MODEL",
  "instrument": "MONUSDC",
  "channel": "default",
  "publisher_sequence": 0,
  "publisher_session_id": "alpha-model-01",
  "packet_type": "Data",
  "event_ts_ns": 1795467540500000000,
  "received_ts_ns": 1795467540500120000,
  "updates": [
    { "type": "Scalar", "key": "fair_value", "value": 0.02512 },
    { "type": "Scalar", "key": "confidence", "value": null }
  ]
}
```

When replaying an instrument archived under `MARKET_DATA_ROOT/external/` on a
built-in venue prefix (for example, `BINANCE.BTCUSDT` on channel `bbo`) or on
one of multiple external channels, select the archive explicitly in
`feed_settings`:

```json
{
  "feed_settings": {
    "BINANCE.BTCUSDT": {
      "archive_source": "external",
      "archive_channel": "bbo"
    }
  }
}
```

Setting `archive_channel` implies `archive_source: "external"` when
`archive_source` is omitted; `archive_source: "native"` forces built-in venue
replay and cannot be combined with `archive_channel`.

## Related Signals

- [`BlockchainAttr`](blockchain-attr.md): exposes on-chain metadata carried by a
  feed.
- [`MarketDataCounter`](market-data-counter.md): counts packets or updates for
  an instrument.
- [`Cond`](cond.md): gates a Signal on validity or regime conditions.
- [`Expression`](expression.md): combines `ExternalScalar` with book or trade
  Signals.
