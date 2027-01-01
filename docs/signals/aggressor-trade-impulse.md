# AggressorTradeImpulse

Running-mode [impulse](../concepts/signals.md#impulses) Signal that reconstructs
multi-print aggressor trades by subscribing directly to raw
[`MarketDataUpdate`](../architecture/market-update-types.md)s.

- **Subscription:** direct `MarketDataUpdate`s for `instrument` (runs
  before `Feed` applies the update)
- **Impulse:** yes (published output resets during after-packet cleanup while
  the internal open-aggressor accumulator persists across packets for
  multi-packet sweeps)

## Why This Exists

When a single aggressive market order sweeps through multiple resting orders—often
across several price levels or even multiple network packets—venues emit one
trade print per resting fill. Looking at prints one by one understates the size
of the sweep, while buffering until the sweep ends would introduce unacceptable
lookahead or latency in live trading. `AggressorTradeImpulse` solves this in
real-time streaming by maintaining running cumulative totals per sweep and
tagging every print with a stable `aggressor_key` so downstream consumers can
react immediately and still group prints from the same taker order together.

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `instrument` | `str` | required | Canonical instrument ID |
| `attr` | `str` | required | `"count"`, `"quantity"`, `"signed_quantity"`, `"average_price"`, `"notional"`, `"buy_notional"`, `"sell_notional"`, `"min_price"`, `"max_price"`, `"side"`, or `"aggressor_key"` |

The aggregate attributes (`count`, `quantity`, `signed_quantity`,
`average_price`, `notional`, `buy_notional`, `sell_notional`, `min_price`,
`max_price`) match
[`TradePacketAccumulatorImpulse`](trade-packet-accumulator-impulse.md), except
totals accumulate across all prints of the current aggressor sweep rather than
resetting at each packet boundary. Two additional attributes identify the sweep:

- `side`: taker direction (`+1.0` for buyer-initiated trades lifting the ask,
  `-1.0` for seller-initiated trades hitting the bid).
- `aggressor_key`: 16-character lowercase hex string (`SignalValue::Text`)
  hashing the venue grouping key below, tying every running print of the same
  sweep together without 64-bit integer overflow or float64 precision loss.

## Aggressor Grouping Key By Venue

Where a venue exposes a native taker order ID or on-chain transaction hash,
`AggressorTradeImpulse` groups prints using that exact identifier; on venues
that do not, it falls back to grouping consecutive prints that share
`(venue_timestamp_ns, side)`:

- **Coinbase**: `(taker_order_id, side)` (fallback: `(venue_timestamp_ns, side)`)
- **BULK**: `(venue_timestamp_ns, taker, side)` (BULK's public trade stream omits
  trade IDs; grouping by taker account and millisecond keeps fills from
  different takers in the same millisecond separate)
- **Gum** groups consecutive fills by transaction signature, aggressor account
  (buyer for a buy, seller for a sell) and side. Several transactions can
  share the same whole-second chain timestamp.
- **Hyperliquid**: `(tx_hash, taker_user, side)` when `tx_hash` is non-zero
  (fallback: `(venue_timestamp_ns, side)`)
- **Lighter**: `(taker_order_id, side)` (fallback: `(tx_hash, side)` using the
  40-byte Poseidon2 hash, then `(venue_timestamp_ns, side)`)
- **On-chain venues with taker identity (`Kuru`, `KURU2`, and `AftermathPerps`
  across both `TradeOrder` and `PublicTrade` unheld trades)**:
  `(transaction_hash, taker, side)` or `(block_number, transaction_index, taker, side)`
  (fallback: `(venue_timestamp_ns, taker, side)`)
- **On-chain `TradeOrder` venues without taker identity (`Crystal`)**:
  `(transaction_hash, side)` or `(block_number, transaction_index, side)`
  (fallback: `(venue_timestamp_ns, side)`)
- **Binance, Bybit, OKX, Gate, Bitget, Upbit, and other venues**:
  `(venue_timestamp_ns, side)` (falling back to packet/receive `timestamp_ns`
  when `venue_timestamp_ns` is not populated)

## Behavior And Validity

- `count`, `quantity`, `signed_quantity`, `notional`, `buy_notional`, and
  `sell_notional` start valid at `0.0` and reset their published value to `0.0`
  in `on_after_packet`.
- `average_price`, `min_price`, `max_price`, `side`, and `aggressor_key` start
  invalid and reset to invalid in `on_after_packet`.
- On each finite trade print:
  - If `(aggressor_key, side)` matches the open aggressor, accumulates the trade
    into the running totals (including across packet boundaries).
  - Otherwise, resets the running totals to the new trade.
- Marks the Signal dirty on every trade print so `ImpulseSampler` captures every
  step. When sampling multiple sibling `AggressorTradeImpulse` attributes
  together (e.g. `notional` and `aggressor_key`), `signal_sampling` updates all
  subscribed Signals before writing the sampled row, so `aggressor_key` ties
  running rows from the same aggressor together cleanly.

## Python Usage

```python
from monte.signal_sampling import ImpulseSampler
from monte.signals import AggressorTradeImpulse

agg_notional = AggressorTradeImpulse("COINBASE.MONUSD", attr="notional")
agg_key = AggressorTradeImpulse("COINBASE.MONUSD", attr="aggressor_key")
agg_fills = AggressorTradeImpulse("COINBASE.MONUSD", attr="count")

sampler = ImpulseSampler(agg_notional)
```

## Related Signals

- [`TradePacketAccumulatorImpulse`](trade-packet-accumulator-impulse.md):
  aggregates trades within a single market-data packet.
- [`TradeAttrImpulse`](trade-attr-impulse.md): emits each individual trade
  separately.
