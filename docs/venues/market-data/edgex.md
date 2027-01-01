# EdgeX Market Data

Live-only incremental level book and public trades for EdgeX V2 USDC perpetuals.

| | |
| --- | --- |
| **Products & IDs** | USDC perpetuals, e.g. `EDGEX.BTCUSDCP` for contract `30000001` |
| **Subscribed sources** | `depth.<contractId>.200` and `trades.<contractId>` on one public WebSocket |
| **Book** | Up to 200 levels per side, absolute size updates and local minute images. The Engine caps depth at `max_book_depth_bps` (200 bps by default) |
| **Trades vs. book** | **Trades lead**. The Engine applies trade impact on arrival. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's API docs on 2026-12-27 |
| **Per-event updates** | **No** for depth, which can span multiple versions. **Yes** for trades, with one row per ticket |
| **Same-event correlation** | **Partial**. Maker and taker order IDs link prints involving the same order. No shared ID links a print to a depth change |
| **Venue time ⇒ distinct event** | **No**. Trades can share a millisecond, and depth carries no venue time |
| **Clock** | Replay on `receivedTimestampNs`. Venue-time simulation is supported with partial coverage |
| **Seeding & backfill** | Subscribe snapshot and local minute images. Live-only, no backfill |
| **Simulation & trading** | `Levels` queue model, incremental changes, 0 ms book lead · [EdgeX Order Entry](../order-entry/edgex.md) |
| **Units** | Base quantities, no `instrument-metadata.json` multiplier |
| **Config hot-reload** | Yes for additions, checked every 60 s by default. Restart to remove markets |

::: warning Watch out
- **Historical trades on subscribe.** The recorder skips the initial trade snapshot. Replaying those prints as new trades would remove liquidity from a book that already reflects them.
- **Partial venue time.** Use receive time to preserve the observed interleaving of trades and depth. A trade's execution time cannot establish when the exchange published a book change.
- **Live-only history.** A stopped recorder leaves a permanent gap unless an independent recording covers it.
:::

## How the Feed Works

### Instruments

The recorder resolves each string `contract_id` through [V2 metadata](https://edgex-prod-v2.edgex.exchange/api/v2/public/meta/getMetaData). It accepts USDC contracts and appends `P` to the uppercase contract name. For example, `BTCUSDC` becomes `EDGEX.BTCUSDCP`. Prices are in USDC per base unit and sizes are in base units. The contract's settlement resolution applies to order signing only.

### Book

`depth.<contractId>.200` starts with a snapshot. A change covers versions after `startVersion` through `endVersion`, inclusive of the end. Each price carries its new total quantity. Zero removes the level. The recorder ignores stale ranges and checks that each new range covers the next expected version.

The recorder writes a local image every minute for replay and late subscribers. If a trade arrives just before the boundary, the recorder waits for fresh depth so the image cannot restore liquidity the Engine just removed. A subsequent absolute refresh can replenish a traded level even when its size equals the previous recorded size.

### Trades and book alignment

`trades.<contractId>` reports the aggressor side. When `isBuyerMaker` is true the seller took liquidity, so the trade is a sell. The recorder keeps each ticket's price, size, value and both order IDs.

In a 309-second BTCUSDC recording on 2026-12-21, 177 of 521 prints uniquely matched an opposite-side reduction at the same price and size within 200 ms. The print led in 144 cases and shared a socket read with the reduction in 33. These [measurements](../../analysis/leading-trades.md#edgex) support local trade cleaning and a zero book lead in simulation.

### Clock and latency

The recorder groups events from one socket read into a packet. Each trade retains its own millisecond execution time, even if the packet ends with untimed depth. On 2026-12-21 receive time minus execution time ranged from 84 to 220 ms (median 154 ms, p99 198 ms). This includes any clock offset. The feed gives no independent estimate of clock drift or book delivery delay.

[Venue-time simulation](../../concepts/execution-and-simulator-semantics.md#venue-time) generally assigns untimed depth the preceding timestamp. An empty book marking a gap clears liquidity at receipt.

## Gaps and Validity

- **Seeding.** The Feed waits for a snapshot before using incremental changes. See [Feed Validity](../../architecture/feed-validity.md).
- **Sequence gap.** The recorder clears the book with an empty snapshot, resubscribes to depth and discards changes until a fresh snapshot arrives. Three consecutive gaps on a market stop the recorder.
- **Connection loss.** The recorder sends a ping every 10 s and answers venue pings. On a close frame, socket error or 60 s of silence, it empties every book and [reconnects in process](../../operations/recorder-setup/README.md#reconnects), and new subscribe snapshots seed the books again. Trades during the gap are lost, since the initial trade snapshot is skipped.

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 0 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model expects trades first and treats
unexplained book reductions as cancels, estimating how much canceled size was ahead.

Venue time covers only part of the feed. Untimed depth generally inherits the
preceding venue time, while an empty book marking a gap clears liquidity at receipt.

## Recording and Development

See [Live Recording Setup](../../operations/recorder-setup/README.md) for shared settings, supervision and spool handling.

### Configuration

Run `edgex_recorder` as `monte-recorder-edgex.service` with this entry in the `recorders` array in `production-services.json`.

```json
{
  "name": "edgex",
  "binary": "edgex_recorder",
  "instruments": [{ "contract_id": "30000001" }]
}
```

For a manual run, point `MARKET_DATA_RECORDED_INSTRUMENTS` at a file containing only `{"instruments": [{"contract_id": "30000001"}]}`. The recorder takes a string ID here. Order entry takes a numeric ID in `runtime.json`.

| Variable | Default | Purpose |
| --- | --- | --- |
| `EDGEX_WS_URL` | `wss://edgex-quote-prod-v2.edgex.exchange/api/v1/public/ws` | Public depth and trade subscriptions |
| `EDGEX_REST_URL` | `https://edgex-prod-v2.edgex.exchange` | Recorder metadata lookup |
| `MARKET_DATA_CONFIG_REFRESH_SECONDS` | `60` | Check for added instruments. Set to `0` to disable |
| `MARKET_DATA_SEGMENT_SPOOL` | Required | Spool directory, or `none` for an unregistered local test |

### Output

```text
MARKET_DATA_ROOT/edgex/perp/events/<contract_id>/YYYY/MM/DD/START_STOP.avro
```

The recorder writes one [Avro event stream](../../../crates/market_data/schemas/edgex_market_event.avsc) per contract in UTC-aligned 900-second windows. Segment names use receive time. The header includes the resolved market definition.

::: details Wire fields and archive rows
| Row | Mapping |
| --- | --- |
| `Snapshot` | Subscribe image, local minute image or empty book on a gap |
| `L2Update` | Absolute level changes with `endVersion` in `sourceSequence` |
| `Trade` | `ticketId` becomes `tradeId`. The archive also keeps `makerOrder`, `takerOrder` and `value`. There is no depth sequence on trades |
| Timestamps | `timestampNs` holds trade execution time converted to nanoseconds, or receive time for untimed depth. `eventTimestampNs` is unset |
:::

::: details Depth comparison (2026-12-21)
In five minutes on BTCUSDC, 859 depth-200 messages and 749 depth-15 messages shared a socket. At 749 common end versions, depth 200 arrived a median 1 ms earlier and never later. Reversing subscription order gave a median difference of zero. Depth 1 returned `GATEWAY_INVALID_BOOK_DEPTH`. The recorder uses depth 200 alone.
:::

::: details Replay profile (2026-12-21)
Five minutes of BTCUSDC data produced 1,268 packets and 1,493 updates. Sampling the seven checklist signals once a second took 23 ms wall time in a local x86-64 release build with profiling enabled, including 7 ms to load replay and 11.5 ms to apply packets. The 299 output rows matched the uninstrumented build byte for byte. Callgrind measured 110 million instructions in the uninstrumented run. The largest costs were Zstandard decompression, memory copies and order flow calculations.
:::

### Venue documentation

- [EdgeX V2 contract and coin metadata](https://edgex-prod-v2.edgex.exchange/api/v2/public/meta/getMetaData)
- [EdgeX Python SDK](https://github.com/edgex-Tech/edgex-python-sdk)
