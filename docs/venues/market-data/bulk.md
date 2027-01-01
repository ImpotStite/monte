# BULK Market Data

Live-only incremental order book updates and trades for BULK's perpetual futures.

[BULK](https://docs.bulk.trade/) is a perpetual futures exchange with a central limit order book (CLOB) on the BULK Network, listing crypto assets alongside US equities, ETFs, equity indices, and commodities. Prices are quoted in USD while fees and settlement are in USDC.

Use these recordings for replay, signal sampling, and live Signals. Monte cannot trade on BULK or simulate trading there yet. See [Simulation](#simulation).

| | |
| --- | --- |
| **Products & IDs** | Linear USDC-settled perpetuals across crypto, stocks, ETFs, indices, and commodities (`BTC-USD` → `BULK.BTCUSDCP`, `NVDA-USD` → `BULK.NVDAUSDCP`, `US500-USD` → `BULK.US500USDCP`, `WTI-USD` → `BULK.WTIUSDCP`) |
| **Book** | `l2Delta` sends one initial `snapshot` on subscribe, then atomic absolute-size `delta` messages (`sz: 0` removes a level). No sequence numbers or checksums. The recorder writes a full book image every minute |
| **Trades vs. book** | **No local cleaning** (`trades_lead_the_book = false`). On one three-hour weekday recording (2026-12-28), 835 of 901 trades matched an exact book reduction; subtracting trades left the best bid or ask wrong for longer (5.69 s vs 5.09 s). Off-book prints (`reason_code` `1 = liquidation`, confirmed live, `2 = adl`, and `4 = market_closed`) reach trade Signals with `is_book_trade = false`. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none documented or flagged |
| **Per-event updates** | **Yes** for book deltas (one atomic message per instrument update batch) and **yes** for trades (one fill record per match) |
| **Same-event correlation** | **None across streams**. Public trades carry no `tradeId` and no shared sequence with `l2Delta` |
| **Venue time ⇒ distinct event** | **No** for trades (millisecond resolution; multiple fills can share a millisecond). Book deltas carry nanosecond timestamps, which were strictly monotonic in our live samples, but are not guaranteed to be a sequence number; the recorder [handles repeats](#gaps-and-validity) |
| **Clock** | Replay on `receivedTimestampNs`. Book `timestamp` (ns) and trade `time` (whole ms → ns) are preserved in `timestampNs`; trade and book times cannot be ordered against each other. `supports_venue_time`: **no** |
| **Seeding & backfill** | Live consumers seed from the initial venue snapshot or the recorder's minute image; replay seeds from the newest archived snapshot at or before the start. Live-only, no backfill |
| **Simulation & trading** | Signals only. No simulator queue model and no order entry |
| **Units** | Base units (`1.0` means 1 BTC or 1 share of NVDA). No `instrument-metadata.json` entry needed |
| **Config hot-reload** | Yes for additions, checked every 60 s by default. Restart to remove markets |
| **Tardis support** | No |

::: warning Watch out
- **No sequence number or checksum on `l2Delta`.** A dropped WebSocket delta leaves no trace in the stream, and nanosecond timestamps alone cannot prove that no intermediate delta was lost. On any connection loss or doubt, the recorder clears every book (writing an empty `Snapshot`), reconnects, and waits for a fresh venue `snapshot`. An HTTP `/l2book` snapshot has no version cursor and cannot be stitched into a running delta stream.
- **No trade ID on public `trades`.** Two identical fills in the same millisecond carry identical fields. The recorder leaves `tradeId` empty and never deduplicates trades.
- **Taker speed bump (~25 ms).** BULK holds taker-capable transactions in a delay pool for roughly 25 ms (measured in execution rounds) while maker-only (`ALO` / `ALO_SLIDE` / `ALO_JOIN`) orders and resting cancels are immediately eligible. Any future simulation model must account for this delay.
- **`trades_lead_the_book` is off.** Trades and book updates arrive on separate streams with no shared sequence, and subtracting trades made the best bid or ask wrong for longer; the Engine does not subtract trades from the book.
- **Trade times are whole milliseconds.** They cannot be ordered against nanosecond book timestamps; only receive order tells which arrived first.
- **A liquidation prints twice.** Each liquidation appears as two fills with the same price and size, one Buy and one Sell, so adding all trades double-counts its volume and buy and sell flow cancel out. Off-book prints do not move the visible book.
- **Quiet stock and commodity books.** BULK trades 24/7, but equity and commodity perpetuals can go quiet outside cash-market hours. Silence on one market does not mean the connection is dead; see [Gaps and Validity](#gaps-and-validity).
:::

## How the Feed Works

### Instruments

A market's native ID is its BULK symbol, such as `BTC-USD` or `NVDA-USD`. At startup (and on config hot-reload), the recorder fetches `GET /api/v1/exchangeInfo` and names each market `BULK.<baseAsset>USDCP`: the uppercase base asset, then `USDC` because fees and settlement are in USDC, then `P` for perpetual. For `SILVER-USD` (currently `SUSPENDED`), BULK reports `baseAsset: "XAG"`, which maps to `BULK.XAGUSDCP`.

The recorder refuses to start if a configured market is missing, duplicated, has a `quoteAsset` other than `USD`, has invalid price/size grids, or has a `status` other than `TRADING` (such as `CLOSED` or `SUSPENDED`).

Every segment header carries the market's definition: its native symbol, base and quote assets, `tick_size`, `quantity_step`, `min_quantity`, and `min_notional`. Quantities are in base units (one coin or one underlying share).

### Book

Each subscription to `l2Delta` receives an initial message with `data.book.updateType: "snapshot"` that replaces both sides of the book. Subsequent messages have `updateType: "delta"` and carry absolute sizes for every changed price level in that update batch; `sz: 0` removes the level. The recorder ignores any `delta` arriving before the first `snapshot` and does not treat `subscriptionResponse` as book readiness.

The recorder maintains a local book for each market and writes a full book image every minute so replay and late-joining live consumers can seed without waiting for a reconnect. Live, the image carries the time of the last depth receipt, so its age counts against the [silence limit](../../architecture/feed-validity.md#silent-feeds).

### Trades and book alignment

Each `trades` message carries an array of fills. `side: true` means the taker bought (consuming asks); `side: false` means the taker sold (consuming bids). Every fill also carries `maker` and `taker` base58 public keys, `maker_fee` and `taker_fee` in USDC (positive is a rebate, negative is a fee), and `reason_code`:

| `reason_code` | Meaning | `is_book_trade` |
| ---: | --- | --- |
| `0` | Normal CLOB match | `true` |
| `1` | Liquidation | `false` (confirmed live: printed twice off-book, zero fees, book unchanged) |
| `2` | Auto-deleveraging (ADL) | `false` (docs-based) |
| `3` | Liquidation sweep | `true` (docs-based) |
| `4` | Market closed settlement | `false` (docs-based) |

Live 2026-12-28 data confirmed `reason_code = 1` as off-book: three liquidations printed at about 0.64% below the best bid with zero fees, each printed twice (once Buy and once Sell at the same price and size), and the visible book did not move. Because each liquidation prints twice, adding up all trades counts its volume twice and buy and sell flow cancel out. Codes 2, 3, and 4 still rest on BULK's documentation: the liquidated account's position reduction is first applied at a reserve-adjusted price (`1 = liquidation`), and protected execution against the resting order book begins afterward (`3 = liquidation_sweep`). `is_book_trade` therefore treats `0` and `3` as book trades and `1`, `2`, and `4` as off-book prints. Off-book fills (`is_book_trade = false`) are archived verbatim and still delivered to trade Signals, while visible book depth and any future simulated fills ignore them. BULK documents no RPI trades and its public trade rows carry no RPI flag.

Public trades omit `tradeId`. The recorder stores an empty `tradeId` and never drops repeated fills. [AggressorTradeImpulse](../../signals/aggressor-trade-impulse.md) groups consecutive fills by `(venue_timestamp_ns, taker, side)`.

Trade `time` is in whole milliseconds, while book `timestamp` is in nanoseconds; a book change in the same millisecond always appears 0–1 ms after the trade, so venue timestamps cannot order the two streams. Only receive order can.

On one three-hour weekday recording (2026-12-28), 835 of 901 trades matched an exact book reduction: 800 arrived in the same socket read, 769 were trade-first and 66 book-first. Replaying the recording twice, with and without subtracting trades from the book, the best bid or ask was wrong for 5.69 s with subtraction versus 5.09 s without it. `SourceExchange::trades_lead_the_book` is `false`; see [Handling Leading Trades](../../analysis/leading-trades.md#bulk).

### Clock and latency

| Archive field | Source | Resolution |
| --- | --- | --- |
| `receivedTimestampNs` | Our host, when it read the message from the socket | ns |
| `timestampNs` | `data.book.timestamp` (ns) on book messages; `data.trades[].time` (ms → ns) on trades; write time on synthetic minute images | ns (book) / ms (trades) |
| `eventTimestampNs` | Always `null` (BULK does not send a separate publish timestamp) | — |

## Gaps and Validity

- **Seeding.** The Feed waits for a `snapshot` (initial venue snapshot or recorder minute image). Trades arriving before the first snapshot are archived and published, but cannot seed the book. See [Feed Validity](../../architecture/feed-validity.md).
- **Connection loss.** BULK sends transport-level WebSocket `Ping` frames every 30 seconds and rejects JSON `ping` messages. The recorder sends no JSON pings, replies to every transport `Ping` with `Pong`, and treats 60 seconds with no WebSocket frame (neither data nor server `Ping`), a Close frame, or a socket error as a connection loss. On loss, the recorder clears every market's book by writing and publishing an empty `Snapshot` (making the gap visible in the archive and holding live Feeds invalid), [reconnects in process](../../operations/recorder-setup/README.md#reconnects), and waits for a fresh venue `snapshot`.
- **Finding gaps.** A reconnect keeps the current segment open, so its file name does not show the gap. Look inside for an empty `Snapshot`: the book is missing from there until the next nonempty one. If the connection went silent, data stopped up to 60 seconds before the marker. Trades missed during a gap are lost, because BULK does not send them again and there is no backfill.
- **Quiet markets vs. stale connections.** Because BULK's 30-second transport `Ping` keeps the socket alive even when no orders move, a quiet equity or commodity perpetual never triggers reconnect loops. The recorder logs `no book update` once when a market has had no depth for 60 s, while keeping the last book and continuing to write minute images, because a quiet market looks the same as a stalled one. To distinguish them, compare the local top of book against `GET /api/v1/l2book?type=l2book&coin=<symbol>&nlevels=20` (respecting the 5 req/s HTTP limit). On live strategies, `live_feed_health` independently marks a silent feed stale after its silence limit (30 s default), and trades cannot clear that hold.
- **Recorder restart.** If a market's first row after a restart is a trade, the recorder writes an empty `Snapshot` marker just before it, so neither live nor replay applies the trade to the previous process's book.
- **Market closing while recording.** If a market transitions to `CLOSED` while the recorder is running, BULK settles positions (`reason_code = 4`) and clears resting orders via zero-size deltas; the market then goes quiet without disturbing other markets on the same socket. On the next restart or config reload, `bulk::definitions()` refuses the `CLOSED` market so it can be removed from the instruments list.
- **Repeated or backward book timestamps.** We have not seen one. If a delta's `timestamp` is not later than the last sequence, the recorder still applies it in arrival order, stores the previous sequence + 1 in `sourceSequence`, and logs `applying in arrival order` once per run of them. `timestampNs` keeps BULK's own time, so archived delta rows where the two fields differ show where it happened.
- **Lost messages between recorder and strategy.** A NATS sequence gap holds the Feed invalid for at least 10 seconds and until a nonempty full snapshot arrives.

## Simulation

[Strategy simulation](../../concepts/simulator-fill-model/README.md) is **not supported** for BULK, on receive time or on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time). The simulator rejects any `BULK` instrument.

Two venue mechanics are not modelled yet: BULK's roughly **25 ms taker speed bump** (which holds taker-capable transactions in a round-based delay pool while maker-only orders and resting cancels execute immediately) and its per-market maker-share rebate pool. Default base fees are recorded as **0 bps maker / 3.5 bps taker** (the crypto Growth Mode base tier); stocks, ETFs, indices, and commodities pay **0 bps maker / 1.5 bps taker** and must override taker fees in the simulation spec once simulation is enabled. Volume-based maker rebates are omitted from defaults. You can still use BULK as a Signal in a simulation that trades elsewhere.

[Funding](../../operations/data-backfill/README.md#perpetual-funding) is not archived for BULK.

## Recording and Development

See [Live Recording Setup](../../operations/recorder-setup/README.md) for supervision, shared settings, and segment registration.

### Configuration

Upgrade live consumers before starting the recorder so they can decode `PublicTradeUpdate::Bulk`. Add this entry to `recorders` in `production-services.json`.

```json
{
  "name": "bulk",
  "binary": "bulk_recorder",
  "instruments": [
    { "symbol": "BTC-USD" },
    { "symbol": "ETH-USD" },
    { "symbol": "SOL-USD" },
    { "symbol": "HYPE-USD" },
    { "symbol": "NVDA-USD" }
  ]
}
```

BULK enforces IP-level limits of **15 concurrent WebSocket connections**, **45 new connections per minute**, and **5 HTTP requests per second** (150-request burst). Keep all BULK markets on one recorder unit per host so they share one WebSocket connection, one archive lock, and the host's IP limits.

| Variable | Default | Purpose |
| --- | --- | --- |
| `BULK_REST_URL` | `https://mainnet-api1.bulk.trade/api/v1` | Market definitions from `/exchangeInfo` |
| `BULK_WS_URL` | `wss://mainnet-ws1.bulk.trade` | `l2Delta` and `trades` subscriptions |

::: details Try the recorder locally
Run from the repository root. This records one minute to a temporary directory and does not register the segments.

```bash
workdir=$(mktemp -d)
printf '%s\n' '{"instruments":[{"symbol":"BTC-USD"}]}' > "$workdir/instruments.json"
MARKET_DATA_ROOT="$workdir/data" \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS="$workdir/instruments.json" \
RUN_SECONDS=60 \
cargo run -p monte-market-data-recorder --bin recorder -- bulk
```
:::

### Output

```text
MARKET_DATA_ROOT/bulk/perp/events/<symbol>/YYYY/MM/DD/<start_ns>_<end_ns>.avro
```

Book snapshots, level deltas, and trades share one stream in receive order. Production uses `SEGMENT_SECONDS=900`. The [Avro schema](../../../crates/market_data/schemas/bulk_market_event.avsc) lists every field.

::: details Live verification measurements
On 2026-12-26 we compared rebuilt `l2Delta` books against `GET /api/v1/l2book?nlevels=20` across five markets (`BTC-USD`, `ETH-USD`, `SOL-USD`, `HYPE-USD`, and `NVDA-USD`) over ~5 minutes (14,118 book updates: 5 snapshots, 14,113 deltas):

- **REST book agreement:** 110 of 110 comparisons matched our rebuilt top-20 bids and asks exactly (106 at the identical nanosecond timestamp; 4 at an adjacent state whose top 20 levels were unchanged).
- **Book integrity:** 0 crossed books, 0 locked books, 0 backward or repeated book timestamps.
- **Trades:** 31 trades (all `reason_code: 0`); 8 exact size-change matches against deltas. This early check left the setting off; the 2026-12-28 recording above settled it.

We also ran `bulk_recorder` live for 60.5 minutes on 2026-12-26 (07:16–08:16 UTC, crossing the 08:00 UTC hour boundary and five 15-minute `SEGMENT_SECONDS=900` windows) across all five markets (`BTC-USD`, `ETH-USD`, `SOL-USD`, `HYPE-USD`, `NVDA-USD`): 25 finalized segments, 0 reconnects, 0 errors, and 276 trades reconciled via `hourly_market_stats` across both hours (with `buy_notional + sell_notional == notional` for every market and hour).
:::

::: details Wire mapping
| Wire field | Avro field | Notes |
| --- | --- | --- |
| `data.book.symbol` / `data.trades[].s` | `pair` | Native symbol, e.g. `BTC-USD` |
| `data.book.timestamp` / `data.trades[].time` | `timestampNs` | Book is ns; trades are ms → ns |
| `data.book.levels[0]`, `levels[1]` | `payload.bids`, `payload.asks` / `payload.changes` | Absolute sizes; `sz == 0` removes a level in deltas |
| `data.trades[].side` | `payload.side` | `true` → `Buy`, `false` → `Sell` |
| `data.trades[].px`, `sz` | `payload.price`, `payload.size` | |
| — | `payload.tradeId` | Always `""` (public stream has no trade ID) |
| `data.trades[].maker`, `taker` | `payload.maker`, `payload.taker` | Base58 account public keys |
| `data.trades[].maker_fee`, `taker_fee` | `payload.makerFee`, `payload.takerFee` | USDC (positive = rebate, negative = fee) |
| `data.trades[].reason_code` | `payload.reasonCode` | `0` normal, `1` liquidation, `2` ADL, `3` liquidation sweep, `4` market closed |
| — | `eventTimestampNs` | Always `null` |
| — | `sourceSequence` | Book nanosecond timestamp on book rows, raised to the previous sequence + 1 if it repeats or steps back; `null` on trades |
:::

### Venue documentation

- [L2 Order Book Deltas](https://docs.bulk.trade/api-reference/ws-market-data/l2-deltas)
- [Trades](https://docs.bulk.trade/api-reference/ws-market-data/trades)
- [Connection Management](https://docs.bulk.trade/api-reference/ws-connection)
- [Public API Rate Limits](https://docs.bulk.trade/api-reference/rate-limits)
- [Fees](https://docs.bulk.trade/bulk-exchange/fees)
- [Trading Hours & Market Status](https://docs.bulk.trade/bulk-exchange/trading-hours)
- [Taker Speed Bump](https://docs.bulk.trade/architecture/taker-speed-bump)
