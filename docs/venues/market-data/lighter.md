# Lighter Market Data

Live-only full-book delta and trade feed for Lighter perpetual and spot markets.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`LIGHTER.MONUSDCP`) and spot (`LIGHTER.WEETHUSDC`), addressed by numeric `market_index` |
| **Book** | One full venue snapshot on subscribe (`subscribed/order_book`), then changed aggregate levels (`update/order_book`) arbitrated with per-nonce `ticker/{market_index}` BBO updates; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **Book leads** (`ticker` showed 84% of 1,390 trades first on 2026-12-26, by at most 13.7 ms in that sample) — the Engine does not subtract trades from the book. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's API docs on 2026-12-27 |
| **Per-event updates** | **Yes for BBO and trades; no for deeper book** — `ticker` fires per matching-engine `nonce` on every BBO change, `trade` emits one row per fill, and `order_book` batches full-depth deltas every ~50 ms across `[begin_nonce, nonce]`. |
| **Same-event correlation** | **Yes for trade vs. trade and book vs. book; no for book vs. trade** — trades archive `askOrderId`, `bidOrderId`, `askAccountId`, `bidAccountId`, and `txHash` (linking fills from the same aggressive taker order); `ticker` and `order_book` share `nonce` in `sourceSequence` (with `beginNonce` archived on `order_book`); Lighter also sends the `nonce` on each trade message, but the recorder does not archive it yet. |
| **Venue time ⇒ distinct event** | **No** — 50 ms `order_book` deltas (`last_updated_at`) lag trades (`transaction_time`), both can fall back to message/receive time, and some trades carry timestamps seconds before arrival. |
| **Clock** | Replay on receive time; venue timestamps and `nonce`/trade ID preserved (`supports_venue_time`: **yes**) |
| **Seeding & backfill** | No minute book snapshots — late joiners seed after 30 level updates; **live-only** (no backfill) |
| **Simulation & trading** | `Levels` queue model (level changes, 15 ms book lead) · [Lighter Order Entry](../order-entry/lighter.md) *(perps only)* |
| **Units** | Base units (markets with size `multiplier != 1` are refused; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — editing `MARKET_DATA_RECORDED_INSTRUMENTS` adds new markets without a restart |
| **Tardis support** | [Yes](tardis.md) |

::: warning Watch out
- **No minute book snapshots (late joiners never get a full image):** Lighter sends a snapshot only on subscribe, so a consumer that joins later seeds from 30 level updates and never holds a book it can prove complete (slower and shallower in quiet markets).
- **Zero-price deleveraging prints:** liquidations arrive in the same trade message as normal trades; deleveraging records (forced off-book position unwinds against profitable accounts when an insolvent account's losses exceed the insurance fund) arrive at price `0` and are archived but dropped by the normalizer so replay and live agree.
- **Venue-time simulation:** the first batch can include trades from before the initial book snapshot. Measure steady-state delivery delay separately from that batch.
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** the numeric market index (e.g. `91` is the MON perp). Find indexes at `https://explorer.elliot.ai/api/markets` or via the documented endpoint `https://apidocs.lighter.xyz/reference/get_markets`.
- **Instrument ID:** a perp is `<SYMBOL>USDCP` (`91`, MON, is `LIGHTER.MONUSDCP`); a spot market is `<BASE><QUOTE>` (`weETH/USDC` is `LIGHTER.WEETHUSDC`), defined in `crates/venues/src/lighter.rs`.
- **Trading scope:** only perps can be traded; spot markets are recorded for research.
- **Validation & units:** at startup and whenever the instruments file changes, the recorder looks each index up on `orderBooks` (`LIGHTER_REST_URL`, path `/api/v1/orderBooks`) and refuses any unlisted index or any market whose size `multiplier` is not `1`. Quantities are therefore always base units, and no `instrument-metadata.json` entry is needed.
- **Market definitions:** each segment header carries instrument, market index, kind, the venue's symbol (`MON`, `ETH/USDC`), base, quote, and size and price decimals under `market_definition`, so a market any installation recorded replays and registers. Definitions from schema 2 also carry `min_base_amount` and `min_quote_amount`, which simulation uses to size orders. See [Market Definitions](../../architecture/market-definitions.md).

### Book

- **One venue snapshot, then level deltas + per-nonce BBO arbitration:** subscribed via `order_book/{market_index}` (50 ms batched full-depth deltas) and `ticker/{market_index}` (per-nonce BBO updates on every BBO change, which lead `order_book` by ~34–35 ms p50 / ~133–139 ms p99). The recorder treats `subscribed/order_book` (and untyped book frames) as a venue snapshot, ignores `unsubscribed/*` acks, and drops `update/order_book` and `ticker` updates while unsynced. `LighterBookMerger` applies fresher `ticker` BBOs immediately as compact `L2Update`s and reconciles every touched level back to `order_book` truth once `order_book.nonce >= bbo.nonce` with zero drift. No minute book snapshots are written.
- **Whole-book reach:** the subscribe snapshot is not capped by the subscription. Levels observed on 2026-10-24 (lower bounds, counting only levels that changed): ≥ 385 levels/side reaching ≥ 1,200 bps on BTC, ≥ 290 levels reaching 500 bps on ETH, and ≥ 22 levels reaching 460 bps on MON; see [How far a book reaches](../../architecture/venue-book-messages.md#how-far-a-book-reaches).
- **Engine depth cap:** the Engine keeps only levels within `max_book_depth_bps` (200 bps by default) of the midpoint, so a MON book is much shallower in memory than the venue sends.
- **Message rates:** about 15 book messages/s on ETH and 1/s on MON (2026-10-24).
- **Seeding:** with no image after subscribe, a consumer's feed becomes valid after 30 level updates (under a second on the fixture feeds, longer in a quiet market and with less depth); see [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).

### Trades and book alignment

- **Trades & liquidations:** subscribed via `trade/{market_index}`. Several trades can arrive per message, with liquidations in the same message; the recorder archives both. The aggressor side comes from the maker side (a maker ask means a buy).
- **Trade order.** Lighter can send trades newest first. Avro and NATS keep the exchange order, with the regular trade array followed by the liquidation array. The live and replay parsers combine both arrays from one message and apply trades by increasing numeric trade ID. For example, regular trades 14 and 12 with liquidation 13 reach the Engine as 12, 13, 14. The last trade price then reflects trade 14.
- **Message boundaries.** One socket read can contain several messages. Avro marks the first retained trade of each message with `batchStart`. NATS separates adjacent messages with `RowBoundary`. A packet still triggers one strategy cycle. For older captures without markers, the parsers order consecutive identified trades within one receive time, which can include several messages. Book updates and trades without IDs stay in place and end the group.
- **Deleveraging records:** forced off-book position unwinds during insolvencies arrive at a zero price. They are archived, but the normalizer drops any trade without a positive price and size so replay and the live stream agree; see [Trades](../../architecture/venue-book-messages.md#trades).
- **The book leads:** `ticker` shows most trades before they arrive, so the Engine does not subtract them again. Monte's own recordings from before 2026-12-13 have no `ticker`, and trades led by up to 143 ms on BTC. Set `trades_lead_the_book: true` in `feed_settings` to replay them. This changes only the Engine's book: the simulator keeps its 15 ms book lead. The setting covers a whole run, so split a date range that spans 2026-12-13 into two runs. [Tardis](tardis.md) recordings can include `ticker` before that date. See [Handling Leading Trades](../../analysis/leading-trades.md#lighter-exact-batch-examples).

### Clock and latency

- **Trade metadata.** New live trades carry `trade_id` and `trade_type`, so consumers can distinguish a regular trade from a liquidation. Replay reads the existing numeric trade ID from `sourceSequence` and the type from `tradeType`. Older live messages can omit both fields. The type does not change how the trade is applied.
- **Replay clock:** runs on the recorder's receive time. Each row also preserves the venue's timestamp (for the book, `last_updated_at` in microseconds or the message's `timestamp` in milliseconds; for a trade, its `transaction_time`) and a source sequence (the book `nonce`, or the trade ID). See [Timestamps](../../concepts/timestamps.md).
- **Venue time (`supports_venue_time: true`):** use the `ConstantVenue` latency model to match on venue time while the strategy stays on receive time. The simulator clamps late trades to the last venue time for the instrument. See [Venue Time](../../concepts/execution-and-simulator-semantics.md#venue-time).

## Gaps and Validity

- **Live-only:** a stopped recorder leaves a gap; only an independent recording can fill it.
- **Nonce continuity check:** on each `update/order_book`, the recorder verifies that `begin_nonce` equals the previous book message's `nonce` (ignoring stale or duplicate updates with `nonce <= previous nonce`). On a mismatch it logs a warning, emits an empty-snapshot unseed marker, drops further updates until a fresh venue snapshot arrives, and unsubscribes and resubscribes `order_book/{market_index}`. Three consecutive gaps on one market without a contiguous update exit the recorder with an error so systemd restarts it.
- **Disconnects:** when the websocket closes, errors, or is silent for 60 s, the recorder [reconnects in process](../../operations/recorder-setup/README.md#reconnects): it unseeds every book with an empty `Snapshot`, resubscribes every market, and writes on into the open segments. If a reconnect's handshake is refused with HTTP 429, it waits 60 s before the next attempt, so the one-minute rate-limit window clears. A 429 on the first connection, or an error frame at any time, exits instead, and the service waits 65 s before restarting.
- **Trades across a reconnect:** Lighter sends each market's last 50 trades and last 50 liquidations on every subscribe. The recorder keeps only those with a trade ID above the last one it received, so trades missed while disconnected are recovered without repeats. They carry their original venue time but a later receive time. A market with more trades than that before its `trade` subscription is sent still loses the oldest. On 2026-12-29, 50 trades covered about 8 s on BTC and 36 minutes on MON.
- **Request pacing:** Lighter [allows 200 client messages per minute](https://docs.lighter.xyz/developers/reference/rate-limits) from one address, not counting websocket ping frames. The recorder sends at most 150 subscription requests per minute, counted across reconnects. It subscribes each market's `order_book` and `trade` in market index order, then every `ticker`. With 20 markets, the last book and trades are requested after about 16 s and the last `ticker` after about 24 s.
- **No re-seed for late joiners:** because Lighter sends a snapshot only on subscribe and the recorder publishes no minute image, a consumer that joins later seeds from level updates and never holds a book it can prove complete; see [Feed Validity](../../architecture/feed-validity.md) and [Market Data Feeds](../../architecture/market-data-feeds.md).
- **Feed validity:** a feed goes stale after 30 s without data.

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 15 ms. A resting order joins behind displayed size. Trades at its
price consume that estimate first. The model treats unexplained book reductions as
cancels, estimating how much canceled size was ahead. A trade within the lead that
explains the reduction replaces that estimate.

A crossing book update alone cannot fill an order with a pending cancel or modify. A
trade still can. The first batch may include prints older than the initial snapshot.
See [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#lighter).

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `lighter_recorder`, run as `monte-recorder-lighter.service`. Code: `crates/market_data/src/lighter.rs` (book merger in `lighter_merger.rs`, tests in `lighter_tests.rs`); naming and market definition in `crates/venues/src/lighter.rs`.
- **Subscriptions & keepalive:** `order_book/{market_index}`, `ticker/{market_index}` (per-nonce BBO arbitrated on top of the 50 ms batched `order_book` stream with zero-drift nonce reconciliation), and `trade/{market_index}` per market; pings every 20 s.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "lighter",
    "binary": "lighter_recorder",
    "instruments": [
      { "market_index": 91 },
      { "market_index": 1 }
    ]
  }
  ```

  For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS` (listing market indexes and nothing else). Editing the file hot-reloads new markets without a restart.

- **Strategy `feed_settings` (optional):** Lighter books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "LIGHTER.MONUSDCP": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `LIGHTER_WS_URL` | `wss://mainnet.zklighter.elliot.ai/stream?readonly=true` | Public WebSocket endpoint |
  | `LIGHTER_WS_AUTH_TOKEN` | *(unset)* | Optional read-only auth token sent via `{"type":"auth","auth":"..."}` on connect to use account-tier WebSocket limits |
  | `LIGHTER_REST_URL` | `https://mainnet.zklighter.elliot.ai` | REST API for `/api/v1/orderBooks` market lookup |

### Output

```text
MARKET_DATA_ROOT/lighter/<market_type>/events/<symbol>/YYYY/MM/DD/START_STOP.avro
```

- `<market_type>` is `perp` or `spot`. `<symbol>` is a perp's base (`MON`) or a spot market's instrument symbol (`WEETHUSDC`).
- **Schema:** [lighter_market_event.avsc](../../../crates/market_data/schemas/lighter_market_event.avsc) (one event stream per market, no minute book snapshots).
- **Rows:** `Snapshot` (the subscribe image, or an empty unseed marker on a sequence gap), `L2Update` (changed levels), and `Trade` (trades and liquidation trades). Book rows keep the book `nonce`, `offset`, and `begin_nonce` where the venue sent them; trade rows keep the trade ID and, when present, the ask/bid account and order IDs (`askAccountId`, `bidAccountId`, `askOrderId`, `bidOrderId`).
- **Backfill:** none; Lighter is live-only.

### Venue documentation

- [Lighter WebSocket reference](https://apidocs.lighter.xyz/docs/websocket-reference.md)
