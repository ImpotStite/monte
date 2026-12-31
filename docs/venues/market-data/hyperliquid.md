# Hyperliquid Market Data

Live-only 20-level book, per-block BBO, and trade feed for Hyperliquid main-dex perpetuals, builder-dex perpetuals, spot pairs, and HIP-4 outcome (prediction) markets.

| | |
| --- | --- |
| **Products & IDs** | Main-dex perps (`HYPERLIQUID.MONUSDCP`), builder-dex perps (`HYPERLIQUID.XYZ.TSLAUSDCP`), spot (`HYPERLIQUID.HYPEUSDC`), and HIP-4 outcomes (`HYPERLIQUID.OUTCOME.71338_YES`) |
| **Book** | Top 20 aggregate levels/side from `l2` (~540 ms snapshot + diffs, materialized into `L2Book` rows) overlaid with per-block `bbo` (~80–130 ms on BTC) on perps/spot; **HIP-4 outcomes use `l2` only** (no `bbo`); not depth-capped |
| **Trades vs. book** | **Book leads** (~0.1 ms) on perps/spot; HIP-4 outcomes use `l2` (~540 ms) + per-block `trades` — the Engine does not apply trades to the book. [RPI trades](../../checklists/new-market-data-source.md#rpi-trades): none in the venue's API docs on 2026-12-27 |
| **Per-event updates** | **No** — block-based/conflated (`bbo` updates once per block when top changes on perps/spot; `trades` emits per-fill entries per block; `l2` conflates deeper book updates every ~540 ms). |
| **Same-event correlation** | **Partial** — trades archive `hash` (tx hash; all-zero for TWAP slices) linking fills from one transaction, and `bbo`/`trades` share the block's `time` (`timestampNs`, grouping a block that may contain multiple transactions); no venue sequence or block number links `l2` to `bbo`/`trades`. |
| **Venue time ⇒ distinct event** | **Yes at block granularity between `bbo` and `trades`** (shared block clock), **No across `l2` vs. `bbo`/`trades`** (`l2` refreshes every ~540 ms, so an event's deeper-book change carries a later `l2` timestamp). |
| **Clock** | Replay on receive time (segments also cut on it); `supports_venue_time`: **yes** for perps, spot and HIP-4 outcomes |
| **Seeding & backfill** | Every `L2Book` row replays as a `BookSnapshot` (complete from first image, no seeding step); **live-only** (no backfill) |
| **Simulation & trading** | `Levels` queue model (20 levels/side, book first, 5 ms book lead for perps/spot; 0 ms for HIP-4 outcomes) · [Hyperliquid Order Entry](../order-entry/hyperliquid.md) *(main-dex perps and HIP-4 outcomes)* |
| **Units** | Base units (no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — editing `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect without a restart |
| **Tardis support** | [Yes](tardis.md) |

::: warning Watch out
- **Shallow 20-level book with ~540 ms depth cadence:** `bbo` updates on every block that changes the top (~80–130 ms on BTC), but deeper levels refresh only on the `l2` diff cadence (~540 ms) and carry no per-level order counts. Twenty levels reach only ~2 bps on BTC, ~8 bps on ETH, and 15–19 bps on MON.
- **HIP-4 outcomes disable `bbo`:** on Hyperliquid HIP-4, `l2` carries the merged/complemented book across both sides while `bbo` reports only direct-side orders. Overlaying `bbo` onto `l2` strips tighter complemented levels, so the recorder subscribes only to `l2` and `trades` for HIP-4 outcomes (and replay ignores `Bbo` rows on `HYPERLIQUID.OUTCOME.*`).
- **Liquidations are not marked:** market liquidations print on `trades` as ordinary trades; backstop liquidations (HLP vault) and ADL (auto-deleveraging — forced off-book closeouts against profitable counterparties) never print on `trades` at all. An all-zero `hash` marks a TWAP (time-weighted average price) slice, not a liquidation.
- **Pre-2026-12-09 recordings had ~5.4 s depth cadence:** before switching from legacy `l2Book`, depth below the top refreshed only every ~5.4 s (and before 2026-12-01, the live stream also skipped `bbo`).
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** the coin as Hyperliquid spells it: `MON` (main-dex perp), `xyz:ANT` (builder-dex perp — a permissionless third-party perpetual market deployed under a builder namespace), `@107` (spot pair), or `#<encoding>` for a HIP-4 outcome side (`encoding = 10 * outcome + side`, with `side` `0` or `1`, e.g. `#713380`).
- **Instrument ID:** derived from the naming rule in `crates/venues/src/hyperliquid/mod.rs`, never from the host, so every installation names a market the same way. The rule has no exceptions:

  | Market | Name | Example |
  | --- | --- | --- |
  | Main-dex perp | `<BASE><COLLATERAL>P` | `MONUSDCP` |
  | Builder-dex perp | under its dex | `XYZ.TSLAUSDCP`, so `HYPERLIQUID.XYZ.TSLAUSDCP` |
  | Spot pair | `<BASE><QUOTE>` | `@107` is `HYPEUSDC` |
  | HIP-4 outcome | `OUTCOME.<OUTCOME_ID>_<SIDE>` | `#713380` is `OUTCOME.71338_YES`, `#675620` is `OUTCOME.67562_LONG`, `#703730` is `OUTCOME.70373_NOP` |

- **Builder dexes and `OUTCOME` are namespaces:** split an instrument ID on its first dot only — `TSLAUSDCP` alone can name a different market, and `OUTCOME` is reserved for HIP-4 outcomes. `HYPERLIQUID.OUTCOME.*` instruments are never treated as perpetuals even when `<SIDE>` ends in `P` (such as `OUTCOME.70373_NOP`).
- **HIP-4 symbology & identifiers:** each binary outcome has an integer `outcome` ID in `outcomeMeta` and two sides (`side = 0` and `side = 1`), combined into `encoding = 10 * outcome + side`. `<SIDE>` is derived from `sideSpecs[side].name` (stripping any `template:` prefix, expanding `{key}` placeholders from `description`, and uppercasing ASCII alphanumerics — e.g., `YES`/`NO`, `LONG`/`SHORT`, or team codes like `NOP`). `MarketDefinition::display_label()` formats the full human-readable description separately so the symbol stays compact:

  | Identifier | Formula | Example (`outcome = 71338`, side `0` / `1`) | Where used |
  | --- | --- | --- | --- |
  | **Canonical Instrument ID** | `HYPERLIQUID.OUTCOME.<ID>_<SIDE>` | `HYPERLIQUID.OUTCOME.71338_YES` / `..._NO` | Signals, Actors, Strategies, replay, simulation |
  | **Native ID / WS coin** | `#<encoding>` | `#713380` / `#713381` | Recorder config, `runtime.json` `native_id`, WS `l2`/`trades`/`orderUpdates`/`userFills` |
  | **Spot balance coin** | `+<encoding>` | `+713380` / `+713381` | `spotClearinghouseState` share balances |
  | **L1 action asset ID** | `100_000_000 + encoding` | `100713380` / `100713381` | Signed `order`, `batchModify`, `cancelByCloid` actions |

  Outcomes size in whole shares (`sz_decimals = 0`) with prices strictly in `(0, 1)`.
- **Renamed markets:** `xyz:ANT` and `xyz:GOLD`, recorded before the rule as `ANTUSDCP` and `GOLDUSDCP`, are now `XYZ.ANTUSDCP` and `XYZ.GOLDUSDCP`; their older segments' sidecars name them the same way.
- **Trading scope:** main-dex perps and HIP-4 outcomes can be traded live; builder-dex perps and spot pairs are recorded for research and simulation.
- **Validation:** at startup and whenever the instruments file changes, the recorder looks each coin up on the info API (`HYPERLIQUID_INFO_URL`, including `outcomeMeta` when any `#<encoding>` coin is configured) and refuses any coin the venue does not list.
- **Market definitions:** each segment header carries instrument, coin, kind, dex, base, quote, size and price decimals (plus `outcome_id`, `outcome_side`, `outcome_name`, `outcome_description`, and `deployer_fee_scale` for HIP-4 outcomes, and `deployer_fee_scale` and `growth_mode` for builder-dex perps) under `market_definition`. Older segments name their market through their market directory's sidecar (`legacy-market.json`). Hyperliquid is the reference implementation of [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Aggregate levels only:** the public venue stream exposes aggregate price levels (and order count on venue snapshots and `bbo`), never order IDs or per-order quantities.
- **`l2` stream -> `L2Book` rows:** the recorder subscribes to Hyperliquid's `l2` channel (`{"type": "l2", "c": "<coin>"}`), which sends an initial 20-level venue snapshot (`s`) followed by incremental diffs (`u` uncompressed or `c` base64-encoded raw DEFLATE, RFC 1951) every ~540 ms. The recorder maintains the raw `l2` book separately from `bbo` corrections (so index-based removals in `r` always match the prior `l2` message) and emits each update as a full `L2Book` row for both the live stream and Avro archive. On BTC, levels are whole dollars.
- **Duplicate/older `l2` states are ignored:** a subscription can send its initial snapshot and then the diff that already produced that same venue timestamp. Applying that diff twice corrupts positional removal indexes. Only strictly newer `l2` diffs advance the raw book; `bbo` timestamps remain independent.
- **Book reach:** 20 levels reach only about 2 bps on BTC, 8 bps on ETH, and 15 to 19 bps on MON. Not capped by `max_book_depth_bps` — Hyperliquid is a shallow 20-level venue; see [How far a book reaches](../../architecture/venue-book-messages.md#how-far-a-book-reaches).
- **Rate:** about 4 book messages/s on ETH and 2 on MON (2026-10-24, on the older `l2Book` stream).
- **Order counts (`numOrders`):** `l2` diffs (`WsL2Diff`) carry only price and size, not per-level order count `n`. The initial `s` venue snapshot preserves `numOrders`; diff-derived `L2Book` rows write `numOrders = -1`, which replay and live publishing decode as `order_count: None` so stale counts are never reported.
- **`bbo` top-of-book overlay (perps & spot only):** `bbo` updates on every block that changes the top (~80–130 ms on BTC) and is applied atomically to the latest `L2Book` baseline — setting the reported best levels and removing stale levels better than them. Once seeded by an `L2Book` row, `bbo` emits compact level updates (`MultiLevelBookUpdate` in replay, `BookDelta`s on the live stream); a `bbo` before the first `L2Book` emits a `BookSnapshot`. Top-of-book signals stay consistent between `l2` updates. On HIP-4 outcomes, `bbo` is not subscribed (and ignored on replay) because it omits complemented dual-side liquidity.
- **Live/replay parity:** the recorder runs each message through the shared replay normalizer on receive time and publishes what it builds. A `bbo` that repeats the top publishes an envelope with no updates, which consumers parse to no packet; it still takes a publisher sequence number.
- **No seeding step:** every `L2Book` row replays as a `BookSnapshot`, so a feed is complete from the first image; see [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
- For a comparison of Hyperliquid's WebSocket, REST, and node book options, see the collapsible table under [Recording and Development](#recording-and-development).

### Trades and book alignment

- **Trade rows:** prints from `trades`, often several per message. The recorder remembers the last 64 distinct `(time, tid)` pairs per coin across reconnects so overlapping subscription batches do not repeat trades in live data or replay. Side codes normalize as `B`/`Buy` -> `Buy` and `A`/`Sell` -> `Sell`. Any trade without a positive price and size is dropped by the normalizer, as on every level venue; see [Trades](../../architecture/venue-book-messages.md#trades).
- **Liquidations are not marked:** first-line (market) liquidations match on the book and print on `trades` as ordinary trades; backstop liquidations (taken over off-book by the HLP liquidator vault) and ADL (auto-deleveraging) never print on `trades` at all. The `liquidation` marker only exists on per-account `userFills`, so trade signals cannot tell liquidations apart from ordinary trades (an all-zero `hash` marks a TWAP slice — an order automatically sliced over time — not a liquidation).
- **Book leads trades:** each block's image arrived about a tenth of a millisecond before that block's trades for all 205 matched BTC trades (2026-10-26). Accordingly, the Engine does not apply trades to the book; see [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades).

### Clock and latency

- **Replay clock:** runs on the recorder's receive time (the clock a live strategy ran on); segments also cut on it. See [Timestamps](../../concepts/timestamps.md).
- **Venue time (`supports_venue_time`):** `true` for perps, spot and HIP-4 outcomes. Hyperliquid stamps its book and trades on one clock, and recent recordings show a steady delay that grows in bursts, so the simulator supports matching on `SimulatorClock::Venue`; see [Venue Time](../../concepts/execution-and-simulator-semantics.md#venue-time). For HIP-4 outcomes, check clock ordering between `l2` images and per-block trades.

## Gaps and Validity

- **Live-only:** a stopped recorder leaves a gap; only an independent recording can fill it.
- **Disconnects & protocol errors:** when the websocket closes, is reset, or goes silent for 60 s, or the venue sends a Close frame (including the `Normal` close with reason `Expired`), the recorder [reconnects in process](../../operations/recorder-setup/README.md#reconnects): it unseeds every book with an empty `l2Book`, resubscribes every coin, and re-seeds from the new `l2` snapshots, writing on into the open segments. Replay and the live stream read that empty, untimed `l2Book` as the loss and forget the lost connection's `bbo` top and venue time with the book, so the new connection's first snapshot or `bbo` starts the book afresh even when the venue timed it before the old `bbo`. It exits with an error, so systemd restarts it and re-seeds cleanly, when an `l2` diff arrives before its connection's venue snapshot or a diff carries an out-of-bounds removal index.
- **Immediate recovery on restart:** `l2` starts every subscription with a full 20-level venue snapshot (`s`). Because a live recorder starts from an empty book, a `bbo` arriving before that first venue snapshot publishes only the top levels, whereas replay keeps the deeper levels it had before the gap.
- **Feed validity:** a feed goes stale after 30 s without data. A `bbo` that changes nothing still takes a publisher sequence number and is published with no updates; see [Feed Validity](../../architecture/feed-validity.md).

### Recording history

| Before | Difference in archived segments |
| --- | --- |
| **2026-12-09** | Subscribed to legacy `l2Book` instead of `l2`, so depth below the top of book refreshed only about every 5.4 s (~5–12 s). |
| **2026-12-01** | The live stream also skipped `bbo` (sending a status update with no prices), so a live book moved only on ~5.4 s `l2Book` images while replay moved on every `bbo`. |

## Simulation

The simulator can match on receive time and on [venue time](../../concepts/execution-and-simulator-semantics.md#venue-time).

The [`Levels`](../../concepts/simulator-fill-model/level-venues.md) queue model uses
a book lead of 5 ms for perpetuals and spot and 0 ms for HIP-4 outcomes. A resting
order joins behind displayed size. Trades at its price consume that estimate first.
The model treats unexplained reductions as cancels and estimates how much was ahead.
A matching print within the lead replaces that estimate to avoid counting the
reduction twice.

On spot and perpetuals, best bid and offer (BBO) updates and trades from
the same block share an exchange timestamp. Within the 5 ms window, the
simulator [matches delayed trades](../../concepts/simulator-fill-model/level-venues.md#which-reduction-can-a-delayed-trade-explain)
to BBO reductions with that exact timestamp. The slower 20-level snapshots
can combine changes from several blocks, so their reductions use receipt
order. A trade without a block timestamp also uses receipt order.

HIP-4 outcomes receive only the slower snapshots. With a
[book lead of 0 ms](../../concepts/simulator-fill-model/level-venue-measurements.md#hyperliquid),
the simulator treats reductions as cancellations without waiting for a
delayed trade.

**Builder-dex fees:** a builder dex's perp pays the
[fee its deployer set](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/fees),
usually 3 bps maker and 9 bps taker, or a tenth of that in **growth mode**. The
simulator reads it from the recording. The recorder checks it at startup, so a
later change shows only after a restart. If part of the run was recorded before
Monte saved it, it changed during the run, or the run replays an external
or Tardis archive, the simulator warns and charges the standard 3 / 9 bps. Set
[`fees_bps`](../../reference/config-schema.md#fields) to choose the fees yourself.

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `hyperliquid_recorder`, run as `monte-recorder-hyperliquid.service`. Code: `crates/market_data/src/hyperliquid.rs` and `hyperliquid/l2.rs` (recorder, `l2` diff reconstruction, and live publishing; tests in `hyperliquid_tests.rs`), `crates/market_data/src/replay/hyperliquid.rs` (shared normalizer for replay and live publishing, including `bbo` application), and `crates/venues/src/hyperliquid/mod.rs` (naming and market definition).
- **Subscriptions:** `l2`, `bbo`, and `trades` for perps/spot; `l2` and `trades` for HIP-4 outcomes.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "hyperliquid",
    "binary": "hyperliquid_recorder",
    "instruments": [
      { "coin": "MON" },
      { "coin": "xyz:ANT" },
      { "coin": "@107" },
      { "coin": "#713380" }
    ]
  }
  ```

  For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS` (listing coins as Hyperliquid spells them, and nothing else). Editing the file hot-reloads new instruments without a restart.

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `HYPERLIQUID_WS_URL` | `wss://api.hyperliquid.xyz/ws` | Public WebSocket endpoint |
  | `HYPERLIQUID_INFO_URL` | `https://api.hyperliquid.xyz/info` | Info API for coin lookup at startup and on reload |

### Output

```text
MARKET_DATA_ROOT/hyperliquid/events/<coin>/YYYY/MM/DD/START_STOP.avro
```

- **Schema:** [hyperliquid_market_event.avsc](../../../crates/market_data/schemas/hyperliquid_market_event.avsc) (one event stream per coin).
- **Segments:** the first segment of a run starts at the recording start. Later segments cut over at even `SEGMENT_SECONDS` boundaries (default 900) from the Unix epoch (such as `:00`, `:15`, `:30`) without closing the websocket, so the first file after a start can be shorter than the interval. A file is created as `<segment_start_ns>.avro` and renamed to `<segment_start_ns>_<segment_end_ns>.avro` when closed, ending at the window boundary or, for a run's last file, at the recorder's stop. See [File names and discovery](../../reference/market-data-spec/README.md#file-names-and-discovery).
- **Publish before archive:** each message is published to the live stream before its archive row is built, so the live stream does not wait on it.
- **Backfill:** none; Hyperliquid is live-only.

::: details Book data options (measured 2026-12-09)
Measured live against `api.hyperliquid.xyz` on 2026-12-09 across `BTC`, `MON`, `@107`, and `xyz:NVDA`:

| Option | Used? | Levels / side | Cadence | Order counts (`n`) | Rate-limit cost | Notes |
| --- | --- | --- | --- | --- | --- | --- |
| **WS `l2`** (`{"type":"l2","c":...}`) | **Yes** | 20 | ~536–543 ms | Initial `s` venue snapshot only (`None` on diffs) | 1 WS sub / coin | Initial venue snapshot + diffs (`u` / raw-DEFLATE `c`); ~324 ms median age; works on main-dex, builder-dex, spot, and HIP-4 outcomes (merged book). |
| **WS `bbo`** (`{"type":"bbo","coin":...}`) | **Yes** *(perps & spot only)* | 1 (top) | Per-block on BBO change (~80–130 ms on BTC) | Yes | 1 WS sub / coin | Applied on top of the latest `L2Book` baseline so top of book moves every block. Disabled on HIP-4 outcomes because `bbo` omits complemented dual-side liquidity. |
| **Legacy WS `l2Book` (`fast: false`)** | No *(used before 2026-12-09)* | 20 | ~5–12 s (~5.4 s median in earlier recordings) | Yes | 1 WS sub / coin | Too stale for depth; replaced by WS `l2`. |
| **Legacy WS `l2Book` (`fast: true`)** | No | 5 | ~536 ms | Yes | 1 WS sub / coin | Same cadence as WS `l2` but truncated to 5 levels/side. |
| **REST `POST /info` `l2Book`** | No | 20 | ~500–600 ms (identical snapshots to WS `l2`) | Yes | Weight 2 / req out of 1,200/min/IP (shared with `/exchange`) | Polling at 500 ms costs 240 weight/min/coin (5 coins exhaust 100% of IP budget) and adds phase delay, HTTP RTT, and multi-second tail spikes (5.1 s on 2 of 40 calls). |
| **Non-validating node / third-party L2/L4 stream** | No | Full / configurable | Per-block (~80 ms) | Yes (L4 — Hyperliquid's name for an L3 order-by-order book) | Self-hosted or paid | Required if a strategy needs per-block depth or >20 levels. |
:::

### Venue documentation

- [Hyperliquid WebSocket subscriptions](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions)
