# Extended Order Entry

Live trading on Extended order-book perpetual and spot markets using Starknet SNIP-12 Poseidon / RFC 6979 Stark ECDSA signatures over REST with real-time order and trade updates over WebSocket, and no gas.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`EXTENDED.BTCUSDCP`, `market_name: "BTC-USD"`) and spot (`EXTENDED.BTCUSDC`, `market_name: "BTCSPOT-USD"`) · RFQ (Request-for-Quote) markets refused |
| **Transport** | REST (`POST /api/v1/user/order`, `DELETE /api/v1/user/order`, `POST /api/v1/user/order/massCancel`) + account WS (`/stream.extended.exchange/v1/account`; `extended-oe` worker) |
| **Auth & gas** | `X-Api-Key` (`api_key_env`) + Stark private key (`private_key_env`, SNIP-12 Stark ECDSA) · no gas |
| **Order types** | Limit `Gtc` (sent as `GTT`, Good-Til-Time, with 1 h expiry), post-only (`postOnly: true`), `Ioc` (`post_only` not required) |
| **Client order IDs** | Yes (`monte-<start_ms>-<seq>` URL-safe `externalId`; used for cancels and `cancelId` replaces) |
| **Native modify** | Yes (`price_change_mode: modify` via `cancelId` on new signed order; `rejected_modify_keeps_parent: false`, `modify_pipelining: None`) |
| **Fills** | Account WS `TRADE` events (and REST `/api/v1/user/trades` on reconnect recovery) |
| **Fees** | Reported per trade (`fills_report_fees: true`; fee config keys refused); signed upper bound from `GET /api/v1/user/fees` |
| **Position & margin** | Perps read position from `GET /api/v1/user/positions` (optional `leverage` set at startup); spot uses `spot/balances` minus `target_base_quantity` |
| **Startup** | Verifies market, `tick_size`, `l2Key`/`l2Vault`; cancels own market via `massCancel`; resting orders on another market stop startup |
| **Shutdown** | One `massCancel` for the market (if resting orders remain), clears DMS only after confirming no open orders, waits `shutdown_grace_secs` (`10` s) |
| **Dead-man switch** | Yes — `POST /api/v1/user/deadmanswitch` (`30` s countdown, refreshed every `10` s; cleared on graceful shutdown, left armed on fatal) |
| **Reconnect & recovery** | Rejects submits while reconnecting; indexes `open` + `history` venue IDs, replays missed trades, settles open/absent/`PendingCancel` orders, verifies perp position |
| **Market data** | [Extended Market Data](../market-data/extended.md) |

::: warning Watch out
- **Matching-engine modify rejects cancel the parent (`rejected_modify_keeps_parent: false`):** Extended's `cancelId` replace behaves differently depending on *where* a rejection happens:
  - **Synchronous local or REST reject** (other than `ReplacedOrderGone`): the request never reached the matching engine, so the parent stays resting (`CancelRejected(BatchRolledBack)` for the parent, `Rejected` for the child).
  - **Matching-engine reject** (such as a crossing `POST_ONLY_FAILED` arriving asynchronously on the account WS after REST `200 OK`): the matching engine cancels **both** the parent and the child. Pipelined modifies are disabled (`modify_pipelining: None`).
- **One account, one strategy:** the wallet lock claims the API key fingerprint, derived Stark public key, and `l2Vault` ID; startup refuses to run if open orders exist on any other market. Use a dedicated Extended sub-account per strategy.
- **Account-wide liquidation / negative equity is fatal:** any `LIQUIDATION`, `DELEVERAGE`, `FORCE_CLOSE`, `ACCOUNT_LIQUIDATION`, or `NEGATIVE_EQUITY` event on the account (even on another market) immediately triggers a fatal stop and `massCancel`. Recovery checks each open-order and history snapshot before requesting more data. It checks queued events on the original account WebSocket before reconnecting and monitors the replacement socket throughout settlement and the final switch refresh.
- **`Gtc` maps to 1-hour `GTT` (Good-Til-Time):** Extended requires an expiration timestamp on limit orders (capped at 90 days on mainnet, 28 days on Sepolia testnet), so Monte `Gtc` orders carry a 1-hour TTL and untouched quotes expire after 1 hour.
- **Live order entry not yet tested against funded credentials:** SNIP-12 signing is verified byte-for-byte against `x10xchange/python_sdk` test vectors and full lifecycle paths are tested against an in-process fake HTTP+WS server; live authenticated placement has not yet been run on mainnet/testnet.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Client order IDs** | Restart-unique, URL-safe `externalId` (`monte-<start_ms>-<seq>`) assigned before send; cancels address `DELETE /api/v1/user/order?externalId=<id>` |
| **Order types & TIF** | Limit `Gtc` -> `GTT` (Good-Til-Time, 1 h expiry — untouched quotes expire after 1 hour) and `Ioc` -> `IOC`; `post_only` sets `postOnly: true`; resting orders are not forced to be post-only |
| **Post-only** | Crossing post-only orders return `POST_ONLY_FAILED` (mapped to `PostOnlyWouldCross`) and count toward [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects) |
| **IOC** | Unfilled remainder maps to `Expired`, including an IOC that Extended ends as `REJECTED` with `NO_LIQUIDITY`; it is not counted as a submit rejection |
| **Modify** | `POST /api/v1/user/order` with `cancelId: <parent_external_id>` submits a new signed order under a fresh `externalId`. A synchronous local or REST reject (other than `ReplacedOrderGone`) never reaches the matching engine and keeps the parent resting (`CancelRejected(BatchRolledBack)` for parent, `Rejected` for child); once accepted into the matching engine, a matching-engine reject (such as crossing `POST_ONLY_FAILED`) cancels both parent and child (`rejected_modify_keeps_parent: false`) |
| **Price grid** | Startup checks `tick_size` is a positive integer multiple of `minPriceChange` (`price_tick`); off-tick orders are rejected locally without hitting the network |
| **Size & notional limits** | Whole steps of `minOrderSizeChange` (`size_step`), >= `minOrderSize`, and <= `maxLimitOrderValue` (when set); checked locally before signing (`order_rules.rs` uses `units_per_step`, matching simulation) |
| **Send times** | `send_start_ts` (immediately before HTTP dispatch, after signing) and `send_done_ts` (on HTTP reply) recorded on every submit, replace, cancel, and `massCancel` ([Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps)) |
| **Rate limits** | HTTP `429` (even with an empty body) and rate-limit error codes map to `RejectReason::RateLimited` -> strategy backoff |

## Fills and Fees

- **Account WebSocket (`/stream.extended.exchange/v1/account`):** delivers `ORDER` and `TRADE` events authenticated via `X-Api-Key` (15 s ping, 30 s silence timeout).
- **Acceptance:** REST `200 OK` records Extended's numeric `orderId`; WebSocket `ORDER` updates (`NEW`, `PARTIALLY_FILLED`, `FILLED`, `CANCELLED`, `EXPIRED`, `REJECTED`) and `TRADE` fills drive lifecycle transitions.
- **Fills:** from `TRADE` events (and REST `/api/v1/user/trades` during reconnect recovery), deduplicated by trade ID. Each fill reports price, quantity (validated finite and positive), `isTaker` (`Aggressive` vs `Passive`), and `fee` in quote units.
- **Order end:** `CANCELLED` maps to `PostOnlyWouldCross` if unaccepted with `POST_ONLY_FAILED`, `CancelAccepted` strictly when `cancel_requested` is set, and `Expired` otherwise.
- **Fees:** reported directly on every fill (`fills_report_fees: true`), so `maker_fee_bps` and `taker_fee_bps` are refused in config. Startup reads `GET /api/v1/user/fees` and signs orders with `max(maker, taker, 0)` because Starknet settlement requires an unsigned fee upper bound, clamping negative maker rebates to `0`.
- **Simulation default fees (Extended Tier 1):**

  | Market type | Maker / Taker bps | Notes |
  | --- | --- | --- |
  | Perpetual | `0.0` / `3.5` | RWA (Real-World Asset) perps are `1.5` bps taker on Extended (override via `fees_bps` if needed) |
  | Spot | `0.0` / `5.5` | Override via `fees_bps` in simulation spec for other fee tiers |

## Position and Margin

- **Perpetuals:** startup reads the account's position directly from `GET /api/v1/user/positions`. Optional `leverage` in config updates market leverage at startup via `PATCH /api/v1/user/leverage`.
- **Spot:** requires `target_base_quantity` in `runtime.json`; starting position is the spot base balance (`GET /api/v1/user/spot/balances`) minus `target_base_quantity` (see [Position At Startup](../../operations/live-strategies.md#position-at-startup)). Spot always trades at 1x.
- **Wallet balance telemetry:** perp reports `["USDC" ("deposited collateral"), instrument ("position")]`; spot reports `[base ("deposited"), "USDC" ("deposited")]`.
- **One account, one strategy:** wallet locks claim API key fingerprint, Stark public key, and `l2Vault` before startup cancels; `KeyUse::Unshared` prevents sharing keys across venues in a multi-venue strategy.

## Startup and Shutdown

Startup, before any order:

1. Claims API key and Stark public key wallet locks.
2. Fetches `GET /api/v1/info/markets`, resolves the market definition, refuses RFQ markets, and verifies `tick_size` is a positive integer multiple of `price_tick`.
3. Fetches `GET /api/v1/user/account/info`, reads `l2Key` and `l2Vault`, verifies the derived Stark public key matches `l2Key`, and claims the `l2Vault` wallet lock.
4. Fetches `GET /api/v1/user/fees` to obtain the non-negative `max(maker, taker, 0)` signed fee upper bound.
5. For perpetuals with `leverage` configured, calls `PATCH /api/v1/user/leverage`.
6. Lists open orders via `GET /api/v1/user/orders`: any open order on another market stops startup; cancels resting orders on this market via `POST /api/v1/user/order/massCancel` and confirms they cleared.
7. Seeds `seen_trade_ids` from `GET /api/v1/user/trades` so prior trade history is ignored on reconnect, then reads the starting [account position](../../operations/live-strategies.md#position-at-startup).
8. Opens the authenticated account WebSocket and arms the dead-man's switch (`30` s countdown, refreshed every `10` s). Arming and refresh failures stop trading. Ambiguous submit responses, including server errors, trigger reconciliation.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Sends `POST /api/v1/user/order/massCancel` for the market (if resting orders remain), clears DMS only after confirming no open orders, and waits for open orders to settle |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | `POST /api/v1/user/deadmanswitch` (`30` s countdown, refreshed every `10` s); cleared on graceful shutdown, left armed on fatal |
| **Fatal / drop sweep** | Sends best-effort `massCancel` for the market and leaves DMS armed as a backstop |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Local tick / size / notional check failure** | Reject | Rejected immediately without hitting REST (`InvalidPrice`, `InvalidSize`, `InvalidOrder`) |
| **Definitive REST reject** (e.g. `POST_ONLY_FAILED`, `OrderNotLive`, `429`) | Reject / Backoff | Maps to `RejectReason`; reverts `cancel_requested` on failed cancel or rolls back parent with `CancelRejected(BatchRolledBack)` on failed replace; `429` triggers strategy backoff |
| **Uncertain submit or replacement** | Recoverable until the reconnect deadline | Refreshes the dead-man switch during reconnect and settlement. Each poll merges buffered WebSocket trades with the latest REST page, deduplicates by trade ID and checks open orders and history for the external ID. A terminal WebSocket report can settle an order missing from REST. Recovery retains history reports for tracked orders even if they leave the REST page before the trades arrive. Recovery waits for trades to cover the highest `filledQty` reported by either source, including partial fills before cancellation. A `FILLED` order requires the full quantity. Comparisons allow rounding differences smaller than half a size step. The 60-second deadline includes REST reads, switch refreshes and the final re-arm. On timeout, attempts a market-wide cancellation and stops with the switch armed. |
| **WS disconnect, 30 s silence, or ambiguous cancel transport error** | Recoverable | Rejects new submits while reconnecting, reconnects account WS, fetches `open` + `history` to index venue IDs, replays missed trades, emits `CancelRejected` for still-open `PendingCancel` orders, `CancelAccepted` / `Rejected` / `Expired` for absent orders, and verifies perp position. Failed reads are retried |
| **Reconnect or its REST reads still failing after `60` s** | Fatal | Sends best-effort `massCancel` (DMS stays armed) and stops |
| **Malformed `ORDER`/`TRADE` WS JSON or non-finite/non-positive trade values** | Fatal | Sends best-effort `massCancel` and stops |
| **Unknown fill on strategy market** | Fatal | Sends best-effort `massCancel` and stops |
| **Account liquidation, ADL (Auto-Deleveraging), force-close, or negative equity (any market)** | Fatal | Checked before market filter; sends best-effort `massCancel` and stops |
| **Post-reconnect perp position mismatch** | Fatal | Sends best-effort `massCancel` and stops |

## Configuration

```json
{
  "strategy_id": "Strategy:extended_btc",
  "venue": {
    "type": "Extended",
    "instrument": "EXTENDED.BTCUSDCP",
    "market_name": "BTC-USD",
    "tick_size": 1.0,
    "max_order_quantity": 0.5,
    "max_order_quote_notional": 50000
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `EXTENDED.<ASSET>USDCP` for perps, `EXTENDED.<BASE>USDC` for spot |
| `market_name` | Yes | — | Extended native market name (`BTC-USD`, `BTCSPOT-USD`) |
| `tick_size` | Yes | — | Positive integer multiple of `minPriceChange` (`price_tick`) |
| `api_key_env` | No | `"EXTENDED_API_KEY"` | Env var holding the Extended `X-Api-Key` in `--secrets-env` |
| `private_key_env` | No | `"STRATEGY_PRIVATE_KEY"` | Env var holding the Stark private key hex in `--secrets-env` |
| `target_base_quantity` | Spot only | — | Required for spot live (`>= 0`); refused/ignored on perps |
| `leverage` | No | *(account default)* | Positive integer (`>= 1`) for perps; spot always trades at 1x |
| `network` | No | `"mainnet"` | `"mainnet"` or `"testnet"` (Sepolia) |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; unknown fields and fee keys (`maker_fee_bps`, `taker_fee_bps`) refused |

### Secrets & environment

| Variable | Default env name | Purpose |
| --- | --- | --- |
| Extended API key | `EXTENDED_API_KEY` | `X-Api-Key` header for private REST and account WebSocket (override via `api_key_env`) |
| Stark private key | `STRATEGY_PRIVATE_KEY` | Hex Stark private key for SNIP-12 order signing; derived public key must match `l2Key` (override via `private_key_env`) |

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/extended/`: `mod.rs` (market defs), `signing.rs` (SNIP-12 Poseidon + RFC 6979 Stark ECDSA), `units.rs`, `orders.rs`, `rest.rs`, `live.rs`, `order_entry_tests.rs` · runtime wiring: `crates/runtime/src/extended.rs`, `order_rules.rs` |
| Capabilities (`EXTENDED`) | `client_order_ids: true`, `modify: Supported { rejected_modify_keeps_parent: false, modify_pipelining: None }`, `fills_report_fees: true`, `cancel_all: true` (`massCancel` scoped to market) |
| Tests | SNIP-12 BUY/SELL SDK vectors in `signing.rs`; fake HTTP+WS server lifecycle, reject, replace rollback, reconnect, fatal, and balance tests in `order_entry_tests.rs` |

::: details SNIP-12 signing and nonces
- **Domain:** `StarknetDomain { name: "Perpetuals", version: "v0", chain_id: "SN_MAIN" | "SN_SEPOLIA", revision: 1 }`.
- **Order hash:** SNIP-12 Poseidon hash over `l2Vault`, synthetic/collateral Stark asset IDs and resolutions, BUY and fee amounts rounded up (`ROUND_UP`), SELL amounts rounded down (`ROUND_DOWN`), and `settlement_expiration = ceil(expiry_ms / 1000) + 14 days`.
- **Signature:** deterministic RFC 6979 Stark ECDSA over `starknet-curve` (`=0.6.0`) and `starknet-types-core` (`=0.2.4`), verified byte-for-byte against `x10xchange/python_sdk` BUY and SELL test vectors.
- **Order nonces:** monotonically incremented per order from a millisecond-seeded counter.
:::

::: details Checked live (as of 2026-12-11)
**Checked against live Extended mainnet:**
- Public REST market lookup (`GET /api/v1/info/markets`) and live WebSocket streams (`orderbooks`, `orderbooks?depth=1`, `publicTrades`) on `BTC-USD` and `BTCSPOT-USD`.

**Verified in unit and fake-server tests (not yet run with funded live credentials):**
- SNIP-12 Poseidon hashing and Stark ECDSA signatures (byte-for-byte against `x10xchange/python_sdk` BUY/SELL vectors).
- Startup foreign-market refusal, tick multiple and `l2Key` checks, submit/ack/fill, local rejects, `cancelId` replace and failed-replace rollback, REST `429` / WS `POST_ONLY_FAILED`, reconnect recovery (prior trade seeding, missed fills, `PendingCancel` settling, position mismatch fatal), cross-market liquidation fatal, graceful shutdown + DMS clear, and spot/perp balance formatting (`crates/venues/src/extended/order_entry_tests.rs`).
:::
