# Polymarket Order Entry

Live trading on Polymarket CLOB prediction-market outcome tokens using EIP-712 CLOB V2/V3 order signatures and L2 HMAC-SHA256 authentication over REST with real-time order and trade updates over the User WebSocket, and no gas on order placement or cancellation. Each instrument is a binary outcome share priced in `(0, 1)` USDC (settling to `$1` if the event occurs or `$0` otherwise), so Polymarket's taker fee scales with `price * (1 - price)` — peaking at `0.50` and shrinking toward zero near `0` or `1` where price certainty leaves little room for fee drag.

| | |
| --- | --- |
| **Products & IDs** | Binary and categorical prediction-market outcome tokens (`POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>`, `token_id: "<decimal_asset_id>"`) |
| **Transport** | REST (`POST /order`, `DELETE /order`, `DELETE /cancel-market-orders`) + authenticated User WS (`wss://ws-subscriptions-clob.polymarket.com/ws/user`; `polymarket-oe` worker) |
| **Auth & gas** | EVM private key (`private_key_env`, EIP-712 order signing) + L2 HMAC-SHA256 API credentials (`api_key_env`, `api_secret_env`, `api_passphrase_env`) · no gas for CLOB orders |
| **Order types** | Limit `Gtc`, post-only (`postOnly: true`), `Ioc` (`FAK`, Fill-and-Kill) (`post_only` not required) |
| **Client order IDs** | No (`POST /order` returns CLOB-assigned `orderID`; cancels address `orderID`) |
| **Native modify** | No (`price_change_mode: modify` refused; repricing uses cancel + submit) |
| **Fills** | User WS `trade` events (`MATCHED`, deduplicated across `CONFIRMED` and legacy `MINED`) and REST `GET /data/trades` on reconnect recovery |
| **Fees** | The market's own taker fee, read at startup from `GET /clob-markets/{condition_id}` (`fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Spot outcome shares: starting position is `CONDITIONAL` share balance (`GET /balance-allowance`) minus `target_base_quantity`; collateral is USDC/pUSD (`COLLATERAL`) |
| **Startup** | Verifies instrument, `token_id`, and `tick_size` against `/book` and `/markets/{condition_id}`; cancels own market via `/cancel-market-orders`; resting orders in another market stop startup |
| **Shutdown** | `DELETE /cancel-market-orders` scoped to `(condition_id, token_id)` (if resting orders remain); waits `shutdown_grace_secs` (`10` s) |
| **Dead-man switch** | `POST /v1/heartbeats` every `5` s unless `enable_heartbeats: false` |
| **Reconnect & recovery** | Rejects submits while reconnecting; reconnects User WS, cancels resting orders on the market, polls `GET /data/trades`, `GET /data/order/{id}`, and `CONDITIONAL` share balance until settled |
| **Market data** | [Polymarket Market Data](../market-data/polymarket.md) |

::: warning Watch out
- **No native modify or pre-ack cancels:** Polymarket CLOB cancels by the `orderID` returned from `POST /order` (`client_order_ids: false`) and has no native modify endpoint (`modify: Unsupported`). Use `price_change_mode: "cancel_then_submit"` on Quoters.
- **CLOB V2 & Protocol V2 (`ExchangeV3`) signing:** Polymarket permanently retired CLOB V1 in April 2026. The adapter signs CLOB V2 orders (domain `"Polymarket CTF Exchange"`, version `"2"`, CTF — Conditional Token Framework — Exchange V2 `0xE111180000d2663C0091e4f400237545B87B996B` / NegRisk — negative-risk multi-outcome adapter for mutually exclusive markets — V2 `0xe2222d279d744050d28e00520010520000310F59`), or ExchangeV3 (version `"3"`, `0xe3333700cA9d93003F00f0F71f8515005F6c00Aa`) when `use_exchange_v3: true`.
- **Smart wallets (`Proxy`, `GnosisSafe`, `Poly1271`):** For smart-contract or Deposit Wallets, set `signature_type` and `funder_address` explicitly; EOA (Externally Owned Account, standard private-key wallet) trading (`signature_type: "eoa"`, default) requires `funder_address` omitted or equal to the signing EOA.
- **On-chain settlement retries (`FAILED` trade status):** Polymarket NEX matches off-chain and settles on Polygon. `FAILED` is non-terminal (settlement can retry and later emit `CONFIRMED`, possibly with a new `transaction_hash`), so the adapter tracks each failed trade and ignores late `MATCHED` updates for it. Recovery requires `CONFIRMED` for each tracked failure before checking the balance. Opposing unsettled fills can otherwise cancel out.
- **Maximum pUSD allowance (effective Dec 29, 2026):** NEX rejects orders from wallets with a partial pUSD allowance even when it covers the order. Set maximum (`uint256::MAX`) pUSD approval on every exchange contract traded (`CTFExchange V2`, `NegRisk V2`, `ExchangeV3`).
- **Dynamic tick sizes:** Polymarket can change a market's tick size live (e.g. `0.01` -> `0.001` near `0.04`/`0.96`). Startup checks `tick_size` against `/book`; if the venue changes tick size mid-run, off-tick submits return `InvalidPrice`.
- **Live order entry not yet tested against funded credentials:** L1 `ClobAuth` and L2 HMAC-SHA256 signatures are verified byte-for-byte against `Polymarket/rs-clob-client-v2` test vectors and live `clob.polymarket.com` auth/WS endpoints, and full lifecycle/recovery paths are tested against an in-process fake HTTP+WS server; live authenticated placement has not yet been run with a funded Polygon wallet from an unblocked region.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Order IDs** | CLOB-assigned `orderID` returned synchronously by `POST /order`; cancels address `DELETE /order` (`{"orderID": ...}`) |
| **Order types & TIF** | Limit `Gtc` -> `"GTC"`, `Ioc` -> `"FAK"` (Fill-and-Kill, Polymarket's name for IOC); `post_only: true` sets `postOnly: true` on `GTC` (rejected locally on `FAK`) |
| **Post-only** | Crossing post-only orders return `"invalid post-only order: crosses book"` (mapped to `PostOnlyWouldCross`); `503` with `post_only_mode` during NEX restart windows also maps to `PostOnlyWouldCross` as a definitive reject |
| **IOC** | An unmatched `FAK` expires: refused with HTTP `400` (`no orders found to match with FAK order`) it emits `Expired`, not counted as a submit rejection; answered with `status: "unmatched"` or `"canceled"` it emits `Accepted` followed by `Expired`. A buy [spends the USDC](https://docs.polymarket.com/trading/place-orders) of its quantity at its limit price, so a fill below the limit brings more shares than ordered and can take the position past a limit by that much. The simulator fills only the quantity |
| **Modify** | Unsupported (`ModifySupport::Unsupported`); `Replace` requests are rejected locally with `InvalidOrder` |
| **Price grid** | Supports Polymarket's six tick sizes (`0.1`, `0.01`, `0.005`, `0.0025`, `0.001`, `0.0001`) with prices strictly in `(0, 1)`; off-tick or out-of-range prices are rejected locally (`InvalidPrice`) |
| **Size limits** | Must be aligned to `0.01`-share lots (`100` units/share) and `>= min_order_size` locally before signing (`InvalidSize`), matching `recorded_size_rules` in simulation |
| **Send times** | `send_start_ts` (immediately before HTTP dispatch, after EIP-712 signing) and `send_done_ts` (on HTTP reply) recorded on every submit, cancel, and cancel-all ([Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps)) |
| **Rate limits & restarts** | HTTP `429`, HTTP `425 Too Early` (NEX engine restart), and rate-limit responses map to `RejectReason::RateLimited` -> strategy backoff |

## Fills and Fees

- **User WebSocket (`wss://ws-subscriptions-clob.polymarket.com/ws/user`):** delivers authenticated `order` (`PLACEMENT`, `UPDATE`, `CANCELLATION`, including `INVALID` exchange removals) and `trade` (`MATCHED`, `CONFIRMED`, `FAILED`) events for the market's `condition_id` (10 s text `"PING"` / `"PONG"`, 30 s silence timeout).
- **Fills:** applied once per `(trade_id, venue_order_id)` on `MATCHED`/`CONFIRMED` (deduplicated across status updates and REST `GET /data/trades` reconciliation, never by `transaction_hash`). Both taker legs (`taker_order_id`) and maker legs (`maker_orders[]`) are matched against tracked orders. A taker fill is booked at the average price of the maker orders it matched, or at the trade's own price if their sizes do not add up to the fill.
- **Fees:** `fills_report_fees: true` (`maker_fee_bps` and `taker_fee_bps` are refused in live config). Maker fills record `fee_quote = 0.0` (maker rebates are paid out-of-band); taker fills record [the market's fee](https://docs.polymarket.com/trading/fees) `fee_quote = quantity * rate * (price * (1 - price))^exponent`, rounded to `0.00001` USDC for each maker order matched and then summed (peaking at `0.50` and tapering toward `0` and `1`). It is charged in USDC on top of the trade, so a BUY receives every share it bought. The `fee_rate_bps` on trades is deprecated and not the fee charged, so it is ignored. A builder's own taker fee is not included.
- **Simulation default fees:** `default_fee_bps` returns `None` for `POLYMARKET` because Polymarket's fee schedule is market-dependent and nonlinear in price; simulation specs must set `fees_bps.<instrument>.maker` / `fees_bps.<instrument>.taker` explicitly.

## Position and Margin

- **Spot outcome shares:** requires `target_base_quantity` in `runtime.json`. Starting position is the account's `CONDITIONAL` share balance (`GET /balance-allowance?asset_type=CONDITIONAL&token_id=...`, or `CONDITIONAL-V2` for a Protocol V2 position) minus `target_base_quantity` (see [Position At Startup](../../operations/live-strategies.md#position-at-startup)).
- **Wallet balance telemetry:** reports `[instrument ("deposited"), "USDC" ("deposited")]` via `GET /balance-allowance`.
- **One account, one strategy:** wallet locks claim the API key fingerprint, EOA signing address, and (when distinct) smart-wallet `funder_address`; `KeyUse::Unshared` prevents sharing keys across venues in a multi-venue strategy.

## Startup and Shutdown

Startup, before any order:

1. Claims API key, EOA signer, and (if distinct) funder account wallet locks.
2. Resolves `token_id` via `GET /book?token_id=...` and `GET /markets/{condition_id}`, verifying the canonical instrument ID, active order book (`!closed`, `!archived`), and configured `tick_size`.
3. Lists all open orders via `GET /data/orders`: cancels resting orders on this `token_id` via `DELETE /cancel-market-orders` and refuses to start if any order rests on another asset.
4. Reads the market's taker fee from `GET /clob-markets/{condition_id}`. A failed request stops startup after resting orders have been cancelled.
5. Seeds existing trade IDs from `GET /data/trades` and reads the starting `CONDITIONAL` share balance from `GET /balance-allowance`.
6. Opens and subscribes to the authenticated User WebSocket for `condition_id`.
7. When heartbeats are enabled, requires an accepted heartbeat before accepting orders. The timer covers all markets sharing the API key.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Sends `DELETE /cancel-market-orders` scoped to `(condition_id, token_id)` if resting orders remain; waits `shutdown_grace_secs` (`10` s) |
| **Dead-man switch** | `POST /v1/heartbeats` every `5` s unless `enable_heartbeats: false` |
| **Fatal / drop sweep** | Sends best-effort `DELETE /cancel-market-orders` for `(condition_id, token_id)` |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Local price / tick / size check failure** | Reject | Rejected immediately without hitting REST (`InvalidPrice`, `InvalidSize`, `InvalidOrder`) |
| **Definitive REST reject** (e.g. post-only cross, `503 post_only_mode`, `425 Too Early`, `429`) | Reject / Backoff | Maps to specific `RejectReason`; `429` and `425` trigger strategy backoff |
| **Heartbeat timeout** | Recovery or stop | Each heartbeat, including any ID retry, has a five-second deadline. A timeout blocks startup or resumption of trading. During trading it triggers recovery. If a slow request could have crossed the ten-second expiry threshold, the worker reconciles orders and fills before accepting another submit. |
| **Heartbeat ID mismatch** | Retry once | Retries with the ID returned by the venue. On reconnect, keeps the last ID and requires a successful heartbeat before resuming order entry. If that fails, stops trading. |
| **User WS disconnect or 30 s silence** | Recoverable | Rejects submits while reconnecting (`Reconnecting`), reconnects User WS with backoff (up to `60` s), reconciles missed fills (`GET /data/trades`) and open orders (`GET /data/order/{id}`), verifies `CONDITIONAL` share balance |
| **Reconnect timeout (`60` s)** | Fatal | Cancels market orders and stops |
| **Unknown placement or fill on strategy `token_id`** | Fatal | Cancels market orders and stops. This includes unknown maker orders identified by the configured API key on Mint/Merge trades, even when the taker trades the complementary token. |
| **Tracked trade reports `FAILED`** | Warning / Recovery | Non-terminal on NEX (may retry to `CONFIRMED`); triggers recovery after 90 s without confirmation. Recovery extends its normal 30 s settlement deadline to at least 90 s after the oldest pending failure. The extension covers retries after transient REST errors and the balance check after confirmation. Recovery stops if settlement remains unresolved at the deadline. |
| **Post-reconnect `CONDITIONAL` share balance mismatch** | Fatal | Cancels market orders and stops |

## Configuration

```json
{
  "strategy_id": "Strategy:polymarket_btc_up",
  "venue": {
    "type": "Polymarket",
    "instrument": "POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172",
    "token_id": "680365523289402212777539161929193033256950430613224179496882687630311948288",
    "tick_size": 0.01,
    "target_base_quantity": 0.0,
    "max_order_quantity": 100.0,
    "max_order_quote_notional": 100.0
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>` |
| `token_id` | Yes | — | 1–80 ASCII decimal digits (ERC-1155 outcome token ID / `asset_id`) |
| `tick_size` | Yes | — | Must match live `/book` `tick_size` (`0.1`, `0.01`, `0.005`, `0.0025`, `0.001`, or `0.0001`) |
| `target_base_quantity` | Live | — | Neutral outcome-share balance held when flat (`>= 0`) |
| `network` | No | `"mainnet"` | `"mainnet"` (Polygon 137) or `"amoy"` (80002) |
| `signature_type` | No | `"eoa"` | `"eoa"`, `"proxy"`, `"gnosis_safe"`, or `"poly1271"` |
| `funder_address` | Smart wallets | — | `0x...` funder/deposit wallet address; required when `signature_type != "eoa"` |
| `builder_code` | No | *(none)* (`0x00…00`) | Optional `0x`-prefixed 64-hex-char `bytes32` builder attribution code included in signed V2/V3 orders (`Order.builder`) |
| `use_exchange_v3` | No | `false` | Sign against Protocol V2 `ExchangeV3` (domain version `"3"`) instead of CTF Exchange V2 (`"2"`) |
| `enable_heartbeats` | No | `true` | Send `POST /v1/heartbeats` every 5 s |
| `api_key_env` | No | `"POLYMARKET_API_KEY"` | Env var holding `POLY_API_KEY` UUID |
| `api_secret_env` | No | `"POLYMARKET_API_SECRET"` | Env var holding L2 HMAC base64 secret |
| `api_passphrase_env` | No | `"POLYMARKET_API_PASSPHRASE"` | Env var holding `POLY_PASSPHRASE` |
| `private_key_env` | No | `"STRATEGY_PRIVATE_KEY"` | Env var holding the EVM signing private key hex |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order share cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order USDC notional cap; fee keys (`maker_fee_bps`, `taker_fee_bps`) refused |

### Secrets & environment

| Variable | Default env name | Purpose |
| --- | --- | --- |
| EVM private key | `STRATEGY_PRIVATE_KEY` | Signs EIP-712 CLOB V2/V3 orders (`private_key_env`) |
| CLOB API key | `POLYMARKET_API_KEY` | L2 `POLY_API_KEY` header and `owner` field (`api_key_env`) |
| CLOB API secret | `POLYMARKET_API_SECRET` | URL-safe base64 HMAC-SHA256 key (`api_secret_env`) |
| CLOB API passphrase | `POLYMARKET_API_PASSPHRASE` | L2 `POLY_PASSPHRASE` header (`api_passphrase_env`) |

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/polymarket/`: `mod.rs` (market defs), `signing.rs` (EIP-712 V2/V3 + Poly1271 + L1/L2 HMAC), `units.rs`, `rest.rs`, `orders.rs`, `live.rs`, `order_entry_tests.rs` · runtime wiring: `crates/runtime/src/polymarket.rs`, `order_rules.rs` |
| Capabilities (`POLYMARKET`) | `client_order_ids: false`, `modify: Unsupported`, `fills_report_fees: true`, `cancel_all: true` (`DELETE /cancel-market-orders`) |
| Tests | L1 `ClobAuth` & L2 HMAC SDK vectors in `signing.rs`; fake HTTP+WS lifecycle, startup foreign-market refusal, `CancelAll`, reconnect reconciliation, and request-timing tests in `order_entry_tests.rs` |

::: details EIP-712 signing & rounding
- **Domain:** `EIP712Domain { name: "Polymarket CTF Exchange", version: "2" | "3", chainId: 137 | 80002, verifyingContract }`.
- **Contracts:** CTF Exchange V2 `0xE111180000d2663C0091e4f400237545B87B996B`, NegRisk CTF Exchange V2 `0xe2222d279d744050d28e00520010520000310F59`, ExchangeV3 `0xe3333700cA9d93003F00f0F71f8515005F6c00Aa`.
- **Signed struct:** `Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)` (`expiration` travels in the JSON body only).
- **Rounding:** matches `ROUNDING_CONFIG` in `Polymarket/py-clob-client-v2` (0.01-share lot grid, 6-decimal raw atoms for both USDC/pUSD and outcome tokens).
:::

::: details Checked live (as of 2026-12-12)
**Checked against live Polymarket mainnet:**
- Public REST market lookup (`GET /book`, `GET /markets/{condition_id}`) and live WebSocket market stream (`book`, `price_change`, `last_trade_price`).
- Authenticated L1 `ClobAuth` (`POST /auth/api-key`), L2 HMAC-SHA256 reads (`GET /balance-allowance`, `GET /data/orders`, `GET /data/trades`), and authenticated User WebSocket connection (`wss://ws-subscriptions-clob.polymarket.com/ws/user`).

**Verified in unit and fake-server tests (live `POST /order` not yet run from an unblocked region):**
- L1 `ClobAuth` EIP-712, L2 HMAC-SHA256, and EIP-712 V2/V3/Poly1271 order signatures (vector and independent raw-Keccak256 digest checks).
- Startup market/tick validation, foreign-market refusal, resting-order cleanup, submit/accept/fill/dedup, local price/size rejects, post-only cross reject, `CancelAll`, graceful shutdown cancel, reconnect fill/order/balance reconciliation, ambiguous submit recovery, fatal sweeps, and request timing (`crates/venues/src/polymarket/order_entry_tests.rs`).
:::
