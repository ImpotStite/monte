# HelloTrade Order Entry

Live trading on HelloTrade cross-margin perpetuals on Monad (chain 143) using EIP-712 signed messages over WebSocket, with no gas.

| | |
| --- | --- |
| **Products & IDs** | Cross-margin perpetuals (`HELLOTRADE.BTCUSDCP`, `BTC`) |
| **Transport** | Trading WS + REST startup (`hellotrade-oe` worker) |
| **Auth & gas** | EIP-712 (`HelloVault` domain) signed with strategy wallet key · no gas |
| **Order types** | Limit `Gtc`, post-only, `Ioc` (`post_only` not required) |
| **Client order IDs** | Yes (trader order ID, centiseconds since 2026; pre-ack cancels supported) |
| **Native modify** | No (`price_change_mode: modify` refused at startup) |
| **Fills** | Execution reports (`Executed`) |
| **Fees** | Not reported by venue (`fills_report_fees: false`; configured `maker_fee_bps` / `taker_fee_bps`, defaults `0` / `4`) |
| **Position & margin** | Cross margin, `leverage` required (caps order margin reservation); starting position read from account |
| **Startup** | `cancelAll` own instrument; resting orders on another instrument stop startup |
| **Shutdown** | One signed `cancelAll` for the instrument (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Reconnects, sends `cancelAll`, settles open orders from `historic/orders`, verifies position |
| **Market data** | [HelloTrade Market Data](../market-data/hellotrade.md) |

::: warning Watch out
- **A reconnect cancels every order:** after a lost or silent connection the worker cancels all orders on the instrument and settles them before taking new submits. It stops if it cannot reconnect within 60 s or the account's position does not match the fills.
- **Invite code and region restrictions:** fund the wallet in HelloTrade and apply an invite code first, or auth fails with `4015`. Some regions are refused (`region_restricted`).
- **Execution reports carry no fee:** fills are charged configured (or tier-0 default `0` / `4` bps) fees; higher-tier next-day rebates never appear in post-trade.
- **Effective rate limit is tighter than docs:** ~20 req / 2 s in production (errors `4029` / `4035`), with no local pacing; rejections trigger strategy backoff via `rate_limited`.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Trader order IDs** | Chosen before send (centiseconds since 2026, never reused across restarts); cancels name it, enabling pre-ack cancels. The worker holds such a cancel until HelloTrade has processed the placement, so it cannot arrive first |
| **Modify** | Refused (`price_change_mode: modify`): HelloTrade's `replaceOrder` keeps the old order's IDs, incompatible with the order manager's separate parent/child ([Modify](../../glossary.md#orders)) |
| **Post-only** | Crossing post-only orders are cancelled by HelloTrade and reported as rejections (counted toward [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects)) |
| **Price grid** | Precision read from public `instruments` channel at startup; `tick_size` must land on price grid (excess decimals rejected, never rounded) |
| **Size & notional limits** | Quantity precision, minimum size, and quantity increment read at startup; reducing orders (orders that shrink an existing position) are sized by increment + min size (matching simulation). Orders worth under 5 USDC are not sent (`4101`). Non-unit-fraction increments (e.g. `0.3`) fail startup |
| **Send times** | `send_start_ts` and `send_done_ts` around WS write ([Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps)); a cancel waiting on placement reply is timed when sent |
| **Rate limits** | No local pacing. Docs: 20 req / rolling 1 s and 3,000 signed req / rolling 5 min (cancels 2×); production effective limit ~20 req / 2 s. Over-limit (`4029`, `4035`) maps to the `rate_limited` [backoff](../../architecture/prod-strategy-architecture.md#rate-limits) |

## Fills and Fees

- **Execution reports:** `Add` (or first fill) accepts the order; `Executed` reports fills; `Cancelled` ends it (unrequested cancels such as STP — self-trade prevention — map to `Expired`).
- **Cancelled trades:** a fill is not final when it is reported. HelloTrade settles trades on chain, and [cancels a trade whose settlement fails](https://docs.hello.trade/developer-tools/websocket-api/execution-reports), usually seconds later. For example, if a 0.01 BTC sell fills and is then cancelled, the position goes back up by 0.01 BTC. The order book does not change: an order still open keeps resting with the quantity it had left. The reversal is a `fill_reversed` row in `responses.csv` and a warning in the strategy log. The original `fill` row stays in `fills.csv`, and so do its fill count, volume, and markouts.
- **Fees:** execution reports carry no fee (`fills_report_fees: false`). Each fill's `fee_quote` is computed from `maker_fee_bps` (default `0`) and `taker_fee_bps` (default `4`), matching tier 0 (`default_fee_bps` in `crates/venues/src/fees.rs`). Higher-tier next-day rebates do not show in post-trade.
- **Legacy keys refused:** `maker_fee_rate` and `taker_fee_rate` are rejected (rename to `*_bps` and multiply by 10,000).

## Position and Margin

- **Cross margin:** `leverage` (whole number, e.g. `5` for 5x) is set via signed REST `update_leverage` before session open; exceeding `maxLeverage` stops startup. When holding a position, startup waits until account summary reflects the new leverage.
- **Margin reservation:** `free collateral * leverage` caps the total notional the strategy can hold and quote — each order reserves `notional / leverage` of free collateral (exceeding it rejects with `4100 Insufficient margin`), without moving the cross-margin liquidation price.
- **Starting position:** read from the account (`GET /account_summary`); see [Position At Startup](../../operations/live-strategies.md#position-at-startup).

## Startup and Shutdown

Startup, before any order:

1. Lists open orders via REST `open_orders`; any order on another instrument stops startup.
2. Sends one signed `cancelAll` for the instrument on its own session and re-reads the account.
3. Reads instrument parameters and sets `leverage`.
4. Reads starting [account position](../../operations/live-strategies.md#position-at-startup).
5. Opens the authenticated trading WebSocket session.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | One signed `cancelAll` for the instrument (`targetScope: Instrument`); each order ends on its `Cancelled` report. Unanswered placements cancel individually once acked. An error reply to `cancelAll` is fatal (re-cancels everything) |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | Cancels every order on the instrument (`cancelAll` on socket, or on a new session if disconnected) |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (`4029`, `4035`) | Backoff | `rate_limited` → strategy backoff |
| **Insufficient margin** (`4100`) | Reject | Order rejection when notional exceeds `free collateral * leverage` (not enough free collateral to reserve `notional / leverage`) |
| **Auth `4015` / `region_restricted`** | Startup failure | Missing invite code on wallet / disallowed host region |
| **Lost or silent connection** | Recoverable | Rejects unsent placements, refuses new submits as `Reconnecting`, reconnects (retrying for up to 60 s), sends `cancelAll`, settles each open order from `historic/orders` (see [Orders that never arrived](#orders-that-never-arrived)), and verifies the position. Fatal if any of that fails |
| **Cancelled trade** (`TradeCancel`: a trade already reported as a fill failed to settle) | Handled | Takes the fill back out of position, PnL, and fees, like an opposite fill, and trades on. Fatal if the trade is not a fill this run reported, or its side or quantity does not fit that fill |
| **Unknown fill** (of an order this run did not place) | Fatal | Sends `cancelAll` for the instrument and stops |
| **Liquidation** | Fatal | Sends `cancelAll` for the instrument and stops |
| **Orderless error** (a WS error frame with no `trader_order_id` tying it to an order) | Fatal | Sends `cancelAll` for the instrument and stops |

### Orders that never arrived

If the connection drops just after Monte sends an order, the order may never
reach HelloTrade. The order history does not show it, but the history also
lags by several seconds, so a missing order proves nothing.

Every signed request carries a nonce, a number HelloTrade
[accepts only once per wallet](https://docs.hello.trade/developer-tools/nonce-and-rate-limits).
Monte sends another `cancelAll`, signed with the missing order's own nonce. It
succeeds even when there is nothing to cancel:

| Reply | Meaning | What Monte does |
| --- | --- | --- |
| `massCanceled` (success) | HelloTrade never accepted the order, and now never can | Rejects the order as `not_sent` and carries on |
| `4002` (invalid nonce) | The order probably arrived and used the nonce | Waits for the order history |
| Any other error | Unknown | Waits for the order history |
| No reply within 2 s | Unknown | Reconnects, then waits for the order history |
| The connection drops first | Unknown | Reconnects and tries the nonce again |

Monte tries one missing order per second, which stays under the rate limit.
If the history still does not show the order after 30 s, the strategy stops.

## Configuration

```json
{
  "strategy_id": "Strategy:hellotrade_btc",
  "venue": {
    "type": "HelloTrade",
    "instrument": "HELLOTRADE.BTCUSDCP",
    "tick_size": 0.5,
    "native_id": "BTC",
    "leverage": 5,
    "max_order_quantity": 0.01,
    "max_order_quote_notional": 1000
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `native_id` | Yes | — | HelloTrade symbol (`BTC` for `HELLOTRADE.BTCUSDCP`), matching recorded instruments |
| `tick_size` | Yes | — | Must land on instrument price grid |
| `leverage` | Yes | — | Whole number ≤ `maxLeverage` |
| `network` | No | `"mainnet"` | `"mainnet"` or `"testnet"` (staging) |
| `maker_fee_bps` | No | `0` | Tier-0 default; old `maker_fee_rate` refused |
| `taker_fee_bps` | No | `4` | Tier-0 default; old `taker_fee_rate` refused |
| `private_key_env` | No | `STRATEGY_PRIVATE_KEY` | Wallet key in `--secrets-env` (cannot be shared with another venue) |
| `shutdown_grace_secs` | No | `10` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; unknown fields rejected |

### Account & funding

- Fund the wallet in HelloTrade first (adapter never deposits), apply an invite code, and run from an allowed region.

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/hellotrade/`: `live.rs`, `live/recovery.rs`, `orders.rs` (`cancel.rs`, `settle.rs`), `instrument.rs`, `signing.rs`, `market.rs`, `tests.rs` |
| Endpoints (`HelloTradeNetwork`) | Mainnet: `wss://api.app.hello.trade/ws`, `https://api.app.hello.trade/api` · Testnet (staging): `api.staging.hello.trade` |
| EIP-712 signing | Domain `HelloVault` v1: mainnet chain `143` / `0xe52B14240514E7A05DddA336cFF0D99ce8bB7230`; testnet chain `10143` / `0xfA6fcb77ACA7F941861F8Ee0Fb40662A5B28B77b` |
| Capabilities (`HELLOTRADE`) | `client_order_ids: true`, `modify: Unsupported`, `fills_report_fees: false`, `cancel_all: true` (`cancel_all_of` marks covered orders so `Cancelled` ends them as `CancelAccepted`) |

::: details Live tests & checked-live status
Live-gated (`#[ignore]`) tests in `crates/venues/src/hellotrade/tests.rs`:
- `live_deployment_accepts_our_authentication_signature`
- `live_deployment_takes_our_signed_orders_and_cancels`
- `live_deployment_round_trips_an_order_through_the_venue`
- `live_deployment_rejects_a_crossing_post_only_order`
- `live_deployment_shares_nonces_between_orders_and_cancel_all` (pins the nonce rule behind [Orders that never arrived](#orders-that-never-arrived); on mainnet on 2026-12-29 both reuses got `4002`, with an unfunded wallet, so the second order was refused for margin rather than accepted)
- `live_deployment_reports_each_order_a_cancel_all_removes` (pins per-order `Cancelled` reports on mainnet `cancelAll`)

Real orders have traded live through this adapter; treat the tests above as the record (no separate dated checklist is kept).
:::
