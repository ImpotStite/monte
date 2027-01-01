# HelloTrade Order Entry

Live trading on HelloTrade, an exchange that matches orders off chain and settles trades
on Monad (chain 143). It lists cross-margin perpetuals: one shared balance backs every
position. Each order is a message signed with the strategy's wallet key and sent over a
WebSocket, with no gas. Order updates and fills come back on the same WebSocket as
execution reports.

| | |
| --- | --- |
| **Products & IDs** | Cross-margin perpetuals (`HELLOTRADE.BTCUSDCP`, `BTC`) |
| **Transport** | Trading WebSocket, with REST at startup and in recovery (`hellotrade-oe` worker) |
| **Auth & gas** | Strategy wallet key, signing EIP-712 messages (`HelloVault` domain) · no gas |
| **Order types** | Limit `Gtc`, post-only, `Ioc` (`post_only` not required) |
| **Client order IDs** | Yes (trader order ID, centiseconds since 2026; pre-ack cancels supported) |
| **Native modify** | No (`price_change_mode: modify` refused at startup) |
| **Fills** | Execution reports (`Executed`) |
| **Fees** | Not reported by HelloTrade (`fills_report_fees: false`). Uses configured `maker_fee_bps` / `taker_fee_bps`, defaults `0` / `4` |
| **Position & margin** | Cross margin, `leverage` required (caps order margin reservation); starting position read from account |
| **Startup** | `cancelAll` on own instrument; resting orders on another instrument stop startup |
| **Shutdown** | One signed `cancelAll` for the instrument (`shutdown_grace_secs`: `10` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Reconnects and cancels every order (`cancelAll`). Settles open orders from `historic/orders` and checks the position |
| **Market data** | [HelloTrade Market Data](../market-data/hellotrade.md) |

::: warning Watch out
- **A reconnect cancels every order.** After a lost or silent connection, the worker cancels all orders on the instrument and settles them before taking new ones. It stops if it cannot reconnect within 60 s, or if the account's position does not match the fills.
- **Apply an invite code before the first run.** Fund the wallet in HelloTrade and apply the code first, or login fails with `4015`. Some regions are refused (`region_restricted`).
- **A fill can be taken back.** HelloTrade cancels a trade whose on-chain settlement fails, usually seconds later, and the position moves back. See [Fills and Fees](#fills-and-fees).
- **Recorded fees can differ from what you paid.** Execution reports carry no fee, so Monte charges the configured fees, or the tier-0 defaults of `0` / `4` bps. Rebates that higher tiers receive the next day never appear in post-trade.
- **The real rate limit is tighter than the docs say:** about 20 requests per 2 s in production (errors `4029` / `4035`). Monte does not pace requests. A refusal (`rate_limited`) makes the strategy back off.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Trader order IDs** | Chosen before sending, and never reused across restarts (centiseconds since 2026). Cancels name them |
| **Pre-ack cancels** | Supported. The worker holds such a cancel until HelloTrade has processed the placement, so it cannot arrive first |
| **Modify** | Refused (`price_change_mode: modify`). HelloTrade's `replaceOrder` keeps the old order's IDs, but the order manager needs separate ones for parent and child ([Modify](../../glossary.md#orders)) |
| **Post-only** | HelloTrade cancels an order that would cross, and Monte reports it as a rejection. It counts toward the [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects) |
| **Price grid** | Read from the public `instruments` channel at startup. `tick_size` must land on it, and a price with too many decimals is rejected, never rounded |
| **Size & notional limits** | Quantity precision, minimum size and quantity increment are read at startup. See [Size limits](#size-limits) |
| **Rate limits** | Monte does not pace requests. See [Rate limits](#rate-limits) |

### Size limits

- **Minimum value:** orders worth under 5 USDC are not sent. HelloTrade would refuse
  them (`4101`).
- **Reducing orders** (orders that shrink an existing position) are sized by the
  increment and the minimum size, as in simulation.
- **Unsupported increments:** the increment must be a unit fraction, such as 0.1 or
  0.01. Others (such as `0.3`) fail startup.

### Rate limits

| Source | Limit |
| --- | --- |
| HelloTrade's docs | 20 requests per rolling 1 s, and 3,000 signed requests per rolling 5 min. Cancels get 2× |
| Observed in production | About 20 requests per 2 s |

A request over the limit is refused (`4029`, `4035`) and reported as `rate_limited`. The
strategy then [backs off](../../architecture/prod-strategy-architecture.md#rate-limits).

## Fills and Fees

- **Execution reports** drive each order. `Add` (or the first fill) accepts it, `Executed` reports a fill, and `Cancelled` ends it. If HelloTrade cancels an order we did not ask it to, it is reported as `Expired`. One example is self-trade prevention (STP), which stops us trading with ourselves.
- **Cancelled trades:** a fill is not final when it is reported. HelloTrade settles trades on chain, and [cancels a trade whose settlement fails](https://docs.hello.trade/developer-tools/websocket-api/execution-reports), usually seconds later.
  - *Position:* if a 0.01 BTC sell fills and is then cancelled, the position goes back up by 0.01 BTC.
  - *Order book:* nothing changes. An order still open keeps resting with the quantity it had left.
  - *Output files:* the reversal is a `fill_reversed` row in `responses.csv` and a warning in the strategy log. The original `fill` row stays in `fills.csv`, and so do its fill count, volume, and markouts.
- **Fees:** execution reports carry no fee (`fills_report_fees: false`). Monte computes each fill's `fee_quote` from `maker_fee_bps` (default `0`) and `taker_fee_bps` (default `4`), which match tier 0 (`default_fee_bps` in `crates/venues/src/fees.rs`). Higher-tier next-day rebates do not show in post-trade.
- **Old fee keys are refused:** rename `maker_fee_rate` and `taker_fee_rate` to `*_bps` and multiply by 10,000.

## Position and Margin

- **Leverage:** startup sets `leverage` (a whole number, such as `5` for 5x) with a signed REST `update_leverage`, before the session opens. A value above `maxLeverage` stops startup. If the account holds a position, startup waits until the account summary shows the new leverage.
- **Margin reservation:** each order sets aside `notional / leverage` of free collateral. So `free collateral * leverage` caps the total value the strategy can hold and quote. An order over that is rejected (`4100 Insufficient margin`). The reservation does not move the cross-margin liquidation price.
- **Starting position:** read from the account (`GET /account_summary`); see [Position At Startup](../../operations/live-strategies.md#position-at-startup).

## Startup and Shutdown

Startup, before any order:

1. Lists open orders over REST (`open_orders`).
2. If any rest on this instrument, sends one signed `cancelAll` for it on a separate session, then reads the list again. Any order on another instrument stops startup, after this instrument's orders are canceled.
3. Reads instrument parameters and sets `leverage`.
4. Reads starting [account position](../../operations/live-strategies.md#position-at-startup).
5. Opens the authenticated trading WebSocket session.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | One signed `cancelAll` for the instrument (`targetScope: Instrument`). Each order ends on its `Cancelled` report |
| **Shutdown grace** | `shutdown_grace_secs` (default `10` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | Cancels every order on the instrument (`cancelAll` on the socket, or on a new session if disconnected) |

- An order whose placement is unanswered at shutdown gets its own cancel once HelloTrade
  acknowledges it.
- An error reply to `cancelAll` is fatal, which cancels everything again.

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Rate limits** (`4029`, `4035`) | Backoff | Reported as `rate_limited`, so the strategy backs off |
| **Insufficient margin** (`4100`) | Reject | The order is rejected: there is not enough free collateral to reserve `notional / leverage`. That happens when notional exceeds `free collateral * leverage` |
| **Auth `4015` / `region_restricted`** | Startup failure | The wallet has no invite code, or the host is in a region HelloTrade does not allow |
| **Lost or silent connection** | Recoverable | Reconnects, cancels everything and settles. See [below](#recovering-from-a-disconnect) |
| **Cancelled trade** (`TradeCancel`: a trade already reported as a fill failed to settle) | Handled | Takes the fill back out of position, PnL, and fees, like an opposite fill, and trades on. Fatal if the trade is not a fill this run reported, or its side or quantity does not fit that fill |
| **Unknown fill** (of an order this run did not place) | Fatal | Sends `cancelAll` for the instrument and stops |
| **Liquidation** (HelloTrade closes our position for lack of margin) | Fatal | Sends `cancelAll` for the instrument and stops |
| **Orderless error** (an error message with no `trader_order_id` tying it to an order) | Fatal | Sends `cancelAll` for the instrument and stops |

### Recovering from a disconnect

The worker:

1. Rejects placements it had not sent yet, and refuses new submits as `Reconnecting`.
2. Reconnects, retrying for up to 60 s, and sends `cancelAll`.
3. Settles each open order from `historic/orders`. An order missing from it needs
   [another check](#orders-that-never-arrived).
4. Checks that the position matches the fills.

If any of that fails, the strategy stops.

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

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | Just before and just after writing the signed message to the WebSocket. A cancel held until its order's placement reply starts when it is sent, not when it was requested |
| `answer_observed_ts` | When the worker had the API reply or execution report |
| `venue_ts` | An execution report's `eventTimestamp`. None for an error reply, or for what recovery settles over REST |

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
