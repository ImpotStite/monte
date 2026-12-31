# Polymarket Order Entry

Live trading on Polymarket, a prediction market. Each instrument is a share in one
outcome of an event. A share pays `$1` if that outcome happens and `$0` if not, so it
trades at a price in `(0, 1)` USDC. Shares are tokens on the Polygon blockchain, but
Polymarket matches orders off-chain in a central limit order book (CLOB), so placing or
canceling an order costs no gas. Orders go over REST. Order updates and fills come back on
a private stream, the User WebSocket.

Trading needs two kinds of credential. The wallet key signs every order
(EIP-712; Polymarket calls wallet signatures L1). An API key signs every private request (HMAC-SHA256, which Polymarket calls L2).

| | |
| --- | --- |
| **Products & IDs** | Binary and categorical prediction-market outcome tokens (`POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>`, `token_id: "<decimal_asset_id>"`) |
| **Transport** | REST (`POST /order`, `DELETE /order`, `DELETE /cancel-market-orders`) + authenticated User WS (`wss://ws-subscriptions-clob.polymarket.com/ws/user`; `polymarket-oe` worker) |
| **Auth & gas** | EVM private key (`private_key_env`, EIP-712 order signing) + L2 HMAC-SHA256 API credentials (`api_key_env`, `api_secret_env`, `api_passphrase_env`) · no gas for CLOB orders |
| **Order types** | Limit `Gtc`, post-only (`postOnly: true`), `Ioc` (`FAK`, Fill-and-Kill) (`post_only` not required) |
| **Client order IDs** | No, so no pre-ack cancels. `POST /order` returns Polymarket's own `orderID`, and cancels name it |
| **Native modify** | No (`price_change_mode: modify` refused; repricing uses cancel + submit) |
| **Fills** | User WS `trade` events, plus REST `GET /data/trades` in recovery. Each trade counts once, though it is reported at several stages (`MATCHED`, `CONFIRMED`, legacy `MINED`) |
| **Fees** | The market's own taker fee, read at startup from `GET /clob-markets/{condition_id}` (`fills_report_fees: true`; fee config keys refused) |
| **Position & margin** | Outcome shares held (`CONDITIONAL` balance from `GET /balance-allowance`) − `target_base_quantity`. Collateral is USDC/pUSD (`COLLATERAL`) |
| **Startup** | Verifies instrument, `token_id`, and `tick_size` against `/book` and `/markets/{condition_id}`; cancels own market via `/cancel-market-orders`; resting orders in another market stop startup |
| **Shutdown** | `DELETE /cancel-market-orders` for our outcome only (`condition_id`, `token_id`) if orders remain; waits `shutdown_grace_secs` (`10` s) |
| **Dead-man switch** | `POST /v1/heartbeats` every `5` s unless `enable_heartbeats: false` |
| **Reconnect & recovery** | Refuses new orders, cancels resting orders on the market, and checks orders, trades and share balance until they agree. Then reconnects the User WS |
| **Market data** | [Polymarket Market Data](../market-data/polymarket.md) |

::: warning Watch out
- **Approve the maximum pUSD allowance before trading.** An allowance is how much of a token a contract may take from your wallet. Since Dec 29, 2026, Polymarket's matching engine (NEX) rejects orders from a wallet with a partial pUSD allowance, even one that covers the order. Set `uint256::MAX` on every exchange contract you trade on (`CTFExchange V2`, `NegRisk V2`, `ExchangeV3`).
- **Set the wallet type if you do not trade from a plain wallet.** For a smart-contract or Deposit Wallet (`Proxy`, `GnosisSafe`, `Poly1271`), set `signature_type` and `funder_address` explicitly. For a standard private-key wallet, or EOA (Externally Owned Account; `signature_type: "eoa"`, the default), leave `funder_address` out or set it to that wallet's own address.
- **Use `price_change_mode: "cancel_then_submit"` on Quoters.** Polymarket cannot modify an order (`modify: Unsupported`). It also cannot cancel one before it returns the `orderID` (`client_order_ids: false`).
- **A fill can fail to settle and then succeed.** Polymarket matches off-chain, then settles on Polygon. A trade marked `FAILED` may be retried and confirmed later, so Monte keeps the fill and [waits for confirmation](#failed-trades).
- **The tick size can change while you trade,** for example from `0.01` to `0.001` when the price nears `0.04` or `0.96`. Startup checks `tick_size` against `/book`. If it changes later, orders off the new tick are refused (`InvalidPrice`).
- **Sign for the right exchange contract.** Polymarket retired CLOB V1 for good in April 2026. Monte signs for CLOB V2 by default, or for ExchangeV3 when `use_exchange_v3: true`. See [Exchange contracts](#exchange-contracts).
- **Live order entry has not been tested with a funded wallet.** Signatures match the `Polymarket/rs-clob-client-v2` test vectors byte for byte (L1 `ClobAuth` and L2 HMAC-SHA256), and signing in was checked against the live `clob.polymarket.com` auth and WebSocket endpoints. Tests cover the full lifecycle and recovery against a fake HTTP and WebSocket server. No live order has been placed yet with a funded Polygon wallet from an unblocked region.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Order IDs** | Polymarket assigns the `orderID` and returns it in the reply to `POST /order`. Cancels name it: `DELETE /order` (`{"orderID": ...}`) |
| **Order types & TIF** | Limit `Gtc` -> `"GTC"`, `Ioc` -> `"FAK"` (Fill-and-Kill, Polymarket's name for IOC). `post_only: true` sets `postOnly: true` on `GTC` and is rejected locally on `FAK` |
| **Post-only** | An order that would cross is refused (`"invalid post-only order: crosses book"`, reported as `PostOnlyWouldCross`). See [below](#post-only-while-the-engine-restarts) for engine restarts |
| **IOC** | Whatever does not fill expires. A buy can bring more shares than ordered. See [below](#ioc-orders) |
| **Modify** | Unsupported (`ModifySupport::Unsupported`); `Replace` requests are rejected locally with `InvalidOrder` |
| **Price grid** | Six tick sizes (`0.1`, `0.01`, `0.005`, `0.0025`, `0.001`, `0.0001`), with prices strictly in `(0, 1)`. Other prices are rejected locally (`InvalidPrice`) |
| **Size limits** | Whole steps of `0.01` shares (`100` units/share) and `>= min_order_size`. Checked before signing (`InvalidSize`), matching `recorded_size_rules` in simulation |
| **Rate limits & restarts** | HTTP `429`, HTTP `425 Too Early` (the engine is restarting), and rate-limit responses are reported as `RateLimited`, so the strategy [waits before sending more](../../architecture/prod-strategy-architecture.md#rate-limits) |

#### Post-only while the engine restarts

Around a restart of NEX, Polymarket's matching engine, an order can be refused with HTTP
`503` and `post_only_mode`. This is a definite refusal, reported as `PostOnlyMode`
rather than `PostOnlyWouldCross`: the venue is refusing every order that would trade
at once, including IOC orders, so a strategy cannot hedge or flatten there until it
ends. Both are [expected rejects](../../concepts/order-management.md#rejects).

#### IOC orders

- **Nothing to trade with:** the order is reported as `Expired`.
  - Refused with HTTP `400` (`no orders found to match with FAK order`): only `Expired`, and it does not count as a rejected order.
  - Answered with `status: "unmatched"` or `"canceled"`: `Accepted`, then `Expired`.
- **A buy can overshoot your position limit.** It [spends a fixed amount of USDC](https://docs.polymarket.com/trading/place-orders): its quantity times its limit price. If it fills below the limit, the same money buys more shares than ordered, and the position can pass a limit by that much. For example, a buy of 100 shares at `0.50` spends 50 USDC, which buys 125 shares at `0.40`. The simulator fills only the quantity ordered.

#### Exchange contracts

The signature names the contract that will settle the order. "CTF" is the Conditional
Token Framework, which defines outcome tokens. "NegRisk" (negative risk) contracts handle
events with several outcomes of which only one can happen.

| Contract | When | Signing domain | Address |
| --- | --- | --- | --- |
| CTF Exchange V2 | Default | `"Polymarket CTF Exchange"`, version `"2"` | `0xE111180000d2663C0091e4f400237545B87B996B` |
| NegRisk V2 | Default, for NegRisk markets | Same | `0xe2222d279d744050d28e00520010520000310F59` |
| ExchangeV3 (Protocol V2) | `use_exchange_v3: true` | Same, but version `"3"` | `0xe3333700cA9d93003F00f0F71f8515005F6c00Aa` |

## Fills and Fees

- **User WebSocket (`wss://ws-subscriptions-clob.polymarket.com/ws/user`):** reports on our orders and trades in one market (`condition_id`). The worker sends the text `"PING"` every 10 s, expects `"PONG"`, and treats the connection as lost after 30 s of silence.
  - `order` events: `PLACEMENT`, `UPDATE` and `CANCELLATION`, including orders the exchange removed as `INVALID`.
  - `trade` events: `MATCHED`, `CONFIRMED` and `FAILED`.
- **Fills:** recorded at the first `MATCHED` or `CONFIRMED`. Later status updates and REST `GET /data/trades` do not count it again. Fills are told apart by `(trade_id, venue_order_id)`, never by `transaction_hash`.
- **Which side was ours:** Monte looks for its orders on both the taker side (`taker_order_id`) and the maker side (`maker_orders[]`). A taker fill is recorded at the average price of the maker orders it matched, or at the trade's own price if their sizes do not add up to the fill.
- **Maker fees:** zero (`fee_quote = 0.0`). Maker rebates are paid separately and not recorded.
- **Taker fees:** [the market's fee](https://docs.polymarket.com/trading/fees), `fee_quote = quantity * rate * (price * (1 - price))^exponent`. It is highest at a price of `0.50` and falls toward zero near `0` and `1`. It is rounded to `0.00001` USDC for each maker order matched, then summed.
  - It is charged in USDC on top of the trade, so a BUY receives every share it bought.
  - `fee_rate_bps` on trades is deprecated and is not the fee charged, so Monte ignores it.
  - A builder's own taker fee is not included. A builder is an app that sends orders to Polymarket and tags them with its code.
- **Fees cannot be configured live.** Because fills carry fees (`fills_report_fees: true`), config refuses `maker_fee_bps` and `taker_fee_bps`.
- **Simulation fees must be set by hand.** Fees differ by market and are not proportional to price, so there is no default (`default_fee_bps` returns `None` for `POLYMARKET`). Set `fees_bps.<instrument>.maker` / `fees_bps.<instrument>.taker` in the simulation spec.

## Position and Margin

- **Spot outcome shares:** requires `target_base_quantity` in `runtime.json`, the number of shares you hold when flat. The starting position is the account's share balance minus that amount (see [Position At Startup](../../operations/live-strategies.md#position-at-startup)). The balance comes from `GET /balance-allowance?asset_type=CONDITIONAL&token_id=...`, or `CONDITIONAL-V2` for a Protocol V2 position.
- **Wallet balance telemetry:** reports `[instrument ("deposited"), "USDC" ("deposited")]` via `GET /balance-allowance`.
- **One account, one strategy:** the wallet lock covers the API key (by fingerprint), the signing wallet's address, and the smart wallet's `funder_address` when that is different. A strategy trading several venues cannot reuse one of these keys on another venue (`KeyUse::Unshared`).

## Startup and Shutdown

Startup, before any order:

1. Locks the API key, the signing wallet and, if different, the funder account, so that no other strategy can use them.
2. Looks up `token_id` (`GET /book?token_id=...` and `GET /markets/{condition_id}`). Checks the instrument ID, that the market is open (`!closed`, `!archived`), and `tick_size`.
3. Lists all open orders (`GET /data/orders`). Cancels those on this `token_id` (`DELETE /cancel-market-orders`), and refuses to start if any rests on another asset.
4. Reads the market's taker fee from `GET /clob-markets/{condition_id}`. If this fails, startup stops, but the old orders have already been canceled.
5. Reads the starting share balance (`CONDITIONAL`, `GET /balance-allowance`). Reads recent trades (`GET /data/trades`) and remembers their IDs, so that old trades are not counted as new fills.
6. Opens the User WebSocket and subscribes to `condition_id`.
7. If heartbeats are enabled, sends one and requires Polymarket to accept it before taking orders. The timer covers every market traded with the same API key.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Sends `DELETE /cancel-market-orders` scoped to `(condition_id, token_id)` if resting orders remain; waits `shutdown_grace_secs` (`10` s) |
| **Dead-man switch** | `POST /v1/heartbeats` every `5` s unless `enable_heartbeats: false` |
| **Fatal / drop sweep** | Sends best-effort `DELETE /cancel-market-orders` for `(condition_id, token_id)` |

## Failures and Recovery

**Reject** in this table means that only that one request is refused.

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Local price / tick / size check failure** | Reject | Refused immediately, nothing sent (`InvalidPrice`, `InvalidSize`, `InvalidOrder`) |
| **Definitive REST reject** (e.g. post-only cross, `503 post_only_mode`, `425 Too Early`, `429`) | Reject / Backoff | Reported with its specific `RejectReason`; `429` and `425` make the strategy back off |
| **Heartbeat timeout** | Recovery or stop | While trading, triggers recovery. During startup or recovery, blocks trading. See [Heartbeats](#heartbeats) |
| **Heartbeat ID mismatch** | Retry once | Retries with the ID Polymarket returned. See [Heartbeats](#heartbeats) |
| **User WS disconnect or 30 s silence** | Recoverable | Refuses new orders (`Reconnecting`), cancels resting orders, and checks orders, trades and balance. See [below](#recovering-from-a-disconnect) |
| **Reconnect timeout (`60` s)** | Fatal | Cancels market orders and stops |
| **Unknown placement or fill on strategy `token_id`** | Fatal | Cancels market orders and stops. Includes some trades in the opposite outcome; see [below](#unknown-fills-on-the-opposite-outcome) |
| **Tracked trade reports `FAILED`** | Warning / Recovery | Waits for confirmation, and starts recovery after 90 s without it. See [below](#failed-trades) |
| **Post-reconnect `CONDITIONAL` share balance mismatch** | Fatal | If it remains at the recovery deadline, cancels market orders and stops |

### Recovering from a disconnect

The worker refuses new orders until recovery ends:

1. Cancels our resting orders on the market.
2. Reads missed trades (`GET /data/trades`) and asks what happened to each open order
   (`GET /data/order/{id}`).
3. Checks that no orders remain and that the `CONDITIONAL` share balance matches the fills.
   It repeats these checks until everything agrees. If that takes longer than 30 s, or
   longer when a [trade has failed](#failed-trades), the strategy stops.
4. Opens a new User WS, retrying with growing delays for up to `60` s.
5. If heartbeats are enabled, sends one and requires it to be accepted.

### Heartbeats

Polymarket cancels our orders if heartbeats stop, so a late one means that our orders may
already be gone.

- **Timing:** each heartbeat, including any retry with a new ID, has a five-second
  deadline. The registration expires after ten seconds.
- **Timeout while trading:** triggers recovery. If a slow request could have crossed the
  ten-second expiry, the worker checks orders and fills before accepting another submit.
- **Timeout during startup or recovery:** trading does not start or resume.
- **ID mismatch:** each heartbeat carries the ID from the last one. If Polymarket expects a
  different ID, the worker retries once with the one it returns. A reconnect keeps the last
  ID, and needs a successful heartbeat before orders resume. If that fails, the strategy
  stops trading.

### Failed trades

`FAILED` is not final on NEX. Settlement can be retried and later report `CONFIRMED`,
possibly with a new `transaction_hash`. Until then:

- The worker tracks each failed trade and ignores late `MATCHED` updates for it.
- After 90 s without confirmation, recovery starts.
- Recovery needs `CONFIRMED` for every failed trade before it checks the balance. Without
  this, an unsettled buy and an unsettled sell could cancel out and hide the problem.
- Recovery normally allows 30 s to settle. With a failed trade, it allows at least 90 s
  from the oldest one still pending. The extra time also covers retries after temporary
  REST errors and the balance check after confirmation.
- If settlement is still unresolved at the deadline, the strategy stops.

### Unknown fills on the opposite outcome

Polymarket can match two buyers of opposite outcomes by creating new shares (Mint), or two
sellers by destroying a pair (Merge). The taker in such a trade traded the other token, but
the maker order can still be ours. The worker checks for this using the configured API key.
A maker order of ours that it does not recognize is fatal, like any other unknown fill.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Source |
| --- | --- |
| `send_start_ts` / `send_done_ts` | `send_start_ts` just before the REST request, after EIP-712 signing. `send_done_ts` stays empty: the HTTP client returns only with the response |
| `answer_observed_ts` | When the worker had the REST reply or User WebSocket `order` / `trade` |
| `venue_ts` | `match_time_micro` on a trade (or `matchtime` / `timestamp`), and `timestamp` on an order. None for a REST reply or local check |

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
