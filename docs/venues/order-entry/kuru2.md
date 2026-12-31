# KURU2 Order Entry

Live trading on Kuru's second-generation on-chain spot protocol on Monad (chain 143), sending EIP-712 intents via Kuru Relay by default or direct on-chain transactions.

| | |
| --- | --- |
| **Products & IDs** | Monad spot pairs (`KURU2.MONUSDC`, `market_address`) · up to 62 resting slots per account/market |
| **Transport** | `relay` (default): Relay WS (`kuru2-relay-<n>` per key) · `direct`: `eth_sendRawTransactionSync` |
| **Auth & gas** | `relay`: EIP-712 intents from delegated trading key (Relay pays gas) · `direct`: wallet txs (wallet pays gas) |
| **Order types** | Packed resting orders (`replaceBySlotPacked`) and `IOC` (`batch`) (`post_only` not required) |
| **Client order IDs** | No (cancels name book order ID after ack; no pre-ack cancels) |
| **Native modify** | Post-only Quoters only (in-place `replaceBySlotPacked`; crossing cancels old order) |
| **Fills** | Maker: `KURU2` live market-data stream · Taker: tx receipt |
| **Fees** | Reported on stream/receipt · default sim fees: `1` / `2` bps |
| **Position & margin** | Spot (`target_base_quantity` required); funds live in AccountCore (`0x2641...670e`) |
| **Startup** | Cancels all 62 slots in own market; refuses unauthorized signer or inactive market |
| **Shutdown** | Packed cancel per order (`5` s grace); Relay runs post-expiry sweep |
| **Dead-man switch** | None (relies on process liveness + alerting) |
| **Reconnect & recovery** | Lost Relay reply settled from chain (~12 s, never resent); `kuru2-reconcile` checks slots + balance via Multicall3 |
| **Market data** | [KURU2 Market Data](../market-data/kuru2.md) (**required in `feeds`** — source of maker fills and slot freeing) |

::: warning Watch out
- **`feeds` must include the strategy's own `KURU2` instrument:** maker fills and slot freeing come from the `KURU2` live stream, not the venue; validation refuses a config without it.
- **Two distinct keys + own root account required for Relay:** owner key funds AccountCore and grants off-host; trading key (`STRATEGY_PRIVATE_KEY`) holds no funds and must be onboarded (`kuru2_onboard`) with `venue.account_id` set to the owner's root. Any grant/revocation advances the authorization epoch and stops a running strategy (`StaleAuthorizationEpoch`).
- **Independent `RECONCILE_RPC_URL` required by default:** a second `https://` host reconciles all 62 slots and base balance via Multicall3; persistent divergence stops the strategy fatally (pass `--disable-kuru2-reconcile` to opt out).
- **Refused post-only modify cancels the old order:** `replaceBySlotPacked` still deletes the old order when the replacement would cross, resting nothing.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison) · Relay internals: [KURU2 Order Entry Through Kuru Relay](../../architecture/kuru-relay.md).

## Orders

| Aspect | Behavior |
| --- | --- |
| **Resting orders & cancels** | Packed into one `replaceBySlotPacked` per batch across 62 per-account slots ([Order Slots](../../architecture/kuru-relay.md#order-slots)). Replaced orders reuse their slot in the same op; otherwise a slot is reused only once off the book with no unsettled tx naming it |
| **IOC** | Market's native `batch` with `tif = IOC` |
| **Post-only** | Crossing post-only rejects with `post-only order would cross` without reverting the batch |
| **Modify** | Post-only Quoters only: in-place `replaceBySlotPacked` (1 call, 2 orders: cancel + place). Crossing replacement still deletes the old order and rests nothing. If the old order already left the book, its cancel is answered as already filled (it waits for its fill) and the new order still rests. Non-post-only orders cancel and re-place |
| **Order IDs** | Cancels name the book's order ID (known only after ack); no client order IDs. Cancelling an order already off the book rejects with `order already filled` (no send if known gone) |
| **Cancel-all** | None (cancels go as packed ops) |
| **Local pre-send rejects** | Off chain tick, below market minimum (10 USDC on every market), or no free slot — rejected before sending while the rest of the batch still sends |
| **Order caps** | Optional `max_order_quantity` and `max_order_quote_notional` |

## Fills and Fees

- **Taker fills:** from the transaction receipt, with the fill's share of the taker fee.
- **Maker fills:** from the `KURU2` live market-data stream, with the maker fee (also frees filled slots — why `feeds` must include the strategy's own instrument).
- **Fill IDs:** `kuru2:<tradeId>` from either source.
- **Default simulation fees:** `1` bps maker / `2` bps taker (`default_fee_bps` in `crates/venues/src/fees.rs`).

## Position and Margin

- **Spot:** `target_base_quantity` is required; see [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **AccountCore custody:** funds live in AccountCore (`0x264123a9B96Cc1193944cC25C188f1bD3dFa670e`), not the wallet; see [Funding and Account](#funding-and-account).
- **Authorization epoch:** every grant or revocation on a root advances its epoch, which every intent signs. Reverts with `StaleAuthorizationEpoch` stop the strategy until restarted.

## Startup and Shutdown

Startup, before any order:

1. Reads market scales, minimum notional, and resolves account; refuses inactive market, unauthorized signer, or `tick_size` off chain tick.
2. Locks both key and account (`kuru2-<chain>-account-<id>`).
3. **Relay only:** verifies signer is EIP-7702 delegated, reads wallet's last intent nonce and account's authorization epoch, and logs in (using `account_id` as `uid` for the 250 req/s account rate limit).
4. Reads all 62 order slots and cancels any occupied slot in one `replaceBySlotPacked` (on Relay, this nonce also fences off any in-flight intents from a prior run).

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Packed cancel per order (`5` s grace). **Relay** ends with a post-expiry sweep of all 62 slots once the run's last intent expires ([Shutdown Sweep](../../architecture/kuru-relay.md#shutdown-sweep)) |
| **Dead-man switch** | None (relies on process liveness + alerting) |
| **Fatal error** | **Relay:** cancelled by the shutdown sweep after last intent expires · **Direct:** no sweep (orders stay resting until next start) |
| **Key revocation** | Revoking a trading key does not cancel orders; shutdown and startup cancels do |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Retryable Relay refusal (`RATE_LIMITED`, etc.)** | Retry | Retried up to 3 times (expired token re-logs in once); persistent Relay or direct refusal is fatal |
| **Lost Relay reply or receipt without intent log** | Chain-settled | Settled from chain, never resent (Relay does not deduplicate); key pauses sends meanwhile (~12 s). Failed intent rejects immediately and verifies non-execution after expiry (fatal if it ran). See [Lost Replies](../../architecture/kuru-relay.md#lost-replies), [Reading Receipts](../../architecture/kuru-relay.md#reading-receipts), [Failures](../../architecture/kuru-relay.md#failures) |
| **Rate limits (Relay)** | Account limit | Login with `account_id` as `uid` grants 250 req/s (vs. 1 req/s per wallet) |
| **Out of gas (`direct`)** | Reject | Reverts and pays full gas limit; orders report `transaction reverted: out of gas in a nested call` (see [Gas](#gas)) |
| **`StaleAuthorizationEpoch`** | Fatal | Root grant/revocation occurred; restart to read new epoch |
| **In-run reconciliation divergence (`kuru2-reconcile`)** | Fatal | Mismatch in 62 slots (`getOrderId`) or AccountCore base balance persisting across 5 confirmation reads (20 s), 3 consecutive `RECONCILE_RPC_URL` failures, or thread exit triggers graceful shutdown (opt out via `--disable-kuru2-reconcile`). Each read keeps its Multicall3 block height: a persistent-mismatch fatal reason says how many distinct heights the confirmation reads covered and how many reads this run repeated or went below the highest height |

## Configuration

```json
{
  "strategy_id": "Strategy:kuru2_monusdc",
  "venue": {
    "type": "Kuru2",
    "instrument": "KURU2.MONUSDC",
    "tick_size": 0.000001,
    "market_address": "0xc9dE998e272d59a19CEA3783C8dd44f87A86405D",
    "order_entry": "relay",
    "account_id": 12345,
    "target_base_quantity": 10000,
    "max_order_quantity": 2000,
    "max_order_quote_notional": 50
  }
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `market_address` | Yes | — | Market's OrderBook proxy address (matches recorded instruments; `symbol` not needed) |
| `tick_size` | Yes | — | Whole multiple of chain tick (e.g. `0.000001` on MON/USDC) |
| `order_entry` | No | `"relay"` | `"relay"` or `"direct"`; old `KURU2_ORDER_ENTRY` env var fails startup |
| `account_id` | Relay | Signer's root (`direct`) | Owner key's AccountCore root account ID (number); refused if missing on Relay |
| `target_base_quantity` | Yes | — | Base balance held when flat |
| `gas` | No | See [Gas](#gas) | `direct` only (`packed_base`, `packed_per_op`, `ioc`; refused with `relay`) |
| `max_fee_per_gas_gwei` | No | `eth_gasPrice` + 25% (≤ 500) | `direct` only (refused with `relay`) |
| `max_priority_fee_per_gas_gwei` | No | `2` | `direct` only (refused with `relay`) |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap; unknown fields rejected |

### Order Entry Mode

- **`relay` (default):** EIP-712 intents signed by a `KuruTradingWallet` trading key; Kuru Relay broadcasts and pays gas. Receipts polled from `RPC_URL`. Each trading key keeps 1 call in flight (add keys in `KURU2_ADDITIONAL_TRADING_KEYS` for more concurrency).
- **`direct`:** strategy key sends its own transactions and pays gas.

### Secrets and Environment

In `secrets.env`:

| Variable | Default | Meaning |
| --- | --- | --- |
| `STRATEGY_PRIVATE_KEY` | Required | Trading key ([which key](#funding-and-account)). Override with `private_key_env` |
| `RPC_URL` | Required | Primary `https://` Monad JSON-RPC endpoint (non-`https://` refused) |
| `RECONCILE_RPC_URL` | Required (unless `--disable-kuru2-reconcile`) | Independent second `https://` Monad JSON-RPC host for Multicall3 slot + balance reconciliation |
| `KURU2_RECONCILE_INTERVAL_SECS` | `30` | Reconciliation interval in seconds (`1`–`300`) |
| `KURU2_ADDITIONAL_TRADING_KEYS` | *(none)* | `relay` only; comma-separated extra onboarded trading keys (1 in-flight call each) |
| `KURU_RELAY_URL` | By chain | Relay base URL (mainnet 143 / testnet 10143; WS is same host over `wss`) |
| `KURU_RELAY_DEADLINE_SECS` | `10` | Signed intent validity window |
| `KURU_CHAIN_ID` | From `eth_chainId` | Chain to sign for; selects Relay URL and deployment |
| `KURU_RECEIPT_POLL_LIMIT` | `256` | Max pending receipts polled per round |
| `KURU2_PACKED_BASE_GAS` | `420000` | `direct` only; overrides `venue.gas.packed_base` |
| `KURU2_PACKED_OP_GAS` | `100000` | `direct` only; overrides `venue.gas.packed_per_op` |
| `KURU2_IOC_GAS` | `600000` | `direct` only; overrides `venue.gas.ioc` |
| `MAX_FEE_PER_GAS_WEI` | `500` gwei cap | `direct` only; overrides `venue.max_fee_per_gas_gwei` |
| `MAX_PRIORITY_FEE_PER_GAS_WEI` | `2` gwei tip | `direct` only; overrides `venue.max_priority_fee_per_gas_gwei` |

### Gas

With `direct`, Monad charges the gas limit, not gas used. Configure in `venue` (env vars above override when set); refused with `relay`:

```json
"venue": {
  "type": "Kuru2",
  "order_entry": "direct",
  "gas": { "packed_base": 420000, "packed_per_op": 100000, "ioc": 600000 },
  "max_priority_fee_per_gas_gwei": 2
}
```

| Field | Default | Meaning |
| --- | --- | --- |
| `gas.packed_base` | `420,000` | Base gas limit for `replaceBySlotPacked` before its orders |
| `gas.packed_per_op` | `100,000` | Added per order (a post-only reprice = 1 call, 2 orders) |
| `gas.ioc` | `600,000` | Gas limit for an IOC |
| `max_fee_per_gas_gwei` | `eth_gasPrice` + 25% (≤ 500 gwei) | Total gas price cap |
| `max_priority_fee_per_gas_gwei` | `2` gwei (≤ `max_fee_per_gas`) | Tip; cannot exceed `max_fee_per_gas_gwei` (or 500 gwei default) |

- Running out of gas reverts, pays the whole limit, and places no orders. Lower limits only as far as `eth_estimateGas` plus headroom allows (new price levels and multi-maker crossing orders cost more).

### Keys and Accounts

See [Keys And Accounts](../../architecture/kuru-relay.md#keys-and-accounts) for internals:

- **Owner key:** owns the AccountCore root account; deposits, withdraws, and grants off-host.
- **Trading key** (`STRATEGY_PRIVATE_KEY` + `KURU2_ADDITIONAL_TRADING_KEYS`): separate EOA delegated to `KuruTradingWallet` with `TRADE` permission; holds no funds or MON. Must differ from owner key.
- **One root per strategy:** do not share a root via subaccounts (grants cover all subaccounts, share rate limits, and any grant/revocation stops all strategies on the root).

### Onboarding

Run once per trading key off the trading host. Use a hardware wallet for the owner.

1. Deposit into AccountCore with the owner key (first deposit creates the root account).
2. On a trusted administration host, set `umask 077` and create a private directory outside all checkouts. Put `RPC_URL`, `KURU2_OWNER_ADDRESS`, and `STRATEGY_PRIVATE_KEY` in `$HOME/.config/monte/onboard.env`. Preview with the reviewed binary using `kuru2_onboard --secrets-env "$HOME/.config/monte/onboard.env"`.
3. Stop strategies using this root. For each new signer, choose a positive grant
   lifetime under your account policy. Run the same command with
   `--submit --expiry-days "$DAYS"`. The tool prints EIP-712 typed data.
4. Use the owner's hardware wallet to review the chain ID, verified AccountCore
   contract, owner, signer, TRADE permission, nonce, expiry and five-minute
   signature deadline. Compare them against independently approved values.
   Reject blind signing. Paste the 65-byte signature as hex at the prompt.
   The tool checks the signer and sends the grant and any required delegation
   through Relay. A signature is usable until its deadline. Keep it private.
5. Check the receipt and permissions. Record the account ID, public signer,
   expiry and renewal date in the private control repo. Remove the temporary
   file after verification. Expiry does not cancel resting orders. Schedule
   rotation and a restart before expiry.

Existing grants are unchanged. Running the tool for an already authorized and
delegated key does not renew its expiry. Revoke old grants through the reviewed account
owner interface and verify the signer can no longer trade. Do not export an
owner key for onboarding. Review previously exported keys with the account
owner and migrate custody before reuse.

- Use fresh trading keys for rotation. Delegations to another contract are refused. Optional overrides: `KURU_RELAY_URL`, `KURU_ACCOUNT_CORE`, `KURU_TRADING_WALLET_DELEGATE`.
- **Rotating:** stop strategy → onboard new key → revoke old key with owner → restart. **Retiring:** stop → revoke → withdraw with owner.

### Funding and Account

- Deposit into AccountCore (`0x264123a9B96Cc1193944cC25C188f1bD3dFa670e`) before first run; strategy never deposits. Signer must pass `isAuthorizedAccountSignerById` with `TRADE`.

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/kuru/mod.rs` (direct `eth_sendRawTransactionSync`, poller), `crates/venues/src/kuru/v2/` ([Code Map](../../architecture/kuru-relay.md#code-map)), `crates/venues/src/kuru2/packed.rs`, `crates/runtime/src/bot/kuru_live.rs`, `crates/runtime/src/bot/kuru_reconcile.rs`, `crates/runtime/src/bin/kuru2_onboard.rs` |
| Threads | `kuru2-relay-<n>` (1/trading key, 1 intent in flight) + `kuru2-reconcile` ([Intent Nonces](../../architecture/kuru-relay.md#intent-nonces-and-ordering), [Several Trading Keys](../../architecture/kuru-relay.md#several-trading-keys)) |
| Intent kinds | `wallet.execute_replace_by_slot_packed` (resting/cancels), `wallet.execute_batch` (IOCs) |
| Out-of-gas tracing | Monad reports OOG only in the nested call and bare reverts above; adapter traces the call tree on bare reverts |
| Capabilities (`KURU2`) | `client_order_ids: false`, post-only modify only (`rejected_modify_keeps_parent: false`), `cancel_all: false` (Relay `wallet.execute_cancel_all` is opt-in and only answers `BROADCAST`) |
