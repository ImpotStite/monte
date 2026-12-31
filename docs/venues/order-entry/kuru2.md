# KURU2 Order Entry

Live trading on KURU2, the second version of Kuru's spot exchange. Its order book is a
set of smart contracts on Monad (chain 143). By default we sign each request as a
message (an **intent**), and a service called Kuru Relay puts it on chain and pays the
gas. Orders can also go straight to the chain from our own wallet (`direct`). Answers
come from the chain: a transaction's receipt settles our requests, and the KURU2 market
data stream reports fills of our resting orders.

| | |
| --- | --- |
| **Products & IDs** | Monad spot pairs (`KURU2.MONUSDC`, `market_address`) · up to 62 resting orders per account in each market |
| **Transport** | `relay` (default): Kuru Relay's websocket, one worker per key (`kuru2-relay-<n>`) · `direct`: `eth_sendRawTransactionSync` |
| **Auth & gas** | `relay`: intents signed by a trading key (EIP-712), Relay pays gas · `direct`: wallet transactions, wallet pays gas |
| **Order types** | Resting orders (`replaceBySlotPacked`) and `IOC` (`batch`) (`post_only` not required) |
| **Client order IDs** | No. A cancel needs the book's order ID, so it must wait for the ack (no pre-ack cancels) |
| **Native modify** | Post-only Quoters only (in-place `replaceBySlotPacked`) · a modify that would cross still cancels the old order |
| **Fills** | Maker: `KURU2` live market data stream · Taker: transaction receipt |
| **Fees** | Reported on the stream or receipt · default simulation fees: `1` / `2` bps |
| **Position & margin** | Spot (`target_base_quantity` required) · funds sit in Kuru's AccountCore contract (`0x2641...670e`), not the wallet |
| **Startup** | Cancels all 62 slots in its own market · refuses an unauthorized signer or inactive market |
| **Shutdown** | Packed cancel per order (`5` s grace) · Relay then runs a final sweep once every intent has expired |
| **Dead-man switch** | None (relies on process liveness + alerting) |
| **Reconnect & recovery** | A lost Relay reply is settled from the chain (~12 s) and never resent · `kuru2-reconcile` checks slots and balance during the run |
| **Market data** | [KURU2 Market Data](../market-data/kuru2.md) (**required in `feeds`**: the source of maker fills and slot freeing) |

::: warning Watch out
- **Include the strategy's own `KURU2` instrument in `feeds`.** Fills of our resting orders, and the news that an order slot is free again, come only from that live stream. Validation refuses a config without it.
- **With Relay, use two separate keys and give each strategy its own root account.** The owner key holds the funds in AccountCore and grants permission, and stays off the trading host. The trading key (`STRATEGY_PRIVATE_KEY`) holds no funds. It must be onboarded (`kuru2_onboard`), and `venue.account_id` must be the owner's root account.
- **Do not grant or revoke a key while a strategy runs.** Any change on the root stops every strategy using it (`StaleAuthorizationEpoch`). See [Position and Margin](#position-and-margin).
- **Set `RECONCILE_RPC_URL` to a second, independent `https://` node.** It is required by default. Monte uses it to check all 62 slots and the base balance during the run (in one Multicall3 read), and a difference that persists stops the strategy. `--disable-kuru2-reconcile` opts out.
- **A refused modify can leave you with no quote.** If a post-only modify would cross, `replaceBySlotPacked` still deletes the old order, and nothing rests.
:::

New to these terms? [Reading a venue page](README.md#reading-a-venue-page) · Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison) · Relay internals: [KURU2 Order Entry Through Kuru Relay](../../architecture/kuru-relay.md).

## Orders

An account has 62 numbered **slots** in each market, and each resting order occupies one.
Our side picks the slot for each order.

| Aspect | Behavior |
| --- | --- |
| **Resting orders & cancels** | Each batch goes as one `replaceBySlotPacked` call. See [below](#slots) |
| **IOC** | Market's native `batch` with `tif = IOC` |
| **Post-only** | An order that would cross is rejected with `post-only order would cross`. The rest of the batch still goes through |
| **Modify** | Post-only Quoters only. Other orders cancel and re-place. See [below](#modifies) |
| **Order IDs** | Cancels name the book's order ID, known only after the ack. There are no client order IDs |
| **Canceling an order already off the book** | Rejected with `order already filled`. If Monte already knows the order is gone, it sends nothing |
| **Cancel-all** | None (cancels go as packed ops) |
| **Local checks** | An order is refused before sending if it is off the chain tick, below the market minimum (10 USDC on every market), or has no free slot. The rest of the batch still sends |
| **Order caps** | Optional `max_order_quantity` and `max_order_quote_notional` |

### Slots

- An order that replaces another reuses its slot in the same operation.
- Otherwise a slot is reused only once its order is off the book and no unsettled
  transaction names it. See [Order Slots](../../architecture/kuru-relay.md#order-slots).

### Modifies

A modify is one in-place `replaceBySlotPacked` call that carries two orders: a cancel and
a placement.

- **If the new order would cross,** the old one is still deleted and nothing rests.
- **If the old order had already left the book,** its cancel is answered as already filled,
  and it waits for that fill. The new order still rests.

## Fills and Fees

- **Taker fills:** from the transaction receipt, with the fill's share of the taker fee.
- **Maker fills:** from the `KURU2` live market data stream, with the maker fee. The same events free the slots of filled orders, which is why `feeds` must include the strategy's own instrument.
- **Fill IDs:** `kuru2:<tradeId>` from either source.
- **Default simulation fees:** `1` bps maker / `2` bps taker (`default_fee_bps` in `crates/venues/src/fees.rs`).

## Position and Margin

- **Spot:** `target_base_quantity` is required; see [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **Where the funds are:** in Kuru's AccountCore contract (`0x264123a9B96Cc1193944cC25C188f1bD3dFa670e`), not the wallet; see [Funding and Account](#funding-and-account).
- **Changing permissions stops the strategy.** Each root account has a counter, the **authorization epoch**, that goes up with every grant or revocation. Every intent is signed for one epoch. After a change, intents fail with `StaleAuthorizationEpoch`, and the strategy stops until it is restarted.

## Startup and Shutdown

Startup, before any order:

1. Reads the market's price and size scales and its minimum notional, and resolves the account. Refuses an inactive market, an unauthorized signer, or a `tick_size` off the chain tick.
2. Locks every trading key and the account (`kuru2-<chain>-account-<id>`), so that no other strategy on the host can use them.
3. **Relay only:** checks that the signer has delegated to Kuru's trading wallet contract (EIP-7702, which lets a contract act for a wallet). Reads the wallet's last intent nonce and the account's authorization epoch. Logs in with `account_id` as `uid`, which gives the account rate limit of 250 req/s.
4. Reads all 62 order slots and cancels any occupied slot in one `replaceBySlotPacked`. On Relay, this call's nonce also blocks any intent still in flight from an earlier run.

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | Packed cancel per order (`5` s grace). **Relay** then waits for the run's last intent to expire and sweeps all 62 slots ([Shutdown Sweep](../../architecture/kuru-relay.md#shutdown-sweep)) |
| **Dead-man switch** | None (relies on process liveness + alerting) |
| **Fatal error** | **Relay:** the shutdown sweep cancels orders after the last intent expires · **Direct:** no sweep, so orders can stay resting until the next start |
| **Key revocation** | Revoking a trading key does not cancel its orders. Shutdown and startup cancels do |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Relay refuses a request, or cannot be reached** | Retry, then reject or fatal | Some requests are signed again and resent, up to 3 times. See [below](#relay-refusals) |
| **Direct send refused** | Fatal | Any refusal by the node stops the strategy |
| **Lost Relay reply, or a receipt that does not show our intent** | Settled from the chain | Never resent. That key pauses for about 12 s. See [below](#lost-relay-replies) |
| **Rate limits (Relay)** | Account limit | 250 req/s for the account, because login passes `account_id` as `uid`. Without it, 1 req/s per wallet |
| **Out of gas (`direct`)** | Reject | The transaction reverts and still pays its full gas limit. Orders report `transaction reverted: out of gas in a nested call` (see [Gas](#gas)) |
| **`StaleAuthorizationEpoch`** | Fatal | A key was granted or revoked on the root. Restart to read the new epoch |
| **Reconciliation finds a difference (`kuru2-reconcile`)** | Fatal | Triggers graceful shutdown. See [below](#reconciliation-during-the-run) |

### Relay refusals

- **Resting orders and cancels** are signed again and resent when Relay is rate limiting
  (`RATE_LIMITED`) or the connection could not be opened, up to 3 times. If Relay refuses
  an expired login token when the socket opens, Monte logs in again once and resends.
- **Each earlier attempt that Relay rate limited is checked** on chain once it expires. If
  it ran after all, or cannot be checked, the strategy stops.
- **IOC orders are never resent.**
- **If Relay is still rate limiting after the retries,** the request is settled from the
  chain, like a lost reply. If it never ran, its orders are rejected and trading continues.
- **If the connection cannot be opened (after the retries, or at once for an IOC), or
  Relay's refusal is permanent,** the strategy stops.

### Lost Relay replies

Relay does not recognize a repeated request, so sending one again could place the order
twice. Monte asks the chain what happened instead.

- The key that sent the request sends nothing else until that is settled (~12 s).
- An intent whose receipt shows it failed is rejected at once. After it expires, Monte
  checks that it really did not run. If it did run, that is fatal.

See [Lost Replies](../../architecture/kuru-relay.md#lost-replies), [Reading Receipts](../../architecture/kuru-relay.md#reading-receipts) and [Failures](../../architecture/kuru-relay.md#failures).

### Reconciliation during the run

The `kuru2-reconcile` thread compares the 62 slots (`getOrderId`) and the AccountCore base
balance with what Monte believes, using `RECONCILE_RPC_URL`. Any of these stops the
strategy through a graceful shutdown:

- the same mismatch in all 5 confirmation reads (20 s);
- 3 failed `RECONCILE_RPC_URL` reads in a row;
- the thread exiting.

`--disable-kuru2-reconcile` turns it off.

Each read records the block height it was made at (from Multicall3). If a mismatch stops
the strategy, the reason says how many distinct heights the confirmation reads covered, and
how many reads this run repeated or went below the highest height. That shows whether the
reads saw a chain that was moving.

## Timestamps

What each column holds on this venue. [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps) explains the
columns themselves.

| Field | Through Relay | Direct |
| --- | --- | --- |
| `send_start_ts` / `send_done_ts` | Just before the Relay call, after signing, and just after writing it to Relay's WebSocket. Relay's answer, which carries the transaction hash, is not recorded. A resend keeps the first start time and takes the last write's `send_done_ts`. Older files start before signing | `send_start_ts` just before the `eth_sendRawTransactionSync` call. `send_done_ts` stays empty: the call returns only with the receipt (the transaction's result) |
| `receipt_poll_start_ts` | Every order's receipt is polled | Only when the send returns no receipt |
| `answer_observed_ts` | When the poll found the receipt | When the call returned with the receipt, or when the poll found the receipt |
| `venue_ts` | The receipt's block time, in whole seconds | The block time on the receipt's logs, in whole seconds |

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

- **`relay` (default):** EIP-712 intents signed by a `KuruTradingWallet` trading key; Kuru Relay broadcasts and pays gas. Receipts are polled from `RPC_URL`. Each trading key keeps 1 call in flight, so add keys in `KURU2_ADDITIONAL_TRADING_KEYS` to send more at once.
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

With `direct`, our wallet pays for gas, and Monad charges for the gas limit we set, not the gas used. Configure in `venue` (env vars above override when set); refused with `relay`:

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

- A transaction that runs out of gas places no orders and still pays the whole limit. Lower the limits only as far as `eth_estimateGas` plus headroom allows. Orders that open a new price level, or that cross several makers, cost more.

### Keys and Accounts

See [Keys And Accounts](../../architecture/kuru-relay.md#keys-and-accounts) for internals:

- **Owner key:** owns the AccountCore root account; deposits, withdraws, and grants off-host.
- **Trading key** (`STRATEGY_PRIVATE_KEY` + `KURU2_ADDITIONAL_TRADING_KEYS`): a separate wallet (EOA) that has delegated to Kuru's `KuruTradingWallet` contract and has `TRADE` permission on the account. It holds no funds or MON. Must differ from the owner key.
- **One root per strategy:** do not share a root via subaccounts. A grant covers all of them, they share rate limits, and any grant or revocation stops every strategy on the root.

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

- Deposit into AccountCore (`0x264123a9B96Cc1193944cC25C188f1bD3dFa670e`) before the first run. The strategy never deposits.
- The signer must be allowed to trade the account (`isAuthorizedAccountSignerById` with `TRADE`).

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Code | `crates/venues/src/kuru/mod.rs` (direct `eth_sendRawTransactionSync`, poller), `crates/venues/src/kuru/v2/` ([Code Map](../../architecture/kuru-relay.md#code-map)), `crates/venues/src/kuru2/packed.rs`, `crates/runtime/src/bot/kuru_live.rs`, `crates/runtime/src/bot/kuru_reconcile.rs`, `crates/runtime/src/bin/kuru2_onboard.rs` |
| Threads | `kuru2-relay-<n>` (1/trading key, 1 intent in flight) + `kuru2-reconcile` ([Intent Nonces](../../architecture/kuru-relay.md#intent-nonces-and-ordering), [Several Trading Keys](../../architecture/kuru-relay.md#several-trading-keys)) |
| Intent kinds | `wallet.execute_replace_by_slot_packed` (resting/cancels), `wallet.execute_batch` (IOCs) |
| Out-of-gas tracing | Monad reports OOG only in the nested call and bare reverts above; adapter traces the call tree on bare reverts |
| Capabilities (`KURU2`) | `client_order_ids: false`, post-only modify only (`rejected_modify_keeps_parent: false`), `cancel_all: false` (Relay `wallet.execute_cancel_all` is opt-in and only answers `BROADCAST`) |
