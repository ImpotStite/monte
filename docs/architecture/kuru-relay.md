# KURU2 Order Entry Through Kuru Relay

- **Each KURU2 call is a signed intent.** A trading key, which holds no funds
  or gas, signs it; [Kuru Relay](https://docs.kuru.io/api/relay/rest) pays
  the gas and broadcasts it. Relay's `BROADCAST` reply only means scheduled:
  the receipt is the answer.
- **One intent in flight per trading key.** Relay does not keep a wallet's
  order, and a later intent landing first fails the earlier ones with
  `NonceTooLow()`. More keys allow more calls in flight, about one per order
  group the strategy updates independently.
- **Each strategy needs its own root account, with every key onboarded before
  it starts.** A grant advances the account's authorization epoch, and an
  intent signed under a stale epoch stops the strategy.
- **An account rests at most 62 orders per market,** in slots the venue
  picks. A slot is never reused while an unsettled call names it.
- **A lost Relay reply is settled from the chain, never resent:** Relay does
  not deduplicate intents. Through Relay, graceful shutdown ends by canceling
  every occupied slot.
- **`"order_entry": "direct"`** sends the same calls as the signer's own
  transactions; the nonce, key, and Relay rules do not apply.

Running a strategy (onboarding, config, env vars):
[Kuru2 Live](../venues/order-entry/kuru2.md).

## Contents

- [Overview](#overview)
- [Keys And Accounts](#keys-and-accounts)
- [Intent Nonces And Ordering](#intent-nonces-and-ordering)
- [Several Trading Keys](#several-trading-keys)
- [Order Slots](#order-slots)
- [Reading Receipts](#reading-receipts)
- [Failures](#failures)
- [Lost Replies](#lost-replies)
- [Shutdown Sweep](#shutdown-sweep)
- [Optional Maker Fees](#optional-maker-fees)
- [Configuration](#configuration)
- [Code Map](#code-map)

## Overview

- Each KURU2 call is signed by a **trading key** as an EIP-712 intent
  (`KuruTradingWallet` domain, version 2, the key itself as
  `verifyingContract`).
- The venue sends the intent on Relay's websocket. Relay checks it, pays
  the gas, and broadcasts a transaction that calls the trading key's wallet,
  which calls the market. Each trading key has its own socket,
  `/relay/ws?account_id=<account>`, opened with its token in the upgrade's
  `Authorization` header. Relay asked for the socket rather than REST for
  everything but login: logging in (`/auth/challenge`, `/auth/token`) is
  REST only, and its token is what opens the socket.
- Each intent is a message with an `id` of the venue's choosing; Relay's
  reply carries the same `id`. Relay later sends a `transaction.outcome` on
  the same socket. The venue logs each one but `CONFIRMED` (`REVERTED`,
  `REPLACED`, `UNKNOWN`) and acts on none of them: the receipt poller
  answers every call, as for a direct send.
- The socket is opened at startup, so a refusal stops the start. Every
  5 s, while a key is idle or between two calls, it renews a token within
  2 min of expiring, opens a new socket on the new token, and pings a socket
  quiet for 15 s, replacing one that does not answer within 10 s. Relay does not document heartbeats, or what
  an open socket does once its token expires, hence both. A socket Relay
  closed between intents is replaced before the next one is sent.
- Relay answers `BROADCAST` with a transaction hash. That only means the
  transaction was scheduled. The venue's receipt poller reads the receipt
  from `RPC_URL` exactly as it reads a direct send's.
- Two intent kinds are used:
  - `wallet.execute_replace_by_slot_packed`: resting orders and cancels, one
    32-byte op per slot ([Order Slots](#order-slots)).
  - `wallet.execute_batch`: IOC (Immediate-or-Cancel) orders, as a native order
    with `tif = IOC` (time-in-force: match immediately and cancel any unfilled
    remainder).
- `"order_entry": "direct"` in the venue config sends the same calls as the
  signer's own transactions instead. Nothing below about nonces, keys, or Relay applies
  to it; slots and receipts work the same.

## Keys And Accounts

- **Owner key**: owns the AccountCore root account that holds the funds.
  Deposits, withdraws, and grants. Never on the trading host.
- **Trading key**: an EOA delegated (EIP-7702) to Kuru's `KuruTradingWallet`,
  with `TRADE` on the owner's account. Signs intents only; holds no funds and
  no gas. `STRATEGY_PRIVATE_KEY`, plus any in
  `KURU2_ADDITIONAL_TRADING_KEYS`.
- Grants cover a root and all its subaccounts, and every grant or
  revocation advances the root's **authorization epoch**, which each intent
  signs. So:
  - Each strategy has its own root. On a shared root, any key could trade
    any strategy's funds, and onboarding one key would stop every strategy.
  - Onboard all of a strategy's keys before it starts. A strategy whose
    intent reverts with `StaleAuthorizationEpoch` stops and must restart.
- The venue locks the account and every trading key at startup, so two
  strategies cannot share either.
- `kuru2_onboard` verifies the external owner signature on a time-limited
  TRADE grant, grants a key and installs its delegation in one Relay
  message, on a socket for the account the grant is for. The key cannot
  trade the account yet, so it logs in wallet-only (no `uid`).

## Intent Nonces And Ordering

- Each trading key's wallet keeps `lastSeenOrderNonce`. An intent runs only
  if its nonce is greater, and running it raises the mark. Nonces are
  millisecond timestamps, strictly increasing per key.
- So a key's intents must land in the order they were signed. If a later
  one lands first, every earlier one still in flight fails with
  `NonceTooLow()`.
- **Relay does not keep a wallet's order.** It spreads one wallet's
  transactions over many sponsor accounts, so a key's intents can land
  out of order and fail with `NonceTooLow()`.
- Such failures can be silent: Relay wraps many intents in a
  contract whose outer transaction succeeds while logging that the intent
  failed ([Reading Receipts](#reading-receipts)).
- **Fix: one intent in flight per trading key.** A key's worker submits, then
  waits until the receipt poller has the transaction's receipt (or, after
  30 s without one, the chain has settled whether its intent ran) before it
  takes another call.
- With one key, that bounds the update rate at one call per Relay round trip
  plus inclusion. One call can still carry a whole ladder (multi-level stack of
  resting orders): up to 62 slot ops.

## Several Trading Keys

Each key has its own nonce sequence, so N keys allow N calls in flight.

- **Dispatch**: one worker per key, all taking calls from one queue in the
  order the strategy sent them. A call goes to whichever key is idle. Calls on
  different keys may land in either order.
- **Why that is safe**: no call depends on another key's call landing first.
  - A cancel names an order only after its placement's receipt has confirmed
    it (KURU2 cancels by venue order ID, which only an accepted order has).
    So a cancel cannot overtake its own placement.
  - The venue does not reuse a slot while any unsettled call names it
    ([Order Slots](#order-slots)). So a delayed cancel cannot hit an order
    another key placed in the same slot.
  - A replace (cancel plus placement) is one call, on one key.
- **What is not ordered**: independent calls on different keys. For example,
  if call A cancels a bid and call B places a new bid, B can land first, and
  both bids briefly rest at once. This lasts at most one call's round trip.
  Keep it in mind when sizing per-order limits against position limits.
- **How many keys help**: about as many as the strategy has order groups it
  updates independently. Successive updates to the same orders are
  sequential however many keys there are, since each needs the previous
  one's order IDs. A strategy with a single-order quote and a 3-level ladder
  on each side has 4 such groups, so about 4 keys.
- **Limits**: Relay's verified-account limit is 250 requests a second per
  root (and per root and market), shared by all keys. Each key logs in
  separately.

## Order Slots

- A KURU2 account rests at most **62 orders per market**, each in a numbered
  slot (0 to 61). `getOrderId(account, slot)` reads one; 0 is empty.
- `replaceBySlotPacked` takes one 32-byte op per slot: slot, flags (buy,
  post-only), price, size.
  - Price and size set: place an order in the slot. If the slot holds an
    order, that order is cancelled first, in the same op (**in-place
    replace**). The new order loses the old one's queue priority (its FIFO
    matching position among resting orders at that price).
  - Price and size zero: cancel what the slot holds. An empty slot is a no-op.
  - A post-only order (a maker-only limit order that must rest rather than
    match immediately) that would cross is skipped, not reverted. In an
    in-place replace, the old order is still cancelled.
- **The client picks slots**, not the contract. The venue keeps one slot map
  per market for all its keys: the order each slot holds, and how many
  unsettled calls name it. It never hands out a slot that is occupied or
  named by an unsettled call.
- A slot frees when its order is seen leaving the book (a cancel, post-only
  skip, or fill in our receipts; a passive fill or outside cancel in market
  data), and every call naming it has settled.
- **How a batch is laid out**:
  1. Cancels with no placement to take their slot, as cancel-only ops.
  2. In-place replaces: each remaining cancel's slot takes one placement.
  3. Remaining placements, in free slots.
- **Capacity**: with in-place replaces, a full-ladder update holds no more
  slots than the ladder. Placements beyond the cancels in a call need free
  slots, so the bound is resting orders plus pending extra placements, at
  most 62. A placement with no free slot is rejected before sending with
  `no free order slot`.
- Every op is bound to Relay's wildcard order ID ("replace whatever is
  here"), matching a direct call, which binds none. The slot map's reuse
  rule is what keeps a delayed op off a slot's next occupant.
- The account's slots are shared with anything else trading it in that
  market; the account lock keeps other strategies off it. Startup waits for a
  `finalized` block stamped strictly after startup began, reads every slot
  pinned to that block, and cancels every occupied slot.

## Reading Receipts

- **A receipt answers a call only if it shows the intent run, or its
  failure.** Relay names the transaction (`txHash`, or the
  `candidateTxHash` of `BROADCAST_RESULT_UNKNOWN`), and nothing in its reply
  ties it to the intent. The trading wallet logs each intent it runs, with
  `(market, clientOrderId, nonce)` as data (topic `0xb297136c…`, from the
  trading key's address). A receipt with that log for the intent's nonce and
  `clientOrderId` is read as below. The check reads the receipt the poller
  already has, so it adds no request and no wait.
  - **A failure has no such log**, since a failing intent rolls its log back
    with it. A receipt that reverted, or in which Relay's wrapper caught an
    intent, answers the call at once (below), and the key sends on. Until
    the intent's deadline the signed intent could still land, so the venue
    checks the chain once it has passed, on a thread of its own: the wallet
    log of the intent's nonce and `clientOrderId` in the blocks up to the
    first finalized block past the deadline. Finding it is fatal, since the
    intent ran after all and its orders may rest with nothing tracking them.
    A check whose reads fail three times logs a warning, and trading goes
    on: a missed order needs Relay to misreport a failure and the reads to
    fail together, and it still leaves its slot when the slot's next
    placement replaces it, or at the shutdown sweep. Once a later intent of
    the key runs, the wallet refuses this one's nonce, so sending on also
    closes the window.
  - **A successful receipt without the log** answers nothing. The key's
    worker settles the call from the chain as for a
    [lost reply](#lost-replies), once the intent has expired: if the intent
    ran in another transaction, that one's receipt answers the call;
    otherwise Relay misreported the transaction, which is fatal.
- Relay's transaction hashes must be `0x` and 32 bytes of hex. Any other
  hash names no transaction: a `BROADCAST` reply with one, or an unknown
  result whose candidate is one, is a lost reply. A hash already polled for
  another call is fatal, since one transaction answers one call.
- The market tags each op's terminal result with its op index in the
  `BookUpdatesPacked` or `TradesPacked` record (see Kuru's
  [OrderBook indexing](https://docs.kuru.io/indexing/order-book.md)).
- **Placement**: read from its op's tagged result. `RESTED` with a live
  record is accepted with that order ID; `POST_ONLY_NOT_PLACED` is rejected
  with `post-only order would cross`; a fill's trade records become fills.
- **Cancel**: accepted if the receipt deletes that order, tagged or not.
  An in-place replace removes the old order with an untagged delete (the
  op's tag goes to the new order), so a cancel is not read from its op's tag.
  An order no delete names had already left the book: the cancel is
  rejected with `order already filled`.
- A reverted transaction changed nothing: every leg is rejected, with a
  decoded reason where tracing finds one (including the trading wallet's
  `NonceTooLow`, `DeadlineExpired`, and `StaleAuthorizationEpoch`).
- **One intent per receipt.** Relay sends an intent either straight to the
  trading key's wallet or inside a wrapper contract that logs one outcome
  event per intent it runs (success `0x17f45ae9…`, failure `0xbe877e9f…`).
  The wrapper takes a list of intents, but every wrapped transaction seen
  so far carried exactly one. Records are told apart by op index
  alone, which two intents in one transaction (even two of our own keys')
  would share, so a receipt with more than one wrapper outcome event is
  fatal and produces no events rather than a guess. The fatal reads
  `ran N Relay intents`; seeing it means Relay has started batching, and
  every such receipt will stop the strategy until receipts are attributed
  some other way.
- **An intent Relay's wrapper caught.** The wrapper's transaction succeeds
  even when the intent fails, logging the failure event with the revert
  data. Since the receipt carries only our intent, that failure is ours:
  every leg is rejected with `intent failed: <error>`, decoded like a revert
  (for example `intent failed: InsufficientBalance()` when the account lacks
  the funds an order reserves). A failed intent's market records were rolled
  back with it.
- `transaction succeeded without a result for this order` remains for a
  successful receipt with no record for one op and no wrapper failure; it
  should not occur.

## Failures

| Case | What the venue does |
| --- | --- |
| Relay refuses a `Replace` intent with `RATE_LIMITED` (`retryable: true`) | Signs the intent again under a new nonce (Relay refuses a nonce on a socket that is not above the last) and resends it, up to 3 times, within the first intent's deadline. Each superseded header is kept and checked on chain after its deadline; if any ran (or cannot be checked), that is fatal. If retries are exhausted, the last attempt goes to lost-reply settlement. `Batch` (IOC) intents are never resent and go straight to lost-reply settlement |
| The socket could not be opened or was found closed before the intent was written (`CONNECT`: TCP, TLS, or the upgrade failed, so Relay saw nothing) | For `Replace` intents, signs it again and resends after 100 ms, up to 3 times, within the first intent's deadline (no superseded-header check, since nothing was written). `Batch` (IOC) intents are not resent and fail fatally |
| Relay refuses the `/relay/ws` upgrade with HTTP 401 (`AUTHENTICATION_FAILED` before anything was written) | Drops the session; for `Replace` intents, logs in again once, opens a socket on the new token, and resends (no superseded-header check, since nothing was written). `Batch` (IOC) intents are not resent and fail fatally |
| Relay replies `REJECTED` with `AUTHENTICATION_FAILED` on the websocket, any non-allowlisted `REJECTED` code (or `RATE_LIMITED` with `retryable: false`), or any `UNKNOWN` reply other than `BROADCAST_RESULT_UNKNOWN` with a valid candidate hash | Never resends (drops the session on `AUTHENTICATION_FAILED` so later calls log in fresh); settles the signed intent from the chain as a [lost reply](#lost-replies). If it ran, its receipt answers the call; if it never ran, permanent `REJECTED` refusals (`retryable: false`, non-auth) stay fatal while `UNKNOWN`, `AUTHENTICATION_FAILED`, and `retryable: true` replies reject the order |
| Relay cannot tell whether it broadcast (`BROADCAST_RESULT_UNKNOWN`) | Polls the candidate transaction; as a lost reply without a well-formed candidate |
| No reply after the intent may have been sent (`TRANSPORT`: no reply within 5 s, or the socket closed or failed first) | The key's worker waits out the intent's deadline and reads from the chain whether it ran ([Lost Replies](#lost-replies)): if so, the call is answered from that transaction's receipt; if not, every leg is rejected. Fatal only if the chain cannot tell |
| Any other failure before signing or an unsettled refusal | Fatal for the strategy; the worker keeps running so shutdown cancels still go out |
| No receipt within 30 s | Relay scheduled the transaction, but it was dropped or replaced, or has yet to land. The key's worker reads from the chain whether the intent ran, as for a lost reply: if it ran (in that transaction or another), that receipt answers the call; if it never ran, every leg is rejected and trading goes on. Fatal if the chain cannot tell, or if the transaction the chain showed it ran in still has no readable receipt |
| A failed receipt that does not show the intent | Answered at once; checked on the chain once the intent has expired, fatal if it ran after all, a warning if three reads fail ([Reading Receipts](#reading-receipts)) |
| A successful receipt that does not show the intent run | Settled from the chain once the intent has expired; fatal if the intent never ran |
| A transaction hash already polled for another call | Fatal |
| A receipt with more than one wrapper outcome event | Fatal; no events from it |
| `StaleAuthorizationEpoch`, reverted or caught by Relay's wrapper | Fatal with a restart message |
| Any other intent failure caught by Relay's wrapper | Every leg rejected with `intent failed: <error>` |

## Lost Replies

- A send with no reply from Relay once the request may have reached it — or a
  non-resent `REJECTED` or `UNKNOWN` submission reply — is ambiguous: Relay
  may have broadcast the intent. Resending could land it twice (see below), so
  the key's worker settles it from the chain instead (`lost_intent.rs`).
- It waits until the intent's deadline plus 2 s for block time has passed on
  this host's clock. The other keys keep sending.
- That clock is not proof. A node behind the chain may not yet have the block
  the intent landed in, and would read as if it never ran. So the worker
  then reads the node's `finalized` block until one is stamped strictly
  after the deadline (up to 10 s more), and pins every read below to that
  block. It holds every block the intent could have landed in, and a
  load-balanced node that lacks it errors rather than answering from an
  older view.
- It reads the trading wallet's `lastSeenOrderNonce` at that block:
  - Below the intent's nonce: it never ran. For a lost reply, `UNKNOWN`,
    `AUTHENTICATION_FAILED`, or `retryable: true` refusal, every leg is
    rejected with `Relay reply lost; the intent expired without running`, and
    its slots settle as before. For a permanent `REJECTED` refusal
    (`retryable: false`, non-auth), confirming it never ran stays fatal so the
    strategy halts instead of retrying a permanent refusal. An intent that ran
    and failed rolls its nonce back with it, so it reads the same, which is
    right: it changed nothing.
  - Otherwise: the wallet logs each intent it runs, with
    `(market, clientOrderId, nonce)` as data (topic `0xb297136c…`, read from
    mainnet receipts). The worker finds the log with the intent's nonce and
    `clientOrderId` in the 300 blocks up to that block and polls that
    transaction's receipt, which answers the call as usual.
- A read that fails in transit (no connection, a timeout, or HTTP 5xx or 429)
  is repeated every 0.5 s within the same 10 s. Repeating a read is safe,
  since it sends no order. Startup and the shutdown sweep repeat failed reads
  of the finalized block the same way.
- If none of that settles it (no finalized block past the deadline within
  10 s, a used nonce with no such log, a read the node refuses, or one that
  still fails after 10 s), it is fatal, as before, and the
  [shutdown sweep](#shutdown-sweep) cleans up.
- The key sends nothing else meanwhile, so its next intent cannot land
  first. That is usually about 12 s. On a lagging or slow node it can reach
  about 22 s plus the reads, each capped at 5 s.

## Shutdown Sweep

- A refusal without a reply that the chain could not settle is ambiguous:
  Relay may already have broadcast the intent, so its order can rest with
  nothing tracking it, and the strategy's shutdown cancels never name it.
- Resending is no fix. Relay does not deduplicate intents (`clientOrderId` is
  not an idempotency key), so a resend can broadcast a second transaction.
  Whichever lands second fails with `NonceTooLow`, and if that is the one
  being polled, an order that rests reads as rejected.
- So graceful shutdown ends with a sweep, after the strategy's own cancels
  (and even if they failed):
  1. Close the signing gate every key's worker signs through. A call still
     queued is dropped unsigned.
  2. Wait until the latest deadline any key signed, plus 2 s for block
     time, has passed on the host clock, then read the node's `finalized`
     block until one is stamped strictly after that deadline (up to 10 s
     more), as in [Lost Replies](#lost-replies). After that block, no intent
     of this run can still land.
  3. Read the authorization epoch again, since a grant or revocation may be
     what stopped the run.
  4. Read every slot pinned to that finalized block, cancel every occupied
     slot with the first key, and read the slots again pinned to the cancel's
     receipt block, as startup does (up to three rounds). Logs read `resting
     at shutdown`. A cancel Relay's wrapper caught fails the sweep (and
     startup) with its reason, such as `shutdown cancel 0x…: intent failed:
     <error>`. So does a transaction that shows neither the cancel's intent
     run nor a failure (`does not show intent nonce N run`).
- The wait is at most `KURU_RELAY_DEADLINE_SECS` (10 s) past the last
  signature, and usually less, since the shutdown cancels take time too.
- A process killed without a graceful shutdown skips the sweep; the next
  startup's cancels are the backstop, as before.
- Direct order entry has no sweep.

## Optional Maker Fees

For an account with a Relay maker grant, use a nonblocking callback to read
the strategy's current fees. This keeps Kuru-specific fees out of Monte's
generic execution interface.

```rust
use monte_venues::kuru::KuruRelayFees;
use std::num::NonZeroU128;

let client = client.with_relay_fee_provider(|_cancels, _submits| KuruRelayFees {
    prio_fee_wei: NonZeroU128::new(45_000_000_000),
    fastlane_bid_wei: NonZeroU128::new(50_000_000_000_000_000),
});
```

For dynamic fees, the callback can read from a shared struct. Update it on
the strategy thread so another thread can't change fees between decision
and submission. Monte reads fees synchronously before queuing each cancel-only
or all-post-only packed call. Retries reuse those fees.

IOC, taking-capable calls, onboarding and the shutdown sweep skip the callback.
The optional fields are positive decimal strings at the top level of the
WebSocket request, not part of the signed payload. Relay checks both supplied
values against its limits, then uses `prioFeeWei` on ordinary routes or
`fastlaneBidWei` on FastLane routes. Omit either with `None` to keep its
default. Without a callback, the request is unchanged.

## Configuration

In the runtime config's `venue`:

| Field | Default | Meaning |
| --- | --- | --- |
| `order_entry` | `relay` | `relay`, or `direct` for the signer's own transactions |
| `account_id` | none | The owner's AccountCore account; validation requires it for `relay` |

In `secrets.env`:

| Variable | Default | Meaning |
| --- | --- | --- |
| `KURU2_ADDITIONAL_TRADING_KEYS` | none | Comma-separated extra trading keys for the same account |
| `KURU_RELAY_URL` | By chain | Relay base URL (mainnet for 143, testnet for 10143); the socket is the same host over `wss` |
| `KURU_RELAY_DEADLINE_SECS` | 10 | How long a signed intent stays valid |

## Code Map

All files live under `crates/venues/src/kuru/v2/`:

| File | What it does |
| --- | --- |
| `mod.rs` | Builds packed and IOC calls, assigns slots |
| `slots.rs` | The slot map |
| `receipt.rs` | Reads a receipt into each leg's events |
| `own_orders.rs` | Names our resting orders a receipt removes without cancelling them |
| `intent.rs` | EIP-712 intents and their Relay payloads |
| `relay.rs` | Relay login (REST) and submissions |
| `relay_socket.rs` | Each key's Relay websocket |
| `relay_send.rs` | One worker per trading key, one intent in flight each |
| `lost_intent.rs` | Settles an intent whose Relay reply was lost from the chain |
| `shutdown.rs` | The signing gate and the shutdown sweep |
| `wallet.rs` | Deployments, delegation and AccountCore checks |
| `startup.rs` | Market reads, key setup, startup cancels |
| `onboard.rs` | `kuru2_onboard` |
