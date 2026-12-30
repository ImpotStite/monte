# Running Live Strategies

This page covers launching, verifying, and operating `monte_bot` on a
production host — from offline validation and shadow mode to live trading,
startup safety checks, and output logs.

Related docs:
- [Trading & Market-Making Primer](../trading-primer.md) — plain-English guide
  to trading terms (`BBO`, `bps`, `maker`/`taker`, `post-only`, `skew`,
  `markout`, `drawdown`).
- [Order Entry](../venues/order-entry/README.md) — per-venue rules, funding,
  and tuning variables.
- [Prod Strategy Architecture](../architecture/prod-strategy-architecture.md) —
  how the live process works internally.
- [Users And Permissions](users-and-permissions.md) — file modes, ownership,
  and the systemd unit.
- [Tracking Production Strategies](strategy-repo.md) — version-controlling
  strategy configs in your control repo.

## Contents

- [Launch Lifecycle](#launch-lifecycle)
- [Modes](#modes)
- [Shadow Mode](#shadow-mode)
  - [Run](#run)
  - [Smoke Test](#smoke-test)
  - [Records](#records)
- [Live Simulation Mode](#live-simulation-mode)
  - [Moving Older Sim Config Files](#moving-older-sim-config-files)
- [Live Mode](#live-mode)
  - [Strategy Directory](#strategy-directory)
  - [Secrets](#secrets)
  - [Check Before Trading](#check-before-trading)
- [Startup Safety & Multi-Venue](#startup-safety--multi-venue)
  - [Orders Resting At Startup](#orders-resting-at-startup)
  - [Position At Startup](#position-at-startup)
  - [One Wallet Per Strategy](#one-wallet-per-strategy)
  - [Several Venues](#several-venues)
- [Advanced Options](#advanced-options)
  - [Proposed Blocks](#proposed-blocks)
  - [Per-Feed Overrides And Custom Feeds](#per-feed-overrides-and-custom-feeds)
  - [Reading a Recorder Directly](#reading-a-recorder-directly)
  - [Venues](#venues)
  - [Busy Polling And CPU Pinning](#busy-polling-and-cpu-pinning)
- [Outputs & Logging](#outputs--logging)
  - [Output Files](#output-files)
  - [Strategy Log File](#strategy-log-file)

## Launch Lifecycle

Every strategy runs on the same prod host as its recorders and local NATS
server (`127.0.0.1:4222`). Follow this progression for every new or updated
config:

```mermaid
flowchart LR
    Dry["1. --dry-run (offline config check)"] --> Shadow["2. --shadow-live (live NATS, local acks)"]
    Shadow --> Sim["3. --live-sim (live NATS, simulated fills & PnL)"]
    Sim --> Pre["4. --live --max-messages 0 (venue startup checks)"]
    Pre --> Live["5. --live (starts Stopped)"]
    Live -->|enable in LiveViewer| Normal["6. Normal (quoting live)"]
```

| Step | Command flags | Connects to NATS? | Touches venue? | Sends real orders? |
| --- | --- | --- | --- | --- |
| 1. Offline check | `--dry-run` | No | No | No |
| 2. Shadow smoke test | `--shadow-live --max-messages 0` | No | No | No |
| 3. Shadow run | `--shadow-live` | Yes | No | No (local acks, no fills) |
| 4. Live simulation | `--live-sim` | Yes | No | No (queue-simulated fills, latencies & fees) |
| 5. Venue pre-check | `--live --max-messages 0` | No | Yes (wallet lock, cancels resting orders, reads position) | No |
| 6. Live run | `--live` | Yes | Yes | Only after setting mode to `Normal` in LiveViewer |

Key guarantees:
- **Loads `Stopped` by default** and sends nothing until an operator enables
  `Normal` in LiveViewer (unless `--initial-strategy-mode normal` is passed).
- **One wallet per strategy:** startup locks the signer address (and AccountCore
  account on KURU2), so two strategies cannot share a wallet.
- **Clean startup:** before trading, startup cancels resting orders in its
  market and initializes position from the venue account.
- **Durable audit log:** every ack, fill, reject, and mode change is written to
  a per-run strategy log file alongside post-trade CSV/JSONL outputs.

## Modes

| Mode | Flag | Orders |
| --- | --- | --- |
| Shadow | `--shadow-live` | Never sent. A local client acknowledges them. |
| Live simulation | `--live-sim` | Never sent. Executed locally against the live NATS order book by `MultiInstrumentOrderBookExchangeSimulator` with queue modeling (order-book price-time priority), latencies, and venue fees. |
| Live | `--live` | Signed and sent to the venue `runtime.json` names: on chain (Phoenix Eternal as Solana transactions), over Arcus's, ATLAS's, HelloTrade's, Hyperliquid's, Kraken's, OKX's, Binance's, Bitget's, Bybit's, or QFEX's websocket, or over Based's, Coinbase's, EdgeX's, Extended's, Kalshi's, Lighter's, Polymarket's, or Travix's REST API. |

- All three live-stream modes share the runtime config, signal graph, actor
  logic, post-trade action records, and `VenueEventLoop::process_live_packet`
  path; only the execution client differs.
- All start in `Stopped` unless `--initial-strategy-mode normal` is passed.
- There is no per-venue flag: `--live` reads each venue's `type` from
  `runtime.json` (`Kuru2`, `Crystal`, `AftermathPerps`, `HelloTrade`, `Hyperliquid`,
  `Kraken`, `Lighter`, `Arcus`, `Atlas`, `Based`, `EdgeX`, `Extended`, `Okx`, `Binance`, `Bitget`, `Bybit`,
  `Coinbase`, `Phoenix`, `Polymarket`, `Ondo`, `Qfex`, or `Travix`). Retired KURU1 (`Kuru1` / `Kuru`) configs are refused.

## Shadow Mode

Runs a strategy on the live stream without sending real orders. Always run
shadow mode before enabling live execution for a new config.

- The local client generates accepted and cancel-accepted events, and
  acknowledges a modify as the old order's cancel plus the new order's accept.
- It never talks to the venue and never invents fills.

### Run

Start the recorders with live NATS enabled
(`MARKET_DATA_NATS_URL=nats://127.0.0.1:4222`), then on the same prod host:

```sh
target/release/monte_bot \
  --config /path/to/runtime.json \
  --strategy /path/to/strategy.json \
  --prod-strategy-id 0 \
  --shadow-live \
  --nats-url nats://127.0.0.1:4222
```

Subjects are derived automatically from `strategy.feeds`; pass `--subject` one
or more times to override. For example, feeds on `BINANCE.XAUTUSDTP`,
`KURU2.XAUT0USDC`, and `OKX.XAUUSDTP` derive:

```text
md.binance.xautusdtp.default
md.kuru2.xaut0usdc.default
md.okx.xauusdtp.default
```

When overriding subjects, each feed must match **exactly one** channel and
subject, or startup refuses. Multi-channel feeds — on-chain venues publishing
`default` and `proposed`, and any instrument configured with a custom
`feed_overrides.<instrument>.channel` (such as an external `.bbo` stream) —
reject channel wildcards such as `md.>` or `md.kuru2.*.*`; name the channel
explicitly (`md.kuru2.*.default`, `md.binance.*.bbo`). Likewise, avoid
overlapping subjects such as `md.okx.>` alongside `md.*.*.default`. See
[Per-Feed Overrides And Custom Feeds](#per-feed-overrides-and-custom-feeds).

### Smoke Test

- `--max-messages 0` validates config loading, post-trade sink creation,
  strategy assembly, and subject derivation without connecting to NATS:

  ```sh
  target/release/monte_bot \
    --config /path/to/runtime.json \
    --strategy /path/to/strategy.json \
    --shadow-live \
    --max-messages 0
  ```

- A positive `--max-messages` runs a finite live test, then prints packet
  counts, order requests, action records, fills, and last event timestamps by
  instrument.

### Records

Action records go to the run's [output files](#output-files). Fill records stay
empty because shadow mode creates no fills.

## Live Simulation Mode

Runs a strategy through the full live loop (`LiveRuntime`, feed validity checks,
LiveViewer telemetry, operator controls, fill markouts — post-fill price
movement measuring whether fills made or lost money — and post-trade logs)
against live NATS market data while executing orders in Monte's order-book
exchange simulator (`MultiInstrumentOrderBookExchangeSimulator`). No signing
keys, wallet locks, or venue connections are used.

```sh
target/release/monte_bot \
  --config /path/to/runtime.json \
  --strategy /path/to/strategy.json \
  --live-sim \
  --sim-config /path/to/sim.json \
  --nats-url nats://127.0.0.1:4222 \
  --initial-strategy-mode normal
```

Pass a JSON file with `--sim-config`. Every simulated instrument needs three
latencies, in milliseconds: `alo_submit_latency_ms` for ALO (Add Liquidity Only,
`post_only: true`) submits, `non_alo_submit_latency_ms` for every other submit,
and `cancel_latency_ms`. Set each for all instruments with the `default_` prefix,
or for one instrument under `simulators`, which overrides that default. Use `0`
explicitly for zero latency.

Include any venue [speed bump](../concepts/execution-and-simulator-semantics.md#latency-parameters),
as Monte adds none. `--live-sim` matches on receive time, so each latency runs
from sending the request to receiving the market data that shows its effect. A
modify uses the longer of the replacement's submit latency and the cancel latency.

Fill delta defaults to `0 ms`, backlog recovery is disabled by default, and
maker/taker fees default to each venue's rates in `bps` from `monte_venues::fees`.

In this example, Lighter's non-ALO submits take 200 ms: the 60 ms default plus
the 140 ms speed bump on a Premium account.

```json
{
  "default_alo_submit_latency_ms": 60,
  "default_non_alo_submit_latency_ms": 60,
  "default_cancel_latency_ms": 60,
  "default_fill_delta_vs_md_ms": 20,
  "max_feed_age_seconds": 2.0,
  "simulators": [
    {
      "instrument": "LIGHTER.ETHUSDCP",
      "non_alo_submit_latency_ms": 200,
      "fill_delta_vs_md_ms": 20
    }
  ],
  "fees_bps": { "LIGHTER.ETHUSDCP": { "maker": 0.4, "taker": 2.8 } },
  "starting_positions": { "LIGHTER.ETHUSDCP": 0.0 },
  "size_steps": { "LIGHTER.ETHUSDCP": 0.0001 },
  "min_order_notionals": { "LIGHTER.ETHUSDCP": 10.0 }
}
```

- **Isolation from live bots:** `--live-sim` appends `_sim` to `strategy_id`,
  giving it separate default NATS status/control/log subjects and a separate
  default `/data/post_trade/<strategy_name>` directory so paper-trading
  commands and simulated fills cannot collide with a live run. Non-zero
  `--prod-strategy-id` values are refused under `--live-sim`.
- **Fill latency & backlog recovery:** `default_fill_delta_vs_md_ms` /
  `fill_delta_vs_md_ms` (must be `>= 0` in `--live-sim`) models delayed fill
  notifications after market data. Setting `max_feed_age_seconds` enables
  NATS delivery-backlog recovery: if incoming envelopes lag past that age,
  open simulated orders are canceled, backlog is drained for one quiet window,
  and feeds resume with existing simulated positions intact once cancels drain
  (requiring a fresh non-empty `BookSnapshot` on snapshot-backed venues, while
  incremental-only venues such as Lighter, OKX, and Coinbase resume directly
  after the quiet window). Overdue strategy clock/markout timers and engine
  deadlines (>= 100 ms) preempt pending feed packets so they do not starve
  under busy feeds (without triggering feed-silence checks while packets are
  waiting).
- **Known limits:** simulated orders never impact the real order book, so an
  Actor valued with the book it quotes, such as a `Midpoint` without
  `exclude_own_orders`, can look stable here and then chase its own quote live;
  on-chain KURU2 gas is not metered in live-sim, and venue order size rules are
  not queried from venue APIs (pass `size_steps` / `min_order_notionals` —
  minimum order value in quote currency, `price × quantity` — in `--sim-config`
  to enforce them).

### Moving Older Sim Config Files

`--sim-config` files that use a shared submit latency or a `*_latency_to_md_ms`
name are refused. The `default_` form of each setting changes the same way:

| Old setting | New setting |
| --- | --- |
| `submit_latency_ms` or `submit_latency_to_md_ms` | Both `alo_submit_latency_ms` and `non_alo_submit_latency_ms` |
| `cancel_latency_to_md_ms` | `cancel_latency_ms` |

A shared submit latency used to add Lighter's 140 ms Premium speed bump to
non-ALO submits. Now include it yourself: a shared 60 ms becomes 60 ms for ALO
and 200 ms for non-ALO on Lighter instruments, and 60 ms for both elsewhere.

A `level_queue_model` written as a string is also refused; see
[the new form](../concepts/execution-and-simulator-semantics.md#moving-older-configs).

## Live Mode

Every venue runs on one live loop (live stream, control and status, post-trade
records, reject policies, graceful shutdown); see
[Prod Strategy Architecture](../architecture/prod-strategy-architecture.md).
[Order Entry](../venues/order-entry/README.md) documents only per-venue
differences.

### Strategy Directory

Keep each strategy's files in a dedicated host-local directory:

```text
/data/runtime/kuru2_xaut0usdc/qty_0p002_edge_2bps/
  strategy.json
  runtime.json
  secrets.env
```

- What each file holds:
  [Artifacts](../architecture/prod-strategy-architecture.md#artifacts). Compare
  `strategy.json` hashes across simulation and live runs.
- `runtime.json` does not embed or point at `strategy.json`; pass it with
  `--strategy`.
- `secrets.env` is owned by the service user (`0600`); configs are `0640` so
  operators in the service group can review them. Owners, modes, and the
  systemd unit: [Users And Permissions](users-and-permissions.md).
- Version-control `strategy.json` and `runtime.json` — never `secrets.env` — in
  your control repo; see [Tracking Production Strategies](strategy-repo.md).

### Secrets

`--secrets-env` loads `secrets.env` over the process environment. Variable names
are uniform across venues:

| Variable | Venues | Required | When unset |
| --- | --- | --- | --- |
| `STRATEGY_PRIVATE_KEY` | Kuru2, Crystal, Univ3, Univ4, Aftermath Perps, HelloTrade, Hyperliquid, Lighter, Arcus, ATLAS, EdgeX, Extended, Kraken, Coinbase, Travix, Polymarket, Phoenix | Yes, or each venue's `private_key_env` (Arcus takes an API key's Ed25519 private key in hex; Phoenix takes a base58 or JSON-byte-array Solana key, or `keypair_path`; Aftermath Perps accepts Ed25519 or ML-DSA-65 `suiprivkey1...` / Base64 / 32-byte hex, plus optional `pq_private_key_env` for Hybrid multisig) | |
| `EDGEX_API_KEY`, `EDGEX_API_SECRET`, `EDGEX_PASSPHRASE` | [EdgeX](../venues/order-entry/edgex.md) | Yes, names configurable | Also requires the trading private key |
| `EXTENDED_API_KEY` | Extended | Yes, or `api_key_env` | |
| `POLYMARKET_API_KEY`, `POLYMARKET_API_SECRET`, `POLYMARKET_API_PASSPHRASE` | Polymarket | Yes, or `api_*_env` | |
| `KRAKEN_API_KEY` | Kraken | Yes, or `api_key_env` | |
| `COINBASE_API_KEY_NAME` | Coinbase | Yes, or `api_key_name_env` | |
| `OKX_API_KEY`, `OKX_API_SECRET`, `OKX_API_PASSPHRASE` | OKX | Yes, or `api_*_env` | |
| `BINANCE_API_KEY`, `BINANCE_API_SECRET` | Binance | Yes, or `api_*_env` | |
| `BITGET_API_KEY`, `BITGET_API_SECRET`, `BITGET_API_PASSPHRASE` | Bitget | Yes, or `api_*_env` | |
| `BASED_API_KEY`, `BASED_API_SECRET` | Based | Yes, or `api_*_env` | |
| `BYBIT_API_KEY`, `BYBIT_API_SECRET` | Bybit | Yes, or `api_*_env` | |
| `ONDO_API_KEY`, `ONDO_API_SECRET` | [Ondo Perps](../venues/order-entry/ondo.md) | Yes, or `api_*_env` | Keep both prefixes |
| `QFEX_API_KEY`, `QFEX_API_SECRET` | QFEX | Yes, or `api_*_env` | |
| `KALSHI_API_KEY_ID`, `KALSHI_PRIVATE_KEY_PEM` | Kalshi | Yes, or `*_env` | Ed25519 or RSA PEM private key |
| `RPC_URL` (or `<CHAIN>_RPC_URL`) | Kuru2, Crystal, Univ3, Univ4 | Yes (`https://` required; `RPC_URL` on Monad, or `ETHEREUM_RPC_URL` / `HYPEREVM_RPC_URL` / `BASE_RPC_URL` / `ARBITRUM_RPC_URL` / `ELYSIUM_RPC_URL` for non-Monad Univ3/Univ4) | |
| `RECONCILE_RPC_URL` | Kuru2 | Yes (`https://`, independent host from `RPC_URL`; optional with `--disable-kuru2-reconcile`) | |
| `MAX_FEE_PER_GAS_WEI` | Kuru2, Crystal, Univ3, Univ4 | No | `eth_gasPrice` plus 25%, capped at 500 gwei |
| `MAX_PRIORITY_FEE_PER_GAS_WEI` | Kuru2, Crystal, Univ3, Univ4 | No | 2 gwei (capped at `max_fee_per_gas`) |

- On-chain strategies need `STRATEGY_PRIVATE_KEY` and an `https://` RPC URL
  (`RPC_URL` on Monad; for Univ3/Univ4 on other supported EVM chains, the
  chain-specific `<CHAIN>_RPC_URL` variable) (Kuru2 also requires an
  independent `https://` `RECONCILE_RPC_URL`);
  HelloTrade, Hyperliquid, Lighter, and ATLAS strategies need only the key (on
  Lighter, the API key's private key; on ATLAS, the instruction key's); Phoenix
  needs the Solana wallet key and `venue.rpc_url`; Extended needs `EXTENDED_API_KEY` and
  `STRATEGY_PRIVATE_KEY` (the Stark private key); Kraken needs `KRAKEN_API_KEY` and
  `STRATEGY_PRIVATE_KEY` (the base64 API secret); Coinbase needs
  `COINBASE_API_KEY_NAME` and `STRATEGY_PRIVATE_KEY` (the CDP private key);
  Polymarket needs `STRATEGY_PRIVATE_KEY` (Polygon EVM key) and
  `POLYMARKET_API_KEY`, `POLYMARKET_API_SECRET`, `POLYMARKET_API_PASSPHRASE`;
  OKX, Based, Binance, Bitget, Bybit, Ondo Perps, QFEX, and Kalshi use their own API credential variables
  instead of `STRATEGY_PRIVATE_KEY`.
- **Monad gas fees** (`gas_limit * min(max_fee, base_fee + priority_fee)`):
  - Neither gas variable set: `max_fee` follows `eth_gasPrice` (refreshed every
    second) plus 25%, so a base fee that rises before the transaction lands
    stays under it. It is capped at a 500 gwei default ceiling, and
    `priority_fee` defaults to 2 gwei (never above `max_fee`).
  - `MAX_FEE_PER_GAS_WEI` alone: `max_fee` follows `eth_gasPrice` plus 25% up to
    the configured cap, with the 2 gwei default priority fee (never above
    `max_fee`).
  - `MAX_PRIORITY_FEE_PER_GAS_WEI` alone: `max_fee` follows `eth_gasPrice`
    plus 25%, between the configured tip and the 500 gwei default ceiling (startup
    rejects a tip above 500 gwei unless `MAX_FEE_PER_GAS_WEI` is also set).
  - Both set: fixed fees (startup rejects priority fee above max fee).
- Optional venue-specific tuning variables are listed in
  [Order Entry](../venues/order-entry/README.md).
- A venue setting `private_key_env` reads its key from that variable instead of
  `STRATEGY_PRIVATE_KEY`; see [Several Venues](#several-venues) for key-sharing
  rules.

### Check Before Trading

1. **Offline check** (no secrets, network, or output files):

   ```sh
   monte_bot --config runtime.json --strategy strategy.json --dry-run
   ```

   Rejects unknown config keys by name (so a misspelt limit like
   `max_short_postion` fails here instead of trading without a short limit).
   Warns when an Actor is valued with a book the strategy quotes, our own orders
   included: see `exclude_own_orders` in
   [`Midpoint`](../signals/midpoint.md#behavior-and-validity).

2. **Venue pre-check** (loads secrets, opens [output files](#output-files),
   takes the wallet lock, and runs venue startup checks including resting-order
   cancels and position reads, without sending new orders or connecting to
   NATS):

   ```sh
   monte_bot --config runtime.json --strategy strategy.json \
     --secrets-env secrets.env --live --max-messages 0
   ```

3. **Launch live:**

   ```sh
   target/release/monte_bot \
     --config /data/runtime/kuru2_xaut0usdc/qty_0p002_edge_2bps/runtime.json \
     --strategy /data/runtime/kuru2_xaut0usdc/qty_0p002_edge_2bps/strategy.json \
     --secrets-env /data/runtime/kuru2_xaut0usdc/qty_0p002_edge_2bps/secrets.env \
     --prod-strategy-id 0 \
     --live \
     --nats-url nats://127.0.0.1:4222
   ```

4. **Enable trading:** it loads `Stopped`; verify feeds, balances, and position
   in LiveViewer, then switch the strategy mode to `Normal`.

## Startup Safety & Multi-Venue

### Orders Resting At Startup

A run that terminates without landing its cancels (for example, a fatal venue
error while RPC is down) can leave orders resting on the book. Before trading on
KURU2, Crystal, Aftermath Perps, HelloTrade, Hyperliquid, Kraken, Lighter, ATLAS, Based, Extended,
OKX, Binance, Bitget, Bybit, Coinbase, Travix, or Polymarket, startup:

- cancels every order its account rests in the strategy's market (on ATLAS,
  only the orders this writer placed on its nonce channel);
- re-reads the account and refuses to start unless it is empty;
- retries up to three rounds, one second apart (a cancel can miss an order
  modified by a concurrent fill; persistent orders abort startup);
- logs every cancelled order:

  ```text
  KURU2: cancelling 2 orders resting at startup: [OccupiedSlot { slot: 4, order_id: 700001 }, ...]
  KURU2: no orders rest after 2 startup cancels
  ```

Startup **refuses to start** when it detects:
- **An order in another market:** indicates a shared or misconfigured wallet
  (KURU2 reads only its own market, so it cannot catch this; ATLAS allows
  resting orders on other markets of the same account and refuses another
  writer's resting order on its own market). Startup cancels
  and confirms its own market's resting orders first so they are not left
  unmanaged, leaves the foreign-market order untouched, and then refuses to
  trade. Fatal-error sweeps on Crystal filter to their own market so
  a foreign-market order never blocks cancelling the strategy's own quotes.
- **A pending transaction:** startup refuses without cancelling anything,
  because an earlier run's in-flight transaction could land after startup
  cancels and place an untracked order. Reconcile it first.

**Graceful shutdown** cancels every open order. Venues with cancel-all support
(`cancel_all` in `crates/core/src/venue_capabilities.rs`, currently HelloTrade,
Lighter, EdgeX, Extended, Binance, Based, Bybit, and Polymarket) send one cancel-all per instrument so even untracked orders are
cleared, while still reporting each order individually.

On **KURU2 through Relay**, graceful shutdown also runs a post-cancel sweep: it
stops signing, waits until no in-flight intent can still land, and cancels
anything remaining on the account (see
[Kuru Relay order entry](../architecture/kuru-relay.md)). A lost Relay reply no
longer terminates the run immediately — the worker waits out the intent deadline
and checks on-chain whether it executed, failing only if the chain cannot settle
it.

*(Policy code: `crates/venues/src/resting_at_startup.rs`.)*

### Position At Startup

Because a strategy tracks position from its own fills, a restart without an
account read would trade as if **flat** (zero net exposure). After clearing
resting orders, startup reads the account and initializes position from it
(feeding the Quoter's position limits, inventory **skew** — shifting bid/ask
prices to steer back toward flat — and PnL starting position).

How the venue reports that position differs between perpetuals and spot. A
perpetual venue tracks a signed net position natively (positive when long,
negative when short, zero when flat). A spot venue holds only raw token
balances, and you must pre-fund base tokens to be able to sell — so
`target_base_quantity` defines the base balance that represents your neutral
flat (zero-position) baseline, and any balance above or below it is your long
or short position:

- **Perps** (Aftermath Perps, HelloTrade, Hyperliquid perps, Kraken perps, Lighter, Arcus, ATLAS, Based perps, EdgeX, Extended perps, OKX perps,
  Binance perps, Bitget, Bybit linear, Travix): account position in the instrument.
- **Spot & outcomes** (KURU2, Crystal, Kraken spot, Extended spot, OKX spot, Binance spot, Based spot, Bybit
  spot, Coinbase, Polymarket, Hyperliquid HIP-4 outcomes): account base balance minus `target_base_quantity` in `runtime.json`
  (the base balance held when flat):
  - Fills move base balance by exact fill size, so restarts preserve inventory;
    quote deposits and price moves do not affect it.
  - Base deposits or withdrawals **do** affect it: update `target_base_quantity`
    by the same amount in the same change.
  - Required for live spot strategies. To start flat on current balances, set
    `target_base_quantity` to the current base balance.
  - Balance includes funds reserved/locked by resting orders (none remain after
    startup cancels).
- **Several venues:** each venue's account provides its own instrument's
  position.

The read uses the same venue queries as wallet balances (HelloTrade
`account_summary`, Hyperliquid `clearinghouseState` / `spotClearinghouseState`, Kraken `Balance`, Kraken Futures `positions`, Lighter
`account`, ATLAS `getBalances` and `getPositions`, Extended `balance` / `positions` / `spot/balances`, OKX `balance` /
`positions`, Binance and Based `/api/v3/account` or `/fapi/v2/account`, Bitget
`account/assets` and `position/current-position`, Bybit
`wallet-balance` and `position/list`, Coinbase `accounts`, Polymarket
`/balance-allowance`, Travix
`account/balance` and `position`, Aftermath Perps
`/api/perpetuals/accounts/positions`, KURU2 AccountCore balances, Crystal
deposited/wallet balances) and logs the result:

```text
WETH: base balance 0.046 less target_base_quantity 0.04
KURU2.WETHUSDC: starting from the account's position 0.006
```

- A failed position read aborts startup.
- Legacy `starting_position` / `starting_positions` keys in strategy configs
  load as `0` with a warning to delete them.
- *(Code: `crates/runtime/src/venue_position.rs`.)*

### One Wallet Per Strategy

- Every strategy trades with its own wallet (`STRATEGY_PRIVATE_KEY` has no
  shared fallback). Two strategies on one wallet race on nonces and net their
  positions into one balance.
- Live startup takes an exclusive lock on the signer address under
  `/run/monte-wallets` (provisioned `0700` for `monte` via
  `/etc/tmpfiles.d/monte-wallets.conf`; override with `MONTE_WALLET_LOCK_DIR`). A
  second strategy or `--live --max-messages 0` check using the same key refuses
  to start and names the lock holder.
- KURU2 also locks its AccountCore `account_id` because multiple keys can be
  authorized on one account (through Relay, trading key and funds are separate;
  see [Kuru2 Live](../venues/order-entry/kuru2.md)). Coinbase locks both the
  CDP `api_key_name` and the account's portfolio ID (`retail_portfolio_id`),
  since multiple CDP API keys can share one Coinbase portfolio. OKX, Binance,
  Bybit, and Bitget lock both the hashed API key and the account, since one
  account can hold several API keys.

### Several Venues

One strategy can trade multiple venues (one per instrument its actors trade),
such as a KURU2 Quoter and a Crystal Quoter sharing a
[global position projector](../concepts/actors/global-position.md) (which nets
inventory across venues trading the same underlying asset). List them
under `venues` instead of `venue` in `runtime.json`:

```json
{
  "strategy_id": "Strategy:kuru2_crystal_mon",
  "venues": [
    {"type": "Kuru2", "instrument": "KURU2.MONUSDC", "tick_size": 0.000001,
     "market_address": "0x...", "account_id": 12,
     "target_base_quantity": 2000},
    {"type": "Crystal", "instrument": "CRYSTAL.MONUSDC", "tick_size": 0.000001,
     "market_address": "0x...", "deposited_balances": false,
     "target_base_quantity": 2000}
  ]
}
```

In this example, KURU2 uses Relay so both venues can sign with
`STRATEGY_PRIVATE_KEY` (trading key for KURU2, account owner on Crystal).

- **Key-sharing rule (no nonce collisions):** venues that send on-chain
  transactions directly (Crystal, KURU2 `direct`) consume the key's
  account nonce and cannot share a key with each other. KURU2 via Relay signs
  intents on separate intent nonces, so it may share a key with one direct
  on-chain venue (but not another Relay venue). Aftermath Perps, HelloTrade, Hyperliquid,
  Kraken, Lighter, Arcus, ATLAS, EdgeX, Extended, Coinbase, Travix, and Polymarket never share keys. Validation checks `private_key_env`
  names (default `STRATEGY_PRIVATE_KEY`), and startup checks resolved keys
  before locking. Put all keys in the strategy's single `secrets.env`.
- **One account per Bitget venue:** before any venue is built, startup reads
  the account `uid` of each Bitget key and refuses two venues on one account.
- **Sequential startup:** venues initialize in list order (checks, wallet lock,
  resting-order cancels, position read). Any failure leaves no orders resting.
- **1-to-1 instrument mapping:** every actor's instrument maps to one venue,
  and every listed venue is traded. Each actor is validated against its venue's
  rules (post-only — orders that must rest passively as a maker rather than
  cross the spread — and `modify` support).
- **Unified risk unit:** a fatal error on any venue, an invalid feed, reject
  policies, or drawdown limits (loss from peak PnL) pause or stop all venues
  together.
- **Shutdown:** drains each venue in parallel; a previously failed venue is set
  aside so others still cancel, then shutdown reports it
  (`failed_venues=[crystal(...)]`). Graceful shutdown waits for the slowest
  venue's grace period.
- **Status & pre-checks:** status reports `wallets` in list order (keeping
  `wallet` as the first venue for older viewers). `--live --max-messages 0`
  runs startup checks and cancels across every listed venue.

## Advanced Options

### Proposed Blocks

On-chain feeds (KURU2, Crystal) default to `"finalized"` blocks. To
subscribe to proposed blocks (~0.55 s earlier), set in `runtime.json` and
restart:

```json
"onchain_blocks": "proposed"
```

- Off-chain feeds are unaffected.
- **Trade-off:** abandoned proposals occur roughly once every 2.4 days on
  mainnet; the strategy sees those trades and book state until the recorder
  resyncs and re-seeds the feed (see
  [Proposed Channel](../reference/market-data-spec/onchain-engine.md#proposed-channel)).
- **Simulation difference:** offline simulation still replays finalized blocks
  at finalized receive times.

### Per-Feed Overrides And Custom Feeds

`RuntimeConfig.feed_overrides` configures per-instrument live NATS routing,
Engine feed policy, arriving-data staleness thresholds, and silence timeouts in
`runtime.json` (see [Config Schema](../reference/config-schema.md#runtime-config)
for the full field reference and JSON recipes).

**`strategy.json` `feed_settings` vs `runtime.json` `feed_overrides`:**

- **Put policy overrides in `strategy.json` `feed_settings`** (`seeding_mode`,
  `trades_lead_the_book`, `caps_book_depth`, alongside `max_book_depth_bps`)
  when you want identical Engine feed semantics across offline
  `signal_sampling`, `strategy_simulation`, and live `monte_bot` runs. Put
  `max_feed_silence_seconds` there too, so a simulation pulls quotes when the
  live run would.
- **Put live-only overrides in `runtime.json` `feed_overrides`** for NATS
  routing (`channel`, `subject`), live timing (`stale_age_seconds`), or live-specific adjustments (for example,
  a longer `max_feed_silence_seconds` during a venue incident, or
  switching one live deployment to an external custom channel such as `.bbo`).
- **Field-by-field precedence:** in `--live`, `--shadow-live`, and `--live-sim`,
  `runtime.json` `feed_overrides.<instrument>` overrides `strategy.json`
  `feed_settings.<instrument>` field-by-field, which overrides `SourceExchange`
  defaults. Setting `"seeding_mode": "default"` in `runtime.json` explicitly
  reverts a strategy-level `seeding_mode` back to the venue default.

**`feed_overrides` vs `--subject`:**

- **Use `feed_overrides` in `runtime.json`** for persistent production or shadow
  wiring: switching an instrument to an alternate channel (`"channel": "bbo"` or
  `"proposed"`), pointing it at a user-owned external gateway
  (`"subject": "custom.gateway.btcusdt.bbo"`), or overriding Engine and
  staleness/silence policy (`seeding_mode`, `trades_lead_the_book`,
  `caps_book_depth`, `stale_age_seconds`, `max_feed_silence_seconds`).
  `feed_overrides.<instrument>.channel` supersedes `onchain_blocks` for that
  instrument, and overrides apply uniformly across `--shadow-live`,
  `--live-sim`, and `--live`.
- **Use `--subject`** only for ad-hoc CLI subscription overrides (such as a
  one-off shadow run or wildcard subscription). Passing `--subject` replaces all
  derived subjects for the run without changing `seeding_mode`,
  `trades_lead_the_book`, `caps_book_depth`, `stale_age_seconds`, or
  `max_feed_silence_seconds`.
  It can't name a feed that has a `direct_socket`
  (see [Reading a Recorder Directly](#reading-a-recorder-directly)).

**Multi-channel wildcard rule:**

Every strategy feed must resolve to **exactly one** subject and **exactly one**
live channel; startup refuses if any feed matches zero subjects, overlaps two
patterns on one subject, or matches multiple channels. For multi-channel feeds
— on-chain venues (`default` and `proposed`) and any instrument declaring a
custom `feed_overrides.<instrument>.channel` or alternate
`feed_overrides.<instrument>.subject` (for example an external `.bbo`
publisher) — always name the channel token explicitly in `--subject` patterns:

- **Accepted:** `md.binance.*.default`, `md.binance.*.bbo`,
  `md.binance.btcusdt.bbo`, `md.kuru2.*.proposed`, and `md.*.*.default`.
- **Rejected** (when a feed has multiple channels, such as on-chain
  `default`/`proposed` or a `feed_overrides` custom channel like `bbo`):
  `md.binance.btcusdt.*`, `md.binance.*.*`, `md.binance.>`, `md.kuru2.*.*`, and
  `md.>`. Rejecting channel wildcards guarantees that independent channels
  (such as `default` and a custom `.bbo` or `proposed` stream) — which run
  under independent publisher sessions — can never mix into one feed.

Single-channel venues without a custom channel override (for example OKX or
Binance on `default` alone) still accept venue wildcards such as `md.okx.>`
when no other `--subject` pattern overlaps.

**Staleness recovery hysteresis and derived silence limits:**

- **Recovery hysteresis:** when `stale_age_seconds` overrides the default `30` s
  arriving-data staleness threshold, a stale feed recovers only once arriving
  data is younger than `min(2 s, stale_age_seconds / 2)`. Limits of `4` s or
  more keep the standard `2` s recovery threshold; tighter limits (such as
  `1.0` s) recover under half the limit (`0.5` s) so the feed does not flap
  between stale and fresh.
- **Explicit and derived silence timeout:** set the strategy's
  `feed_settings.<instrument>.max_feed_silence_seconds`, or for this live run only
  `feed_overrides.<instrument>.max_feed_silence_seconds` (or the
  deprecated top-level `max_feed_silence_seconds` map — never both for
  the same instrument) whenever you want to decouple arriving-data staleness
  from quiet-market silence tolerance; explicit silence limits always take
  precedence. When none sets an instrument that overrides
  `stale_age_seconds`, the silent-feed timeout derives from `stale_age_seconds`:
  `stale_age_seconds` on off-chain feeds and `60 s + stale_age_seconds` on
  on-chain feeds (matching the 1-minute on-chain book snapshot cadence).

**Validation workflow before trading live:**

1. **Offline schema and policy check (`--dry-run`):** validates `runtime.json`
   and `strategy.json` (`deny_unknown_fields`, feed membership,
   `channel`/`subject` mutual exclusion and token syntax, `stale_age_seconds`
   and `max_feed_silence_seconds` bounds and duplicate checks) and merges
   `feed_overrides` over `feed_settings` into `StrategyEngine` without
   writing files or contacting NATS or venues:

   ```sh
   target/release/monte_bot \
     --config /path/to/runtime.json \
     --strategy /path/to/strategy.json \
     --dry-run
   ```

2. **Subject resolution and runtime check (`--shadow-live --max-messages 0`):**
   validates derived or `--subject` subscriptions (including the multi-channel
   wildcard rule), constructs `ShadowRuntime` with staleness and silence limits,
   and prints `subjects=...` so you can verify every feed's resolved NATS
   subject before connecting to NATS:

   ```sh
   target/release/monte_bot \
     --config /path/to/runtime.json \
     --strategy /path/to/strategy.json \
     --shadow-live \
     --max-messages 0
   ```

3. **Live NATS shadow verification (`--shadow-live`):** connects to NATS on the
   resolved subjects and verifies seeding, book updates, and staleness behavior
   against live envelopes without sending real orders:

   ```sh
   target/release/monte_bot \
     --config /path/to/runtime.json \
     --strategy /path/to/strategy.json \
     --prod-strategy-id 0 \
     --shadow-live \
     --nats-url nats://127.0.0.1:4222
   ```

Note: Monte's native Binance recorder already subscribes to `@bookTicker` (and
Spot SBE `@bestBidAsk`) and arbitrates real-time BBO directly onto the
`.default` channel with live/replay parity, so no `.bbo` channel override is
needed for standard Binance deployments (see
[Binance Market Data](../venues/market-data/binance.md)).

### Reading a Recorder Directly

A recorder's messages normally reach a strategy through the NATS server, which
adds a hop. When both run on one host, the strategy can instead read them from
the recorder's shared memory. It is off by default, and set per feed, so a
strategy can read its busiest feed directly and the rest through NATS.

1. Turn on the recorder's
   [direct socket](recorder-setup/README.md#direct-socket).
2. Name that socket in the strategy's `runtime.json`:

   ```json
   "feed_overrides": {
     "BINANCE.BTCUSDTP": {"direct_socket": "/run/monte-md-binance-perp/md.sock"}
   }
   ```

3. Run the strategy as the user the recorder runs as, and restart it.

At startup it logs `reading market data directly from <path>`, and the status
line counts these messages under `direct_delivery_*`, apart from `delivery_*`
for NATS.

To make messages arrive sooner without giving each strategy a core, run the
host's [direct waker](recorder-setup/README.md#direct-waker).

What to expect:

- **A recorder restart cancels the strategy's orders.** It keeps running,
  reconnects, and quotes again once the feed has a new book, which can take up
  to a minute. Through NATS, the same restart leaves orders resting. See
  [Feeds read straight from a recorder](../architecture/feed-validity.md#feeds-read-straight-from-a-recorder).
  This also applies to a feed with `requires_book: false`.
- **Falling too far behind shuts the strategy down.** Once it has a whole buffer
  of unread messages (16 MiB by default), it cancels its orders and exits, and
  stays down until someone restarts it.
- **It never falls back to NATS.** While the socket can't be reached, the feed
  stays invalid, the strategy doesn't quote, and it logs `cannot read market
  data directly from <path>` with the reason, then again every minute. It can
  start before the recorder.
- **A market the recorder doesn't record** can't be told from a quiet one, so a
  feed that has sent nothing 90 seconds after connecting is logged as an error.
- **One path per feed.** `--subject` patterns that would also deliver the feed
  through NATS are refused at startup, because every message would be applied
  twice.
- **NATS still matters.** Other feeds, strategy status, and control commands use
  it, and losing it still stops a strategy that reads any feed through it.
- **Modes:** `--live` and `--live-sim` support this. `--shadow-live` refuses a
  config that sets it, so try it with `--live-sim` first.

### Venues

Each venue differs in order entry, funding, startup checks, modify support, and
fill delivery. See [Order Entry](../venues/order-entry/README.md) for the
comparison table and per-venue setup.

### Busy Polling And CPU Pinning

Off by default. Both shadow and live modes accept two flags that trade a
dedicated CPU core for lower wakeup latency:

- `--busy-poll`: spins on its market data instead of sleeping in the kernel
  (consumes 100% of one core continuously).
- `--pin-cpu N`: pins the live loop thread to CPU `N` after startup (earlier
  helper threads keep the unit's CPUs; threads spawned later inherit the pin).

Always use both flags together **and** isolate CPU `N` under
`cpu_isolation.strategies` in `production-services.json` (see
[CPU isolation](host-tuning.md#cpu-isolation)). Do not exclude `N` from
`system.slice` alone — strategy units live in `system.slice`, so pinning would
fail. Every strategy unit already gets `CPUWeight=1000` (see
[CPU weights](host-tuning.md#cpu-weights)).

Evaluate impact using the status line's `delivery_*` (wakeup) and `envelope_*`
(turnaround) timings
([Envelope Timing](../architecture/prod-strategy-architecture.md#envelope-timing)).

## Outputs & Logging

### Output Files

Shadow and live runs write one set of files per run into `--output-dir`
(default `/data/post_trade/<strategy name>`, where `<strategy name>` strips the
`Strategy:` prefix from `strategy_id`):

```text
<output dir>/<session_id>-post_trade.jsonl    action and fill records
<output dir>/<session_id>-actions.csv         actions, as CSV
<output dir>/<session_id>-responses.csv       acks, rejects, and every other response but fills, as CSV
<output dir>/<session_id>-fills.csv           fills, as CSV
<output dir>/<session_id>-strategy_log.jsonl  durable strategy log (below)
```

- **`session_id`** matches the status payload shown in LiveViewer
  (`<strategy name>-<UTC start>-<pid>`, e.g.
  `kuru2_monusdc-20261123T153012Z-4242`), so restarts never overwrite prior
  runs and files sort chronologically.
- **Fills** have the same columns as responses. The file is created with its
  header at startup, so one with only a header means nothing has filled. Runs
  from older builds have no fills file: their fills are `fill` rows in the
  responses file.
- **Totalling fills:** subtract the `fill_reversed` rows in the responses file,
  which are trades the venue cancelled after reporting them. See
  [Reversed fills](../core-workflow/post-trade-analysis.md#reversed-fills).
- Dry runs write nothing.
- Even under `UMask=0077`, the process adds group-read bits on output files (and
  group-traverse on the output dir) so operators in the service group can
  inspect runs without `sudo`.

The action CSV identifies the packet that drove each live or shadow action,
including cancels caused by a sequence gap or stale envelope. To match an
action to an archived envelope, join on `trigger_exchange`, `trigger_instrument`,
`trigger_channel`, `trigger_publisher_session_id` and `trigger_publisher_sequence`.
Each channel has its own counter. The optional `trigger_source_sequence` comes
from the exchange envelope. The top-level `instrument` is the instrument traded.

One packet can drive several orders. Missing values are empty in CSV. JSONL
groups the same fields under `market_data_trigger` without the `trigger_`
prefix. Older records and actions without a triggering packet, such as
timer-driven feed silence cancels, omit that object.

### Strategy Log File

Both modes write every venue ack, fill, reject, mode change, and runtime error
to `<session_id>-strategy_log.jsonl` — the durable copy of what LiveViewer
streams on `strategy.<id>.log`.

Each line is one JSON entry tagged with its batch `sequence`:

```json
{"sequence":2,"timestamp_ns":1792269268122029568,"kind":"cancel_ack","internal_order_id":"Strategy:test|Quoter:q|buy|1","instrument":"KURU2.XAUT0USDC","side":"buy","price":3300.84,"quantity":0.05,"message":null,"transaction_hash":"0x5d0c...e41a"}
```

- **`kind`:** `ack`, `cancel_ack`, `modify_ack`, `fill`, `reject`,
  `cancel_reject`, `modify_reject`, `error`, `warn`, or `info`. Modifies log
  once as the new order's `modify_ack` or `modify_reject`.
- **Rejects:** `reject`, `cancel_reject`, and `modify_reject` include a stable
  `reject_reason` code (such as `order_already_filled`, `replaced_order_gone`,
  `post_only_would_cross`, or `reverted`) alongside the venue's raw `message`.
- **Mode transitions:** logged as `strategy mode <from> -> <to>: <reason>`
  (also printed to the journal) with the cause (startup, control command,
  invalid/recovered PnL marks, drawdown, submit reject policy, or shutdown).
  Transitions to `Stopped` log as `error`; others as `info`.
- **Non-blocking I/O:** the status-publisher thread writes and flushes after
  each batch, never the trading loop. A full telemetry queue drops a whole batch
  (visible as a gap in `sequence`), and disk write failures log once without
  stopping trading.
