# Using Testnets Instead of Mainnet

When testing order-entry plumbing, wallet delegation, API signing, or a new
venue integration without risking mainnet funds, you can point `monte_bot` (and
on-chain recorders) at a venue's testnet or staging deployment.

> **Shadow mode vs. testnet:** If you only want to validate signals, quoting
> logic, or risk caps against live mainnet books without sending orders, run
> `monte_bot` in [shadow mode](live-strategies.md) (`--shadow-live`). Use a
> testnet when you need end-to-end order submission, fills, cancels, and
> startup/shutdown reconciliation against a real venue or chain.

---

## Venue Support Matrix

Every venue defaults to **mainnet** when `network` (or URL override) is omitted.

| Venue | Testnet / Staging Config | Notes |
|---|---|---|
| `Binance` | `"network": "testnet"` | Switches Spot (`testnet.binance.vision`) and USD-M (`testnet.binancefuture.com`) REST/WS endpoints. |
| `Bybit` | `"network": "testnet"` | Switches to `api-testnet.bybit.com` and `stream-testnet.bybit.com`. |
| `Okx` | `"network": "testnet"` | Connects to OKX Demo Trading (`x-simulated-trading: 1`). |
| `Hyperliquid` | `"network": "testnet"` | Switches to `api.hyperliquid-testnet.xyz` and testnet EIP-712 signing domain. |
| `Lighter` | `"network": "testnet"` | Switches to Lighter's testnet API and chain domain. |
| `Extended` | `"network": "testnet"` | Switches to Extended's testnet API. |
| `Arcus` | `"network": "testnet"` | Switches to `api.testnet.arcus.xyz`. Needs a separate API key and test collateral, both from `testnet.arcus.xyz`. |
| `Based` | `"network": "testnet"` | Switches to `api-testnet.based.trade`. |
| `HelloTrade` | `"network": "testnet"` | Switches to HelloTrade's staging environment. |
| `Travix` | `"network": "staging"` | Switches to Travix's staging environment. |
| `Polymarket` | `"network": "amoy"` | Switches to Polygon Amoy testnet signing domain. |
| `Kuru2` | Determined by `RPC_URL` | Reads `eth_chainId` from `RPC_URL`. Chain `10143` automatically selects `relay.testnet.kuru.io` and Kuru's Monad testnet `AccountCore`/`KuruTradingWallet` deployments (overrideable via `KURU_RELAY_URL`, `KURU_ACCOUNT_CORE`, `KURU_TRADING_WALLET_DELEGATE`). |
| `Crystal` | `"network": "testnet"` | Monad testnet (chain `10143`). Requires `router_address` (the default router is mainnet); the recorder reads `RPC_URL` and `CRYSTAL_ROUTER_ADDRESS` (see [Crystal order entry](../venues/order-entry/crystal.md)). |
| `Univ3`, `Univ4` | `"chain_id": <id>` | Multi-chain EVM registry (`KNOWN_CHAINS` in `monte_venues::evm::chains`). Monad testnet (`10143`) is registered with `MONAD_TESTNET_RPC_URL` and Monad `gas_limit` billing; CLMM factory/pool-manager addresses must be configured or registered for the target chain. |
| `Atlas`, `AftermathPerps`, `Qfex` | URL overrides | No `network` enum; override `api_url` / `websocket_url` (`Atlas`), `grpc_url` / `graphql_url` / `api_url` (`AftermathPerps`), or `rest_url` / `websocket_url` (`Qfex`). |
| `Coinbase`, `Kraken` | Mainnet only | No testnet configuration currently supported. |

---

## Configuring a Strategy for Testnet

### 1. Off-Chain / CEX Venues

Applies to venues configured with `network` in `runtime.json`:

- `"network": "testnet"` — `Binance`, `Bybit`, `Okx`, `Hyperliquid`, `Lighter`, `Extended`, `Arcus`, `Based`, `HelloTrade`
- `"network": "staging"` — `Travix`
- `"network": "amoy"` — `Polymarket`

Add the `network` field to the `venue` block in your `runtime.json`:

```json
"venue": {
  "type": "Bybit",
  "instrument": "BYBIT.BTCUSDTP",
  "category": "linear",
  "symbol": "BTCUSDT",
  "tick_size": 0.1,
  "leverage": 5,
  "network": "testnet"
}
```

Use dedicated testnet credentials (API keys and/or signing keys, depending on
the venue) in a separate `--secrets-env` file (for example
`secrets.testnet.env`), never your mainnet secrets file:

```bash
# secrets.testnet.env (chmod 600)
BYBIT_API_KEY=<testnet-key>
BYBIT_API_SECRET=<testnet-secret>
```

Validate before running live:

```bash
monte_bot --config runtime.testnet.json --strategy strategy.json --validate-only
```

### 2. On-Chain Monad Venues (`Crystal`, `Kuru2`)

For **`Crystal`** on Monad testnet (chain `10143`), set `"network": "testnet"`
and provide the testnet `router_address` and `market_address` in `runtime.json`
(because the default router is the mainnet deployment):

```json
"venue": {
  "type": "Crystal",
  "instrument": "CRYSTAL.MONUSDC",
  "network": "testnet",
  "router_address": "0x...",
  "market_address": "0x...",
  "tick_size": 0.000001,
  "deposited_balances": false,
  "target_base_quantity": 2000
}
```

For **`Kuru2`** on Monad testnet, point `RPC_URL` in your `--secrets-env` file
at a Monad testnet HTTPS endpoint and set `market_address` (and `account_id`
for Relay mode) to your testnet market and account. Kuru2 reads `eth_chainId`
at startup and automatically selects the Monad testnet Relay URL and contract
deployments for chain `10143`.

Your `--secrets-env` file for an on-chain testnet strategy should hold **only**
a testnet RPC and a dedicated testnet wallet key:

```bash
# secrets.monad-testnet.env (chmod 600)
RPC_URL=https://testnet-rpc.monad.xyz
STRATEGY_PRIVATE_KEY=0x<dedicated-testnet-key>
```

> **Never reuse a mainnet private key or API key on testnet.** Even when a
> testnet has no monetary value, reusing keys increases blast radius if a
> testnet config or log is shared, and `monte_bot`'s local wallet lock will
> refuse two processes sharing the same signer address.

---

## Chain ID & Gas Safety Checks

- **Fail-fast `eth_chainId` verification:** Venues that declare a target chain
  (such as `Crystal` with `"network": "mainnet"` vs. `"testnet"`) verify
  `eth_chainId` against the configured RPC *before* reading market parameters
  or sending transactions. If `RPC_URL` serves chain `143` (Monad mainnet)
  while the config says `"network": "testnet"` (`10143`), startup aborts
  immediately with a chain-mismatch error.
- **Monad gas billing:** Both Monad mainnet (`143`) and Monad testnet (`10143`)
  bill `gas_limit * effectiveGasPrice` rather than `gasUsed`. `monte`'s shared
  EVM chain registry (`monte_venues::evm::chains`) flags both chains with
  `bills_gas_limit = true`, so gas telemetry matches on-chain charges.
- **Multi-chain RPC env vars:** Multi-chain EVM venues (`Univ3`, `Univ4`)
  resolve RPC URLs per chain ID via `ChainSpec::http_rpc_env` (for example
  `RPC_URL` for Monad mainnet `143` and `MONAD_TESTNET_RPC_URL` for Monad
  testnet `10143`).

---

## Recording and Replaying Testnet Market Data

If you record testnet market data to feed a testnet strategy or run offline
simulations:

1. **Isolate the output directory:** Set a dedicated `MARKET_DATA_ROOT` (or
   `DATA_DIR` for off-chain recorders) and a separate NATS server/subject from
   mainnet recordings. On-chain venues like `KURU2` and `CRYSTAL` use
   the same `VENUE.SYMBOL` instrument ID format on mainnet and testnet, so
   writing testnet segments into a mainnet archive directory would mix the two.
2. **Point the recorder at the testnet RPC and contracts:** Set `RPC_URL` (and
   `RPC_WEBSOCKET_URL` if applicable) to your testnet endpoint, plus any
   venue-specific contract overrides (for example `CRYSTAL_ROUTER_ADDRESS` for
   Crystal).
3. **Run `monte_bot` against the testnet live stream:** Pass `--nats-url` (or
   set `NATS_URL`) pointing at the testnet NATS server, or replay segments from
   the testnet `MARKET_DATA_ROOT` directory, so signals and order entry are on
   the same network.
