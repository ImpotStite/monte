# Production Setup: Recording, Modeling, and Live Trading

> **Just want to try it locally first?** Start with the 5-minute
> [Local Quickstart](../quickstart.md) — no cloud server, Postgres database, or
> API keys required.
>
> **New to trading terminology?** Read the 5-minute
> [Trading & Market-Making Primer](../trading-primer.md) first for plain-English
> definitions (`BBO`, `bps`, `edge`, `maker`/`taker`, `spot` vs. `perp`, and
> more).

This guide walks through the full production setup: set up research locally and
recording on a cloud server, then fit a valuation and run it as a strategy. The
example trades `KURU2.MONUSDC`, predicting `COINBASE.MONUSD` from signals on
other MON markets.

## Before You Start

| Requirement | Minimum setup | Notes |
| --- | --- | --- |
| **Recording / trading server** | 1 Debian or Ubuntu server with SSH access | Hetzner Server Auction (~$30/mo) works well; mount a data volume at `/data`. |
| **Postgres database** | 1 managed Postgres DB (e.g. Neon) | Stores the segment index and hourly stats for the Data Dashboard. |
| **Private control repo** | 1 empty private Git repo | Holds your host and services configs (`deploy/colos.csv`, `production-host.json`, `production-services.json`); never committed to `monte`. |
| **Object storage** *(optional)* | S3-compatible bucket + `rclone.conf` | Needed only if you want remote backups or a separate research host. |
| **Local tools** | Git, Rust `1.95+`, Python `3.10+` (`3.12` for notebooks), Node.js (for Dashboard) | — |

> **Manual vs. AI-assisted steps:** Blockquoted prompts in steps 3, 6, 8, 9,
> and 10 can be pasted into an AI coding tool (Claude Code, Codex, Cursor,
> Antigravity) to automate the setup, or you can run the linked manual guides
> directly ([Deployment](deployment.md), [Fitting a Model](../core-workflow/fitting-a-model.md),
> [Running Live Strategies](live-strategies.md)).

## Contents

- [What runs where](#what-runs-where)
- [1. Check out the repo](#1-check-out-the-repo)
- [2. Prepare a recording server](#2-prepare-a-recording-server)
- [3. Open the repo in your AI tool](#3-open-the-repo-in-your-ai-tool)
- [4. Create a Postgres database](#4-create-a-postgres-database)
- [5. Configure `.env`](#5-configure-env)
- [6. Record market data](#6-record-market-data)
- [7. Open the Data Dashboard](#7-open-the-data-dashboard)
- [8. Fit a model and test on other dates](#8-fit-a-model-and-test-on-other-dates)
- [9. Put the valuation into a production strategy](#9-put-the-valuation-into-a-production-strategy)
- [10. Watch the strategy in LiveViewer](#10-watch-the-strategy-in-liveviewer)

## What runs where

| Component | Usual location | Job |
| --- | --- | --- |
| Recorder | Prod | One per venue: record market data to disk for replay and publish it live. |
| Postgres | Managed database | Store the segment index and computed hourly market stats. |
| Data Dashboard | Local machine or Vercel | Read Postgres to show coverage and statistics. |
| Signal sampling and strategy simulation | Prod | Replay recorded data with a signal sampling spec to produce a sample table for fitting, or with a strategy config to run a strategy simulation. |
| Python research | A control host: your laptop or a sandbox | Build signal sampling specs, orchestrate remote replay, fit models, and produce valuation and strategy JSON. |
| Strategy process | Prod | Load JSON, subscribe to live market data, and submit orders. |
| LiveViewer | Prod, opened through an SSH tunnel | Show live order-book ladders (price levels with resting bid/ask sizes) and strategy status, and send operator controls. |

- Recorders (`recorder <venue>`), signal sampling and strategy simulation,
  the strategy process (`monte_bot`), and LiveViewer are Rust binaries built
  from this repo on prod. Recorders run as systemd services; Based, Binance,
  Bitget, Bybit, Gate, KuCoin, and OKX get one per category (`spot` for direct
  token markets and `perp` for perpetual futures, whose instrument IDs carry a
  trailing `P` such as `BINANCE.MONUSDTP`).
- The sample table can come back to the control host without copying the
  market-data archive. A control host also deploys the other hosts; see
  [Control Hosts](host-roles.md#control-hosts).
- Production uses the exported signal configuration; the Python fitting
  process does not need to stay running.
- Python service helpers also run on prod, for indexing and scheduled stats.

## 1. Check out the repo

```sh
git clone https://github.com/monad-xyz/monte.git
cd monte
```

- You need Git, Python, and Rust.
- Rust: the workspace pins `1.95.0` in `rust-toolchain.toml` (minimum `1.95` in `Cargo.toml`).
- Python: use 3.12 for the research notebooks. The core package under `src/`
  needs only the standard library (`PYTHONPATH=src`); install the notebook
  libraries in a virtualenv for model fitting:

  ```sh
  python3.12 -m venv .venv
  source .venv/bin/activate
  python -m pip install pandas numpy scipy matplotlib jupyter
  ```

- The Data Dashboard also needs Node.js with `--env-file` support, and npm.

## 2. Prepare a recording server

- Size CPU, memory, and disk for the instruments you will record. The host
  installer targets Debian/Ubuntu.
- Hetzner is a good, inexpensive option: a dedicated server from its
  [Server Auction](https://www.hetzner.com/sb) runs around $30/month. Auction
  prices move with demand, and its dedicated servers are in Germany and
  Finland only, so weigh that against the latency guidance below.
- Choose the location by latency to the data and execution endpoints you need.
  Check current provider prices before ordering storage or compute.
- Select your SSH public key when creating the server. Without one, run
  `ssh-keygen -t ed25519` locally and add the public key to the provider. Keep
  the private key local.
- Add an SSH alias `prod` (server IP, login user, key) to your local SSH config
  and test it:

  ```sh
  ssh prod 'hostname'
  ```

- Use a separate data volume when archive growth requires it. Mount it at
  `/data`, make the mount persist across restarts, and confirm
  `/data/market_data` is on the intended disk.

## 3. Open the repo in your AI tool

Open the local checkout in your AI coding tool and confirm its terminal can use
the same SSH connection; access from your own terminal alone is not enough.

> Run `ssh prod 'hostname'` to verify access. Read `AGENTS.md` and the deployment
> docs, starting with "Set Up a Host". Set up this repository at
> `/srv/monte` on prod. Install the required Rust toolchain and build
> dependencies there. Use the repo's host deployment helpers where possible.

[Set Up a Host](deployment.md#set-up-a-host) walks through the
two configs that drive the setup and the helper that installs a host's
services.

## 4. Create a Postgres database

- Segments live on the server's disk. Postgres holds the segment index (which
  instrument each segment contains, its time range, and its storage status)
  and the hourly market stats. The Data Dashboard reads it.
- Create a database and copy its connection URL. The dashboard supports a Neon
  connection through `DATABASE_URL`; you can host Postgres elsewhere.
- Use one database for both the segment index and the dashboard. Size it for
  the expected index size and query load.

## 5. Configure `.env`

```sh
cp -n .env.example .env
```

Set these values, replacing the placeholders. Local `.env` values do not reach
remote systemd services: ask your AI to install the service values in
`/etc/monte/monte.env` on prod as well.

```dotenv
# Local dashboard:
DATABASE_URL=postgresql://user:password@host/db?sslmode=require

# Segment index and hourly stats services: use the SAME database URL.
MARKET_DATA_SEGMENTS_DATABASE_URL=postgresql://user:password@host/db?sslmode=require
MARKET_STATS_DATABASE_URL=postgresql://user:password@host/db?sslmode=require

# Paths on prod, used when Rust runs there:
MARKET_DATA_ROOT=/data/market_data
SIGNAL_SAMPLING_ROOT=/data/samples

# Monad RPC for the on-chain markets. Monad's public endpoints work; set
# your own for higher rate limits or archive history:
RPC_URL=https://rpc.monad.xyz
RPC_WEBSOCKET_URL=wss://rpc.monad.xyz
```

- Use local output paths when Python writes files on your own machine.
- `CLICKHOUSE_URL` is needed only for backfills from that historical source.
- Add venue API credentials when a recorded or execution venue requires them.
- Object-storage credentials are needed only if you enable uploads; the
  dashboard needs only `DATABASE_URL`.
- Keep secrets out of Git.

## 6. Record market data

Record every instrument the model and strategy use: the instrument you trade,
the prediction target, and the reference instruments the signals read:

> Set up persistent market-data recording on prod for KURU2.MONUSDC,
> COINBASE.MONUSD, KRAKEN.USDCUSD, BYBIT.MONUSDT, OKX.MONUSDT,
> BINANCE.MONUSDTP, and OKX.MONUSDTP. List each one under its recorder's
> `instruments` in my control repo's `deploy/hosts/fal0/production-services.json`. Write recordings to
> `/data/market_data`. Configure the segment spool and the Postgres ingestion
> timer, including the segment index tables. Verify that finalized segments
> appear on disk and that their time ranges appear in Postgres. Show me the
> service names and how to read their logs.

- First set up a control repo from
  [`control-repo-example/`](../../control-repo-example/README.md) and point
  `MONTE_CONTROL_REPO` at it. Name the server's location as
  a colo there: give it a row in `deploy/colos.csv`, ideally a three-letter
  abbreviation such as `fra`, then set that `colo` in the services config.
  See [Set Up a Host](deployment.md#set-up-a-host).
- Start from the example's `deploy/hosts/fal0/production-services.json`
  (`fal0` is just the example host alias from `control-repo-example/` — replace
  it with your own host alias folder) and select the recorders you need: `kuru2`,
  `coinbase`, `kraken`, `bybit-spot`, `okx-spot`, `binance-perp`, and
  `okx-perp`. Each recorder's `instruments` lists the instruments it records on
  this host; set them to the instruments above, since the example's lists are
  only a starting set. The file is in your control repo, so your choice never
  shows up as a diff here. [Deployment](deployment.md) covers service generation
  and the separate ingestion and upload jobs.
- KURU2 has no on-chain book to walk, so a first recording has to start at the
  markets' deployment (`START_BLOCK` 113639000, as in the example services
  config) and catch up from there; later runs seed from the archive's newest
  book snapshot. Starting anywhere later means an empty book, which the
  recorder refuses unless `ALLOW_EMPTY_BOOK_START=true`. See
  [KURU2 seeding](../venues/market-data/kuru2.md#seeding).
- A running recorder is not enough: verify the segment index advances. Coverage
  appears only after segments are finalized and the ingestion job runs.
- Upload to object storage is separate from registering local segments in
  Postgres.

## 7. Open the Data Dashboard

```sh
cd data-dashboard
npm ci
npm run dev
```

- Open [http://127.0.0.1:8789](http://127.0.0.1:8789); Ctrl-C stops it.
  Return to the repo root (`cd ..`) for the remaining steps.
- Confirm every instrument you record is listed with data from the last 24
  hours.
- On the Availability page, select venues, instrument families, and UTC dates, and confirm overlapping
  coverage for every model input.
- It queries Postgres directly; you do not need local copies of the segments.
- For a persistent dashboard, import the repo into Vercel with Root Directory
  `data-dashboard` and the same `DATABASE_URL`, then deploy. See
  [the dashboard setup](../../data-dashboard/README.md).

## 8. Fit a model and test on other dates

A few hours of overlapping coverage is enough to try the workflow end to end;
a meaningful fit needs several days, so the training, validation, and test
splits can each cover different dates. Pick a prediction target for the same
underlying asset: to trade `KURU2.MONUSDC`, predicting `COINBASE.MONUSD` is
reasonable. Price discovery for MON happens primarily on deeper, faster
centralized venues and on-chain books like KURU2 tend to react with a lag
(cross-venue lead-lag), so predicting a liquid centralized venue produces a
cleaner fair value than predicting the thinner local book directly. Both
represent MON, but `KURU2.MONUSDC` is quoted in USDC (a dollar-pegged
stablecoin whose market price can drift slightly from $1 USD) while
`COINBASE.MONUSD` is quoted in USD, so divide the target by `KRAKEN.USDCUSD` to
convert it to USDC and take the USDC/USD spread out of what the model has to
learn. The valuation still has to handle the remaining venue price differences.

> Fit a valuation for a strategy that trades KURU2.MONUSDC.
>
> - Choose reasonable training, validation, and test date splits.
> - Use COINBASE.MONUSD divided by KRAKEN.USDCUSD as the prediction target,
>   so it is in USDC like KURU2.MONUSDC.
> - Build reasonable signal sets from these reference instruments:
>   BYBIT.MONUSDT, OKX.MONUSDT, BINANCE.MONUSDTP, and OKX.MONUSDTP.
> - Sample on trades in all of the reference instruments.
> - Use time lookaheads of 1s, 2s, 4s, and 8s, and BBO (Best Bid and Offer)
>   quantity-change lookaheads of 16, 32, and 64 changes.
> - Fit with linear regression (you can also experiment with other models such
>   as Lasso, Ridge, or decision trees).
> - Run a strategy simulation of KURU2.MONUSDC on the test dates with a
>   reasonable quoting configuration: start from a 4 bps (`1 bps = 0.01%`)
>   baseline edge (margin placed above/below fair value) and choose reasonable
>   values for the other parameters.
> - Report PnL, fills, inventory, and drawdown, and compare against a simple
>   midpoint (`(best bid + best ask) / 2`) valuation.

- Select models and parameters on the validation dates; keep the test dates
  out of both.
- If the data does not cover separate training, validation, and test dates,
  record more before trusting the results.
- See [Fitting a Model](../core-workflow/fitting-a-model.md) and
  [Build a Strategy](../core-workflow/build-a-strategy.md).

## 9. Put the valuation into a production strategy

The fitted valuation becomes the pricing signal for the traded instrument; the
prediction target and the execution instrument can differ.

> Build a strategy JSON that uses this fitted valuation to quote KURU2.MONUSDC.
> Carry over the tested quoting and risk parameters. Configure all required
> live feeds and the execution account on prod. Validate the runtime and
> strategy JSON files, then run in shadow mode and inspect the output. Use the
> deployment workflow to enable live execution when I ask to start trading.

- The Rust strategy process loads the JSON, subscribes to live market data,
  evaluates the valuation, and submits orders to the configured venue.
- Two KURU2 requirements catch people out: `feeds` must include
  `KURU2.MONUSDC` itself, because maker fills (your resting limit orders
  getting filled) come from its live stream, and the funds must sit in
  AccountCore rather than the wallet, deposited before the first run. See
  [Kuru2 Live](../venues/order-entry/kuru2.md).
- Commands and services: [Running Live Strategies](live-strategies.md)
  and [Deployment](deployment.md).
- Keeping each prod strategy's configs and history in a team repo:
  [Tracking Production Strategies](strategy-repo.md).

## 10. Watch the strategy in LiveViewer

LiveViewer shows live order-book ladders from the recorders, each strategy's
status, resting orders, and logs, and the operator controls. Use it to check
the shadow run before enabling live execution.

> Enable the LiveViewer service on prod in the deployment config, install it,
> and confirm its health check passes.

- It binds to `127.0.0.1:8787` on prod. Do not expose that port publicly;
  forward it instead:

  ```sh
  ssh -N -L 8787:127.0.0.1:8787 prod
  ```

- Open [http://127.0.0.1:8787](http://127.0.0.1:8787), add ladders for
  `KURU2.MONUSDC` and `COINBASE.MONUSD`, and find your strategy in the strategy
  table. See [LiveViewer](../core-workflow/live-viewer/README.md).
