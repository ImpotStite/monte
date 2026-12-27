# Deployment

This page covers provisioning, configuring, and updating production and research
hosts from a control host (your laptop or sandbox).

Related docs:
- [Host Roles](host-roles.md) — prod vs. research vs. control hosts, colos, and
  research routing.
- [Host Tuning](host-tuning.md) — CPU weights, CPU isolation / busy polling, and
  segment compaction.
- [Segment Pipeline & Troubleshooting](segment-pipeline.md) — spool ingestion,
  uploads, diagnostics, missing segments, and unresolved markets.
- [Users And Permissions](users-and-permissions.md) — accounts and file modes.
- [Live Deployment Design](../architecture/live-deployment-design.md) —
  underlying architecture.

## Contents

- [How Deployment Works](#how-deployment-works)
- [Set Up a Host](#set-up-a-host)
  - [Phase 1: Prepare your control repo and server](#phase-1-prepare-your-control-repo-and-server)
  - [Phase 2: Configure and run the installer](#phase-2-configure-and-run-the-installer)
  - [Phase 3: Finish setup on the server](#phase-3-finish-setup-on-the-server)
- [Research Host](#research-host)
- [Update a Host](#update-a-host)
  - [Pull and rebuild](#pull-and-rebuild)
  - [Build on another host](#build-on-another-host)
  - [Running commit](#running-commit)
- [Releases](#releases)
- [Reference](#reference)
  - [Services config](#services-config)
  - [Recorded instruments](#recorded-instruments)
  - [What the helper installs](#what-the-helper-installs)
  - [LiveViewer](#liveviewer)
  - [What root installs](#what-root-installs)
  - [Automatic restarts](#automatic-restarts)

## How Deployment Works

Deployment is driven from your **control host** using two repositories: this
repo (`monte`) for code and deployment scripts, and a separate private
**control repo** (`$MONTE_CONTROL_REPO`) that holds your host and service
configs.

```mermaid
flowchart LR
    subgraph Control["Control host (laptop / sandbox)"]
        Repo["monte (scripts)"]
        Ctrl["$MONTE_CONTROL_REPO (configs)"]
    end
    subgraph Target["Target host (prod / research)"]
        Code["/srv/monte (owned by monte)"]
        Units["/etc/monte + systemd units"]
        Data["/data/market_data/{colo}"]
    end
    Repo -->|hosts.py / ship-release.py over SSH| Target
    Ctrl -->|committed configs| Repo
```

### Pieces at a glance

| Piece | Lives in | Purpose |
| --- | --- | --- |
| `deploy/colos.csv` | Control repo | Lists valid colo names (e.g. `fal`, `tok`) so typos never create rogue data trees. |
| `deploy/hosts/<alias>/production-host.json` | Control repo | **How to reach & bootstrap a host:** SSH settings, git repo/branch, `rclone.conf` path, and install flags. (`research-host.json` for a research host.) |
| `deploy/hosts/<alias>/production-services.json` | Control repo | **What runs on a host:** its `colo`, recorder units and their `instruments`, upload remote, and optional jobs/tuning. |
| `scripts/deployment/services.py` | `monte` | Validates a services config and previews the systemd bundle locally (control host). |
| `scripts/deployment/hosts.py` | `monte` | Provisions packages, Rust, `monte` user, NATS, checkout, build, and systemd units over SSH (control host). |
| `scripts/deployment/ship-release.py` | `monte` | Builds release binaries on a production-tier build host and ships them to target hosts (control host). |
| `scripts/deployment/build-release.sh` | `monte` | Pulls and builds release binaries in place on a host (target host, as `monte`). |

### Key rules

- **Dry-run by default:** `hosts.py` and `ship-release.py` only print their plan
  until you pass `--execute`.
- **Committed configs only:** `--execute` refuses uncommitted changes in
  `$MONTE_CONTROL_REPO`, so every deploy corresponds to a commit.
- **Never build as `root`:** the `monte` user owns `/srv/monte` and builds all
  binaries; `root` only installs systemd units and OS-level config.
- **Rebuilds never auto-restart services:** pull and build safely while
  recorders and strategies run, then restart units explicitly. Live
  strategies, recorders, and NATS are also excluded from `needrestart` so
  unattended OS upgrades do not kill them
  ([one exception](#automatic-restarts)).

## Set Up a Host

Each step below notes whether it runs on your **control host** (inside your
`monte` checkout, configured as in
[Control Hosts](host-roles.md#control-hosts)) or on the **target host** over
SSH.

### Phase 1: Prepare your control repo and server

1. **Create your control repo** *(control host)*. Copy
   [`control-repo-example/`](../../control-repo-example/README.md) into a new
   private repo beside this checkout and point `MONTE_CONTROL_REPO` at it:

   ```sh
   cp -R control-repo-example ~/git/monte-control
   git -C ~/git/monte-control init -b main
   export MONTE_CONTROL_REPO=~/git/monte-control
   ```

   Its `AGENTS.md` documents the rules for editing it. All `deploy/...` paths
   below live inside `$MONTE_CONTROL_REPO`.

2. **Provision the server** *(cloud provider)*. The helper targets Debian or
   Ubuntu. Size CPU, memory, and disk for the instruments you will record, and
   mount the data volume at `/data` so `/data/market_data` sits on the intended
   disk. Ensure you can SSH in as `root`, or as a `sudo` user (with `become` set
   in the host config).

3. **Register your colos** *(control host)*. A colo is a server location (data
   center or cloud region). Each colo keeps its own copy of recorded data, so
   pick one short lowercase name per location — ideally three letters (`fal`,
   `tok`), at most 16 alphanumeric characters — and add it to
   `deploy/colos.csv`:

   ```csv
   colo_abbrev,description
   fal,"Falkenstein, Germany (Hetzner fsn1)"
   tok,"Tokyo, Japan (AWS ap-northeast-1)"
   ```

   For consistency with the examples, use `fal` for Falkenstein, `tok` for Tokyo,
   `nova` for Northern Virginia and `lon` for London. Reserve `trds` for the
   Tardis archive. [Tardis fallback](../venues/market-data/tardis.md#choose-the-archive)
   uses the primary colo to estimate when data would arrive there. A name like
   `tokyo` works for recording and primary-only replay, but fallback won't
   recognize it. Give other locations their own names so replay never applies
   another location's latency estimate.

   Both `services.py validate` and `hosts.py` refuse unlisted colos. See
   [Colos](../architecture/segment-index.md#colos).

### Phase 2: Configure and run the installer

All commands in this phase run on your **control host** from your `monte`
checkout.

4. **Write the host config.** Create `deploy/hosts/<alias>/` (for example
   `fal0`), copy `deploy/hosts/fal0/production-host.json` from the example, and
   set:
   - `host`, `ssh_user`, `ssh_port`: how to reach the server.
   - `repo_url` and `branch`: what the host checks out. For a public repo, use
     the HTTPS URL and remove `git_ssh_command`. For a private repo, keep
     `git_ssh_command` (deploy key setup is covered in step 6).
   - `local_rclone_config_path`: path to your real `rclone.conf` relative to the
     host's folder (e.g. `../../rclone.conf`) if uploading to object storage;
     otherwise remove the key. `rclone.conf` is git-ignored in the control repo.
   - Leave `bootstrap`, `build_release`, and `enable_recorders` at `true` for a
     first install.

   The helper refuses configs that still contain example placeholders
   (documentation IPs, `your-org` URLs, or `.example` rclone paths).

5. **Write and validate the services config.** Copy
   `deploy/hosts/fal0/production-services.json` into your host's folder and set:
   - `colo`: a colo from `deploy/colos.csv`. The host writes to
     `/data/market_data/{colo}` and uploads under `{colo}/market-data/v1/`.
   - `recorders`: one entry per recorder unit listing the exact native venue IDs
     it records; see [Recorded instruments](#recorded-instruments). Record every
     instrument a strategy trades or reads in signals.
   - `rclone_remote`: your bucket as `REMOTE:BUCKET_OR_PATH` if uploading.
   - Optional jobs and tuning: `viewer_service` ([LiveViewer](#liveviewer)),
     `market_stats_job` ([Market Stats](market-stats.md#deployment)),
     `segment_compaction` ([Segment compaction](host-tuning.md#segment-compaction)),
     and `cpu_isolation` ([CPU isolation](host-tuning.md#cpu-isolation)).

   Every host has its own services config (keep shared settings like user,
   paths, and bucket in sync across hosts). Validate it before deploying:

   ```sh
   PYTHONPATH=src python3 scripts/deployment/services.py validate \
     --config "$MONTE_CONTROL_REPO/deploy/hosts/<host>/production-services.json" \
     --repo-root .
   ```

6. **Preview the plan, commit, and execute.** First run a dry-run to inspect the
   plan and see which control-repo files are uncommitted:

   ```sh
   PYTHONPATH=src python3 scripts/deployment/hosts.py \
     --host-config "$MONTE_CONTROL_REPO/deploy/hosts/<host>/production-host.json" \
     --services-config "$MONTE_CONTROL_REPO/deploy/hosts/<host>/production-services.json"
   ```

   Commit the configs in `$MONTE_CONTROL_REPO`, then re-run the same command with
   `--execute`. The helper installs build packages, Rust, and NATS; creates the
   `monte` user; clones and builds the repo as `monte`; generates and installs the
   systemd bundle; and enables timers and recorders (see
   [What the helper installs](#what-the-helper-installs)).

   - **Commit match check:** the helper stops before generating units if the
     host's checkout is not at your local checkout's `HEAD` (pass
     `--allow-commit-mismatch` to bypass).
   - **Private repositories:** require a deploy key at
     `~monte/.ssh/monte-deploy` and `github.com` in
     `~monte/.ssh/known_hosts`. On a brand-new host, the first `--execute` run
     creates `~monte` and then fails at `git clone`; install the key by hand on
     the server and re-run `--execute`.
   - **Re-running is safe:** it installs `/etc/monte/monte.env` only if
     missing, never restarts a running NATS server, and never overwrites an
     edited NATS config.

### Phase 3: Finish setup on the server

SSH into the **target host** for the remaining steps.

7. **Fill in `/etc/monte/monte.env` and restart recorders.** The first run
   installs a `0600 root:root` template and never overwrites it (systemd reads
   `EnvironmentFile=` as root, so the `monte` group never needs access).
   Set:
   - `MARKET_DATA_SEGMENTS_DATABASE_URL`: Postgres segment index URL. Without
     it, spool ingestion skips every run and nothing appears on the Data
     Dashboard.
   - `RPC_URL` and `RPC_WEBSOCKET_URL` *(optional)*: your Monad RPC (on-chain
     recorders default to `https://rpc.monad.xyz` and `wss://rpc.monad.xyz`; set
     your own for higher rate limits).
   - `MARKET_STATS_DATABASE_URL` (if `market_stats_job.database_upload` is
     enabled) and `DATABENTO_API_KEY` (for Databento recorders).
   - Any venue API credentials required by your recorders.

   A line here overrides the same setting on every unit, so keep a single
   recorder's settings in its `extra_env`.

   Restart the recorders so they pick up the env file:

   ```sh
   sudo systemctl restart 'monte-recorder-*'
   ```

8. **Disable upload timers if you do not use object storage.** Upload and
   manifest timers are enabled by default and will fail without a configured
   `rclone_remote`:

   ```sh
   sudo systemctl disable --now monte-catalog-upload.timer monte-manifest-export.timer
   ```

9. **Verify recording and spool ingestion.** Each recorder logs its commit at
   startup and writes segments under `/data/market_data/{colo}`. Spool ingestion
   registers each finalized segment within a few minutes of its 15-minute window
   closing:

   ```sh
   systemctl list-units 'monte-recorder-*'
   journalctl -u monte-recorder-<name> -o cat --no-pager | grep git_commit= | tail -1
   journalctl -u monte-spool-ingest.service -n 50 --no-pager
   ```

10. **Run strategies in shadow mode first**, on this host alongside NATS and the
    recorders; see [Running Live Strategies](live-strategies.md#shadow-mode).
    (Recording itself does not require NATS — recorders publish the live stream
    best-effort — but strategies and LiveViewer do.)

## Research Host

A research host runs historical signal sampling and simulations dispatched by
`RemoteHistoricalResearchClient`. It uses the same directory layout as a prod
host (`/srv/monte` owned by `monte`, `target/release` binaries,
`/data/market_data`, `/etc/monte/rclone.conf`) so research jobs need no
per-host path overrides.

On your **control host**:

1. Create `deploy/hosts/<alias>/research-host.json` from the example's
   `deploy/hosts/fal1/research-host.json` and set `host`, `repo_url`, and
   `local_rclone_config_path`.
2. Notice the example sets `"install_services": false`. That tells `hosts.py` to
   bootstrap packages, directories, `monte`, Rust, checkout, rclone config, and
   release build, and stop there — installing no NATS, env file, timers, or
   recorders, so the research host never uploads to the shared bucket.
3. Run `hosts.py` (passing any prod host's services config so the helper knows
   the shared user, group, and data paths):

   ```sh
   PYTHONPATH=src python3 scripts/deployment/hosts.py \
     --host-config "$MONTE_CONTROL_REPO/deploy/hosts/fal1/research-host.json" \
     --services-config "$MONTE_CONTROL_REPO/deploy/hosts/fal0/production-services.json"
   ```

   Commit the config and re-run with `--execute`. Rebuild later using
   [Pull and rebuild](#pull-and-rebuild).

- **Optional hourly market stats:** add `"market_stats_job": true` to the
  research host config to also install the services config, env file, and the
  hourly market stats unit/timer (and nothing else); see
  [Market Stats](market-stats.md#deployment).

## Update a Host

What you run — and where — depends on what changed:

| What changed | Command (and where to run it) | Restart needed? |
| --- | --- | --- |
| Code (single host) | `build-release.sh --pull` *(target host)* | Yes — restart each service manually |
| Code (multi-host, or avoid build CPU on prod) | `ship-release.py --execute` *(control host)* | Yes — restart each service manually |
| Recorder `instruments` list | Commit + `hosts.py --execute` *(control host)* | Only for recorders that do not hot-reload\* |
| Services config (new recorder, jobs, tuning) | Commit + `hosts.py --execute` *(control host)* | Helper restarts affected recorders; restart strategies manually |

\*The 16 recorders marked *Hot-reloads* in
[Exact entry shape by venue](#exact-entry-shape-by-venue) pick up newly added
`instruments` automatically without a restart.

### Pull and rebuild

*Run on the **target host** over SSH.*

The service user (`monte` in production) owns `/srv/monte` and `target/`.
Anyone SSHed in — including `root` — must run pulls and builds as `monte`:

```sh
sudo -u monte -H /srv/monte/scripts/deployment/build-release.sh --pull
```

- `--pull` fast-forwards the checkout before building; omit it to build the
  current checkout. Cargo replaces binaries under new inodes, so running
  services keep their old binaries until restarted.
- The script refuses to run as `root` (a root build leaves root-owned files
  under `target/release/.fingerprint` that break future `monte` builds).
- The `monte` user needs only its own home (`~/.cargo`, `~/.rustup`,
  `~/.ssh/monte-deploy`, `~/.ssh/known_hosts`), so operators only need
  `sudo -u monte`, not full root.
- Re-running `hosts.py` bootstrap creates `~monte` if missing, installs Rust, and
  `chown -R`s the checkout back to `monte` (repairing any mixed ownership).

### Build on another host

*Run on your **control host**.*

A release build uses every core and several GB of RAM for minutes, adding
latency to co-located recorders and strategies. If you have a dedicated
production-tier build host with a compatible OS/glibc, build there once and
ship the binaries to one or more target hosts:

```sh
PYTHONPATH=src python3 scripts/deployment/ship-release.py \
  --build-host-config "$MONTE_CONTROL_REPO/deploy/hosts/build0/production-host.json" \
  --host-config "$MONTE_CONTROL_REPO/deploy/hosts/fal0/production-host.json" \
  --host-config "$MONTE_CONTROL_REPO/deploy/hosts/tok0/production-host.json" \
  --services-config "$MONTE_CONTROL_REPO/deploy/hosts/fal0/production-services.json"
```

Preview the plan, then add `--execute` (with committed configs in
`$MONTE_CONTROL_REPO`). Repeat `--host-config` for multiple targets. Any host's
services config works here since `ship-release.py` reads only the shared user
and repo path.

- **Build-host trust boundary:** Any host that builds `monte_bot` for
  production sits in the production trusted computing base because those
  binaries run with every strategy's keys. Use a production-tier builder (same
  operator access boundary as prod hosts) or build in place on a prod host —
  do not use a shared lower-trust research host as the sole builder unless you
  rebuild independently and compare `SHA256SUMS`.
- The build host runs `build-release.sh --pull --stage`, refusing uncommitted
  changes or untracked files under `crates/`, and packages the binaries,
  `COMMIT`, and `SHA256SUMS` over `bin/*`.
- The bundle transfers through your control host, which records its SHA-256 on
  download, verifies it has not changed before each target upload, and prints
  `bundle_sha256` in the summary. Target hosts need no SSH access to each other.
- Each target verifies `SHA256SUMS` with `sha256sum -c` (and confirms every
  file in `bin/` is listed), checks every binary with `ldd`, fast-forwards its
  checkout to the bundle's commit (requiring that commit on the target's
  configured `branch` at `origin`), and renames the binaries into
  `target/release`. Any failed check or diverged checkout leaves the target
  unchanged. (`SHA256SUMS` catches corruption and transit tampering, not a
  compromised build host.)
- Nothing is restarted automatically; restart services when ready.
- Set `"build_release": false` in target host configs so `hosts.py` does not
  build on them either.

### Running commit

*Run on the **target host** over SSH.*

Recorders, `monte_bot`, `signal_sampling`, `strategy_simulation`, and
LiveViewer stamp their git commit at build time and log
`<binary> git_commit=<12-char hash> exe=<path>` at startup (`-dirty` if
`crates/` or workspace manifests had uncommitted changes; `unknown` outside a
git checkout). Binaries built from an [extension repo](../core-workflow/extension-repo.md)
using `run_cli_with_extension` also include `ext=<crate>@<12-char hash>` on the
same line. `monte_bot` posts this line to the strategy log shown in LiveViewer.

```sh
journalctl -u monte-recorder-kuru2 -o cat --no-pager | grep git_commit= | tail -1
```

## Releases

Releases are GitHub Releases of `monte`, versioned from the Conventional Commit
titles merged to `main`.

- Every push to `main` updates the Release PR, which bumps the version in
  `pyproject.toml`, `Cargo.toml`, and `Cargo.lock`. Merging it starts the
  release: its run builds the release commit, then waits for approval.
- Version: a breaking change (`!` or `BREAKING CHANGE`) or a `feat` bumps the
  minor version; any other type bumps the patch. The major version changes only
  by hand: put `Release-As: X.0.0` in a squash commit's body.
- Release notes list `feat`, `fix`, `perf`, and `revert` changes, plus breaking
  changes of any type, such as `refactor(simulator)!: …`. Each commit on `main`
  gets one entry, worded as the PR title. They are on the GitHub Release only;
  [the changelog](../changelog.md) stays curated by hand.
- Release notes are grouped by topic, then by type of change. The first scope in
  the PR title picks the topic: `fix(binance): …` goes under Venues.
  `scripts/release/topics.cjs` lists the scopes and their topics, and the PR
  Title check rejects a scope it doesn't list.
- The release commit is built without caches for `x86_64-unknown-linux-gnu`
  (on Ubuntu 24.04, so glibc 2.39 or newer) and `aarch64-apple-darwin`, with
  `build-release.sh --stage`.
- Approval: a reviewer of the `release` environment approves the run's
  `publish-release` job; the person who merged the Release PR cannot. Read the
  release notes in the run's summary first. Build archives are kept 7 days, so
  approve within that.
- After approval, `publish-release` creates the `v<version>` tag and a draft,
  uploads the assets, and publishes only if the draft holds exactly those
  assets with the build's digests, with the notes from the run's summary.
- Only `publish-release` can create `v*` tags: the Release PR job's GitHub App
  cannot.
- A failed or rejected release does not restart on a later push: re-run the
  Release PR merge's run. A re-run keeps that run's workflow file, so if the
  release needs a workflow fix merged since, start it by hand instead:
  `gh workflow run release-please.yml --ref main`. This uses `main`'s current
  workflows and `scripts/release/`, and still needs approval. The source and
  `build-release.sh` still come from the release commit, so later fixes to them
  do not apply. Only the person who merged the Release PR can start or re-run
  it, so that they cannot approve their own merge. Its attestations name the
  `main` commit the run started from; the archive's `COMMIT` file names the
  release commit.
- No new Release PR opens while a merged one is unpublished; runs on later
  pushes show a warning naming the release they wait for. Once it is published,
  the `refresh-release-pr` job opens the next Release PR if anything releasable
  merged in the meantime.
- A published release is immutable. Its assets are
  `monte-<tag>-<target>.tar.gz`, each with a `.sha256`, a combined
  `SHA256SUMS`, and build provenance attestations. Verify an archive with:

  ```sh
  gh attestation verify <archive> -R monad-xyz/monte \
    --signer-workflow monad-xyz/monte/.github/workflows/release-please.yml \
    --source-ref refs/heads/main \
    --deny-self-hosted-runners
  ```
- The same build runs on PRs that change the release workflows,
  `build-release.sh`, or `rust-toolchain.toml`; weekly on `main`; and by hand
  from the Release Build workflow.

## Reference

### Services config

`scripts/deployment/services.py` validates `production-services.json` and
generates the systemd bundle installed by `hosts.py`. Preview a bundle locally
without touching any host:

```sh
PYTHONPATH=src python3 scripts/deployment/services.py generate \
  --config "$MONTE_CONTROL_REPO/deploy/hosts/<host>/production-services.json" \
  --output-dir "$(mktemp -d)"
```

A generated bundle can include:
- Recorder units (`monte-recorder-<name>.service`) and their recorded
  instrument files
- Independent spool ingestion timer (runs one minute after each completed run)
- Catalog/upload timer and daily manifest export timer
- Optional hourly market stats timer ([Market Stats](market-stats.md#deployment))
- Optional LiveViewer service ([LiveViewer](#liveviewer))
- Optional segment compactor ([Segment compaction](host-tuning.md#segment-compaction))
- [CPU weight](host-tuning.md#cpu-weights) and
  [CPU isolation](host-tuning.md#cpu-isolation) drop-ins
- `/etc/monte/monte.env` template and install instructions

### Recorded instruments

To add or remove instruments on a host:

1. **Edit the host's services config in your control repo:**
   `$MONTE_CONTROL_REPO/deploy/hosts/<host>/production-services.json`
2. **Find the venue's entry under `"recorders"`** (for example `"kraken"` or
   `"binance-perp"`) and append the venue's **native ID** object to its
   `"instruments"` array. There is no `"all"` option, and canonical instrument
   IDs like `KRAKEN.BTCUSD` are rejected — each recorder resolves native IDs on
   the venue at startup and names them automatically (see
   [Market definitions](../architecture/market-definitions.md)):

   ```json
   {
     "recorders": [
       {
         "name": "kraken",
         "binary": "kraken_recorder",
         "instruments": [
           {"pair": "BTC/USD"},
           {"pair": "ETH/USD"},
           {"pair": "SOL/USD"}
         ]
       }
     ]
   }
   ```

3. **Validate, commit, and deploy** *(control host)*:

   ```sh
   PYTHONPATH=src python3 scripts/deployment/services.py validate \
     --config "$MONTE_CONTROL_REPO/deploy/hosts/<host>/production-services.json" \
     --repo-root .
   git -C "$MONTE_CONTROL_REPO" commit -am "Add SOL/USD to kraken recorder"
   PYTHONPATH=src python3 scripts/deployment/hosts.py \
     --host-config "$MONTE_CONTROL_REPO/deploy/hosts/<host>/production-host.json" \
     --services-config "$MONTE_CONTROL_REPO/deploy/hosts/<host>/production-services.json" \
     --execute
   ```

4. **Restart the recorder if needed** *(target host)*. The 16 venues marked
   *Hot-reloads* below pick up changes automatically without a restart. For
   other venues, restart the unit:

   ```sh
   sudo systemctl restart monte-recorder-<name>
   ```

#### Exact entry shape by venue

Defined by `NATIVE_ID_RECORDERS` in
`src/monte/deployment/recorded_instruments.py`. In the table below, `spot` vs.
`perp` / `linear` / `-SWAP` are each venue's own names for spot (direct token)
vs. perpetual-futures categories:

| Venue(s) | Recorder binary | Entry to add to `"instruments"` | Notes |
| --- | --- | --- | --- |
| Kuru, KURU2, Crystal | `kuru_recorder`, `kuru2_recorder`, `crystal_recorder` | `{"market_address": "0x...", "comment": "KURU2.MONUSDC"}` | `"comment"` is optional and ignored |
| HelloTrade | `hellotrade_recorder` | `{"native_id": "BTC"}` | Same name used in strategy venue config |
| SLIPSTREAM | `slipstream_recorder` | `{"chain_id": 99901, "pool_address": "0x...", "factory_address": "0x...", "expected_instrument": "SLIPSTREAM.99901.KNTQHYPE_200", "comment": "..."}` | Optional `factory_address`, `expected_instrument`, and ignored `"comment"` |
| Aftermath Perps | `aftermath_perps_recorder` | `{"clearing_house_id": "0x...", "comment": "..."}` | `"comment"` is optional and ignored |
| ATLAS | `atlas_recorder` | `{"market_id": 4294967297}` | Read at startup; restart to add/remove markets |
| Based (Atlas) | `based_recorder` | `{"category": "spot" \| "perp", "symbol": "BTCUSDT"}` | Must match unit's `BASED_CATEGORY`; hot-reloads |
| Binance | `binance_recorder` | `{"category": "spot" \| "perp", "symbol": "BTCUSDT"}` | Must match unit's `BINANCE_CATEGORY`; hot-reloads |
| Bitget | `bitget_recorder` | `{"category": "spot" \| "perp", "symbol": "BTCUSDT"}` | Must match unit's `BITGET_CATEGORY`; hot-reloads |
| Bullet | `bullet_recorder` | `{"symbol": "BTC-USD"}` | One unit per host, up to 500 markets; hot-reloads |
| Bybit | `bybit_recorder` | `{"category": "spot" \| "linear", "symbol": "BTCUSDT"}` | Must match unit's `BYBIT_CATEGORY`; hot-reloads |
| Coinbase | `coinbase_recorder` | `{"product_id": "MON-USD"}` | Hot-reloads |
| Crypto.com (CDC) | `cdc_recorder` | `{"instrument_name": "BTC_USD"}` or `{"instrument_name": "BTCUSD-PERP"}` | Hot-reloads |
| Extended | `extended_recorder` | `{"market": "BTC-USD"}` or `{"market": "BTCSPOT-USD"}` | Read at startup; restart to add/remove markets |
| EdgeX | `edgex_recorder` | `{"contract_id": "30000001"}` | USDC perpetuals, hot-reloads |
| Gate | `gate_recorder` | `{"category": "spot" \| "perp", "symbol": "BTC_USDT"}` | Must match unit's `GATE_CATEGORY`; hot-reloads |
| Gum Perps | `gum_recorder` | `{"symbol": "BTC"}` | One unit per host, up to 100 markets; hot-reloads |
| Hyperliquid | `hyperliquid_recorder` | `{"coin": "MON"}` or `{"coin": "xyz:ANT"}` | Hot-reloads |
| Kraken | `kraken_recorder` | `{"pair": "BTC/USD"}` | Hot-reloads |
| KuCoin | `kucoin_recorder` | `{"category": "spot" \| "perp", "symbol": "BTC-USDT" \| "XBTUSDTM"}` | Must match unit's `KUCOIN_CATEGORY`; hot-reloads |
| Lighter | `lighter_recorder` | `{"market_index": 91}` | Hot-reloads |
| OKX | `okx_recorder` | `{"inst_id": "BTC-USDT-SWAP"}` | Must match unit's `OKX_CATEGORY`; hot-reloads |
| PENDLE | `pendle_recorder` | `{"chain_id": 143, "market_address": "0x...", "kind": "both", "expected_pt_instrument": "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C", "expected_yt_instrument": "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C", "comment": "..."}` | Optional `kind` (`"both"` default, `"pt"`, `"yt"`), `factory_address`, `router_address`, `expected_*`, and ignored `"comment"` |
| PENDLELOB | `pendle_lob_recorder` | `{"chain_id": 143, "market_address": "0x...", "kind": "both", "precision_decimal": 3, "expected_pt_instrument": "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C", "expected_yt_instrument": "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C", "comment": "..."}` | Optional `kind` (`"both"` default, `"pt"`, `"yt"`), `precision_decimal` (`-3..=3`, default `3`), `expected_*`, and ignored `"comment"`; multi-chain in one unit |
| Phoenix Eternal | `phoenix_recorder` | `{"symbol": "SOL"}` | Hot-reloads |
| Polymarket | `polymarket_recorder` | `{"token_id": "<clob_token_id>", "comment": "..."}` | Hot-reloads; `"comment"` is optional and ignored |
| QFEX | `qfex_recorder` | `{"symbol": "AAPL-USD"}` | Hot-reloads |
| Kalshi | `kalshi_recorder` | `{"category": "event", "ticker": "KXBTC-26DEC31-T100000"}` or `{"category": "perp", "ticker": "KXBTCPERP"}` | Restart |
| Travix | `travix_recorder` | `{"symbol": "BTC-USDC"}` | Hot-reloads |
| UNIV3 | `univ3_recorder` | `{"chain_id": 143, "pool_address": "0x...", "factory_address": "0x...", "expected_instrument": "UNIV3.143.MONUSDC_3000", "comment": "..."}` | Optional `factory_address`, `expected_instrument`, and ignored `"comment"` |
| UNIV4 | `univ4_recorder` | `{"chain_id": 143, "pool_id": "0x...", "currency0": "0x...", "currency1": "0x...", "fee": 500, "tick_spacing": 10, "hooks": "0x...", "pool_manager_address": "0x...", "expected_instrument": "UNIV4.143.MONUSDC_500", "comment": "..."}` | Pool ID plus hash key; optional `pool_manager_address`, `expected_instrument`, and ignored `"comment"` |
| Upbit | `upbit_recorder` | `{"market": "KRW-BTC"}` | Hot-reloads |
| Databento | `databento_recorder` | `{"raw_symbol": "SPY"}` | Within `DATABENTO_DATASET` |
| Pyth Pro | `pyth_recorder` | `{"pyth_lazer_id": 346, "comment": "PYTH.METAL.XAUUSD"}` | Within `PYTH_PRO_CHANNEL`; `"comment"` is optional and ignored |

- **No checked-in market configs:** recorder entries reject `config_env` and
  `config_path`. For opaque addresses/IDs, add a `"comment"` field naming the
  market (see [On-chain venues](recorder-setup/onchain.md) and
  [Recorder Setup](recorder-setup/README.md#venues)).
- **How it reaches the recorder:** `services.py validate` checks entry shape,
  duplicates, and single-category matches (`BASED_CATEGORY`, `BINANCE_CATEGORY`,
  `BITGET_CATEGORY`, `BYBIT_CATEGORY`, `GATE_CATEGORY`, `KUCOIN_CATEGORY`,
  `OKX_CATEGORY`); whether an ID exists on the venue is checked by the recorder
  at startup. `generate` writes each unit's list to
  `/etc/monte/recorded-instruments/<name>.json` and sets
  `MARKET_DATA_RECORDED_INSTRUMENTS` on that unit only (never in the shared env
  file).

### What the helper installs

| Piece | Needed for | Installed by `hosts.py` |
| --- | --- | --- |
| `/etc/monte/monte.env` | Everything | Template if missing; fill in values by hand |
| `monte-recorder-<name>.service` | Recording | Yes, one per entry under `recorders` |
| `monte-spool-ingest.timer` | Segment index and Data Dashboard coverage | Yes; skips runs until `MARKET_DATA_SEGMENTS_DATABASE_URL` is set |
| `nats-server` (`127.0.0.1:4222`) | Live stream for strategies and LiveViewer | Yes (Ubuntu `nats-server` package) |
| Strategy process (`monte_bot`) | Live trading | No; see [Running Live Strategies](live-strategies.md) |
| `monte-catalog-upload.timer`, `monte-manifest-export.timer` | Object-storage backup and historical fetch | Always enabled; disable if not using `rclone_remote` |
| `monte-hourly-market-stats.timer` | Hourly stats on Data Dashboard | When `market_stats_job.enabled` and host `market_stats_job` is unset/true |
| `monte-live-viewer.service` | LiveViewer | When `viewer_service.enabled` |
| `/etc/needrestart/conf.d/monte.conf` | Keep `needrestart` from restarting `monte-*` and `nats-server` | Yes, where `needrestart` is installed |
| `/etc/tmpfiles.d/monte-wallets.conf` | Provision `/run/monte-wallets` (`0700 monte:monte`) at boot | Yes, and applied immediately via `systemd-tmpfiles --create` |

- The minimum needed to record is the env file, recorders, and spool ingestion.
  The Data Dashboard reads locally finalized segments from Postgres without
  waiting for uploads.
- For NATS, the helper writes `/etc/nats-server.conf` (`127.0.0.1:4222`, 8 MB
  `max_payload`, monitoring on `127.0.0.1:8222`) only if the stock package
  config is untouched, plus a `GOMAXPROCS=2` drop-in if none exists. Re-runs
  never restart NATS or overwrite edited configs; see
  [NATS Server](nats-server.md).

### LiveViewer

Set `viewer_service.enabled: true` in `production-services.json` to generate
`monte-live-viewer.service`.

- **Not read-only by default:** anyone reaching its HTTP port can send strategy
  controls (mode, drawdown limits, high-water mark reset — the loss-limit
  circuit breakers that automatically halt trading on losses) unless
  `viewer_service.read_only: true` is set. Keep it bound to loopback or behind
  an authenticating proxy.
- **Behind a proxy:** list the proxy origin in `viewer_service.allowed_origins`
  (otherwise requests with a non-loopback `Host` receive `421` and requests
  carrying a proxy `Origin` receive `403`).
- **Independent restarts:** restarting LiveViewer does not affect recorders or
  strategies:

  ```sh
  systemctl restart monte-live-viewer
  curl -s http://127.0.0.1:8787/healthz
  ```

- **Memory cap:** the unit sets `MemoryMax=2G` so a runaway viewer is restarted
  by systemd without starving co-located recorders.
- **Config mapping:** `subjects`, `bind`, `book_depth`, `allowed_origins`, and
  `read_only` map to `LIVE_VIEWER_*` env vars, and `nats_url` maps to
  `NATS_URL`. Set `viewer_service.read_only: true` (`LIVE_VIEWER_READ_ONLY=true`
  and `--read-only`) when the managed viewer should refuse strategy control
  requests. If binding a non-loopback address without read-only mode, set
  `LIVE_VIEWER_CONTROL_TOKEN` in `/etc/monte/monte.env` (never in
  `production-services.json`, since systemd units are `0644`); explicit tokens
  are never embedded in the served HTML, so browser controls require the
  authenticating reverse proxy to inject `X-Control-Token` (or direct HTTP
  clients passing the header). Leave `strategy_subjects` unset unless
  overriding defaults (validation rejects a list that omits `strategy.*.log`).
  The binary refuses to start if legacy `MARKET_DATA_VIEWER_*` variables are
  set, or if bound to a non-loopback address without read-only mode or
  `LIVE_VIEWER_CONTROL_TOKEN`.

For flags and UI usage, see [LiveViewer](../core-workflow/live-viewer/README.md).

### What root installs

Because `monte` owns `/srv/monte` and parses untrusted network data, `root`
never executes code from the checkout or installs from `monte`-writable paths
(`src/monte/deployment/staging.py`):

- The services bundle is generated locally on the control host into a temporary
  `monte-bundle-<random>` directory, after verifying the host checkout matches
  local `HEAD` (`--allow-commit-mismatch` skips this check).
- Files are uploaded into a fresh `0700` staging directory
  (`/tmp/monte-deploy-<random>`) on the target host. Uploaded configs are
  deleted immediately after install whether or not the step succeeds.
- Before installing, `root` takes ownership (`chown -R root:root`), installs
  each unit, script, `tmpfiles.d` config, and recorded-instruments file by exact
  name (never by glob), and deletes the staging directory. Non-plain recorder
  unit names fail before anything runs.
- `ship-release.py` stages release bundles the same way and feeds them to `monte`
  over stdin.

Failed runs clean up both staging directories best-effort; only a hard kill or
dropped SSH connection can leave one behind.

### Automatic restarts

Ubuntu unattended upgrades run `needrestart`, which restarts services whose
binary or libraries changed. Because rebuilding replaces binaries in place,
without an exclusion the 06:00–07:00 UTC upgrade window would restart every
`monte-*` service still running an older binary (returning strategies to
`Stopped` and splitting recorder segments mid-window). A `libc6` upgrade would
also restart `nats-server`, which shuts down every live strategy.

`hosts.py` writes `/etc/needrestart/conf.d/monte.conf` (only the first line on a
research host, which runs no NATS):

```perl
$nrconf{override_rc}->{qr(^monte-)} = 0;
$nrconf{override_rc}->{qr(^nats-server)} = 0;
```

- `needrestart` then reports these units under "Service restarts being
  deferred" (inspect with `sudo needrestart -r l`).
- Restart services yourself when convenient: recorders at a 15-minute window
  boundary, strategies when an operator can re-enable their mode, and NATS in
  the order given in [Restarting](nats-server.md#restarting).
- An unattended upgrade of the `nats-server` package itself still restarts
  NATS, because the package's own install script does it.
