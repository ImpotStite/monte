# Host Roles

- **There are three kinds of host:** prod hosts record market data and
  trade, research hosts run signal sampling and strategy simulation over the
  archive, and control hosts are where you work from: they hold the
  deployment configs, deploy the other hosts, and send them research jobs.
  One server can be both a prod host and a research host.
- **Record each colo on exactly one prod host.** A colo's recordings are a
  single copy under `{colo}/` in object storage, so two hosts recording the
  same markets in one colo would write over each other's segments.
- **Strategies run on the prod host whose recorders they read.** NATS listens
  on `127.0.0.1`, so the live stream never leaves the host.
- **Everything production runs, and every research job sent to a host, is a
  release build** from `/srv/monte/target/release`. Only tests, and Python
  wrappers left at their default, build `dev`.
- **Research is driven from a control host.** Python builds the spec and
  sends it to a host, which fetches the archive and replays it with that
  host's release binaries. To replay code that is not deployed there, run in
  your own checkout with `MONTE_CARGO_PROFILE=release`.

Setting up each kind: [Deployment](deployment.md). Accounts and file modes:
[Users And Permissions](users-and-permissions.md). How the services fit
together: [Live Deployment Design](../architecture/live-deployment-design.md).

## Contents

- [A Typical Setup](#a-typical-setup)
- [Prod Hosts](#prod-hosts)
- [Colos](#colos)
  - [Adding a colo](#adding-a-colo)
- [Research Hosts](#research-hosts)
- [A Host That Does Both](#a-host-that-does-both)
- [Control Hosts](#control-hosts)
- [Build Profiles](#build-profiles)
- [Running Research](#running-research)
- [Environment Variables](#environment-variables)

## A Typical Setup

```mermaid
flowchart LR
    subgraph fal[Colo fal]
        P1[Prod host: recorders, NATS, strategies, LiveViewer]
    end
    subgraph tok[Colo tok]
        P2[Prod host: recorders, NATS, strategies, LiveViewer]
    end
    P1 -->|fal/ segments| Store[(Object storage)]
    P2 -->|tok/ segments| Store
    P1 --> DB[(Segment index)]
    P2 --> DB
    Store --> R[Research host]
    Control[Control host] -->|spec over SSH| R
    R -->|sample table, simulation outputs| Control
```

- One prod host per colo records that colo's markets, runs the strategies
  that trade from them, and uploads the segments.
- One or more research hosts fetch segments from object storage and replay
  them. They run no services, so a heavy replay never competes with
  recording or trading.
- A control host, such as your laptop or a sandbox, builds specs and
  strategy configs, sends them to a research host, and fits models on the
  outputs that come back. It also deploys the other hosts.
- With few markets and light research, one prod host can also be the
  research host; see [A Host That Does Both](#a-host-that-does-both).

## Prod Hosts

Set up with a host config and a services config in the host's folder in
the control repo, `deploy/hosts/<host>/`; see
[Set Up a Host](deployment.md#set-up-a-host).

| Process | What it does | Runs as | Build |
| --- | --- | --- | --- |
| Recorders (`monte-recorder-<name>.service`) | One per venue, per category for Binance, Bybit, Gate, KuCoin, and OKX: record segments and publish the live stream | systemd service | `target/release/recorder <venue>` |
| NATS server | Carries the live stream on `127.0.0.1:4222` | systemd service | Ubuntu's `nats-server` package |
| Strategy processes (`monte_bot`) | One per strategy, reading the live stream and sending orders | systemd service per strategy; see [Running Live Strategies](live-strategies.md) | `target/release/monte_bot` |
| LiveViewer (`monte-live-viewer.service`) | Live ladders, strategy status, operator controls | systemd service | `target/release/live_viewer` |
| Spool ingestion (`monte-spool-ingest.timer`) | Registers finalized segments in the segment index | timer | Python |
| Upload and manifest export (`monte-catalog-upload.timer`, `monte-manifest-export.timer`) | Copy segments to the colo's trees in object storage | timers | Python and rclone |
| Segment compactor (`monte-segment-compactor`) | Recompresses segments off the recorders' threads, when `segment_compaction.enabled` | systemd service | `target/release/segment_compactor` |
| Direct waker (`monte-direct-waker`) | Wakes strategies that read recorders directly, when [`direct_waker`](recorder-setup/README.md#direct-waker) is set | systemd service | `target/release/direct_waker` |
| Hourly market stats (`monte-hourly-market-stats.timer`) | Hourly statistics for the Data Dashboard, when `market_stats_job.enabled` | timer | Python and `target/release/signal_sampling` |

- Every unit runs as the service user `monte` from `/srv/monte`.
  `build-release.sh --pull`, run as `monte`, is the only build, and a service
  picks up a new binary only when it restarts.
- Strategies must run here, next to the recorders whose live stream they
  read: NATS listens only on `127.0.0.1`. A prod host in a colo that already
  has its recording host would have no live stream of its own, so today
  there is one prod host per colo.

## Colos

A colo is a location you run servers in, named in the control repo's
`deploy/colos.csv`, such
as `fal` (Falkenstein) or `tok` (Tokyo). Each prod host's services config
names its colo (`"colo"`), and
that decides where its segments go: `/data/market_data/{colo}` on disk and
`{colo}/market-data/v1/` in object storage. Details:
[Colos](../architecture/segment-index.md#colos).

- **Record each colo on one host.** Segment names come from the market and
  the 15-minute window, not the host, so a second host recording the same
  markets in the same colo would upload the same object keys over the first
  host's segments.
- **Colos exist for latency.** Put a prod host near the venues its
  strategies trade; a venue recorded in both colos has two independent
  copies, each with that colo's receive times.
- **Research names the colo it replays.** There is no default:
  `RemoteHistoricalResearchConfig.from_deployment_files(..., colo="fal")`.
  Fit and simulate on the colo the strategy will trade from, since its
  receive times are the ones the strategy will see.

### Adding a colo

Each colo's prod host uploads straight to object storage and registers its
segments in the shared segment index, so a new colo needs no relay host
and no copying between hosts: the bucket and the index are the central
store, and research fetches every colo from there.

1. **Name the colo.** Add a row for its code to the control repo's
   `deploy/colos.csv` and commit it: `services.py validate` and the
   deployment helper refuse a colo it does not list. The Data Dashboard
   accepts any valid colo name.
2. **Set up the host** as any prod host
   ([Set Up a Host](deployment.md#set-up-a-host)), with its own host config
   and services config, not a copy of another colo's in place:
   - `"colo"`: the new code.
   - `recorders`: what this colo records. A venue recorded in two colos is
     two independent copies, each with its own receive times.
   - `market_stats_job`: leave it disabled. The stats table has no colo
     column, so only one colo's job may load it.
3. **Let it upload.** A host that records but never uploads leaves its
   segments on its own disk, unregistered and invisible to research. It
   needs what every uploading host has:
   - `local_rclone_config_path` in the host config, so the helper installs
     `/etc/monte/rclone.conf`, and `rclone_remote` and
     `rclone_config_path` in the services config.
   - In `/etc/monte/monte.env`, `RCLONE_CONFIG` and
     `MARKET_DATA_SEGMENTS_DATABASE_URL`, the index every colo shares. The
     env file template sets the first, but the helper installs it only when
     the file is missing: a host whose env file predates uploading needs
     both added by hand.
4. **Check it end to end.** After the first 15-minute window closes, the
   index has rows with the new colo and keys under `{colo}/market-data/v1/`,
   they reach `uploaded`, and the objects are in the bucket. The next
   morning's manifest export writes `{colo}/catalog/v1/`, after which
   `RemoteHistoricalResearchConfig.from_deployment_files(..., colo=...)`
   can fetch it.

## Research Hosts

Set up with a `research-host.json` in the host's folder
(`install_services: false`); see
[Research Host](deployment.md#research-host).

- The same checkout at `/srv/monte`, built with the same
  `build-release.sh --pull`, owned by `monte`, with the rclone config at
  `/etc/monte/rclone.conf`.
- No NATS, recorders, strategies, LiveViewer, or upload timers. It never
  writes to object storage.
- It runs the jobs `RemoteHistoricalResearchClient` sends: each fetches the
  colo's segments for the requested range into `/data/market_data/{colo}`,
  runs `target/release/signal_sampling` or
  `target/release/strategy_simulation`, and leaves its outputs for the
  client to copy back.
- It can also run the hourly market stats job, with
  `"market_stats_job": true` in its host config, fetching each day from
  object storage.
- Because a research host holds no trading keys and may have wider SSH access
  than prod hosts, do not use it as the sole `--build-host-config` for
  production `ship-release.py` runs; build on a production-tier builder (or in
  place on a prod host), or rebuild independently and compare `SHA256SUMS`.

## A Host That Does Both

A prod host can take research jobs too: point `RemoteHistoricalResearchConfig`
at it. Jobs run the same `target/release` binaries its services run, and
fetch into the same `/data/market_data/{colo}` tree its recorders write; a
fetch skips any segment already there with the expected hash.

- Research then competes with recording and trading for CPU, memory, disk,
  and network. A long replay can delay recorders' writes and strategies'
  decisions. Move research to a research host once it does.
- Never build in `/srv/monte` for research on a prod host. Services and
  the stats job run `target/release` from it, so a research build there
  replaces the binaries production runs. Use your own checkout; see
  [Running Research](#running-research).

## Control Hosts

A control host is a machine you work from: your laptop, or a sandbox such as
a cloud development VM. It runs no services and keeps no archive. From a
checkout of this repo it:

- deploys hosts with `scripts/deployment/hosts.py` and
  `scripts/deployment/ship-release.py`, which plan over SSH from the
  configs in its control repo;
- sends research jobs to a research host (or a prod host) over SSH, and
  fits models on the outputs that come back.

### The control repo

An installation's configuration lives in its control repo, a private git
repo separate from this one: the colos (`deploy/colos.csv`), each host's
configs (`deploy/hosts/<host>/`), and the prod strategies (`prod/`; see
[Tracking Production Strategies](strategy-repo.md)). Start one from this
repo's [`control-repo-example/`](../../control-repo-example/README.md),
whose `AGENTS.md` has the rules for changing it.

```text
deploy/
  colos.csv
  rclone.conf                   git-ignored: each control host's own copy
  hosts/fal0/production-host.json, production-services.json
  hosts/fal1/research-host.json
prod/
  index.json
  strategies/NNNNN_<name>/strategy.json, runtime.json, changelog.md
```

Everything there is committed except secrets (`rclone.conf`,
`secrets.env`, keys), so every deploy and every strategy change has a
commit.

Each host's folder name is its alias, any short name you call the host by.
Colo plus a number works well, such as `fal0` and `fal1` in Falkenstein and
`tok0` in Tokyo, but nothing requires it. The deployment helpers name hosts by it in their plans (`install release
binaries on tok0 (203.0.113.12)`), and it makes a good SSH alias. The
config's `host` stays an address, so any control host reaches it without
your SSH config. The file name says the role: `production-host.json` or
`research-host.json`.

### Setting one up

There can be several control hosts, such as one sandbox per person or per
task. Each one works only if it is configured:

| What | Why |
| --- | --- |
| A checkout of this repo, Python 3.10 or newer | Every helper and research script runs from it |
| A clone of the control repo, and `MONTE_CONTROL_REPO` set to it | The helpers read `deploy/colos.csv` from it and refuse configs from anywhere else |
| `deploy/rclone.conf` in that clone, if a host config names it | It is git-ignored, so each clone needs its own |
| SSH access by key to each host it deploys or sends jobs to, as the host config's `ssh_user` | Every plan and every research job runs over SSH; research jobs use `BatchMode=yes` by default, so a password prompt fails them |
| `MONTE_RESEARCH_TARGET_HOST_CONFIG` and `MONTE_RESEARCH_SERVICES_CONFIG`, to run the scripts under `scripts/research/` and `examples/` | They name the host to send jobs to; see below |

The two research variables depend on where jobs run; a relative path is in
the control repo. The services config gives only the data roots, bucket, and
repo path, which every host shares, so a research host borrows a prod
host's:

| Jobs run on | `MONTE_RESEARCH_TARGET_HOST_CONFIG` | `MONTE_RESEARCH_SERVICES_CONFIG` |
| --- | --- | --- |
| A research host | `deploy/hosts/fal1/research-host.json` | A prod host's, such as `deploy/hosts/fal0/production-services.json` |
| A prod host, or a host that does both | `deploy/hosts/fal0/production-host.json` | `deploy/hosts/fal0/production-services.json` |

- **Deploy only committed, pushed configs, after pulling.** A deploy
  installs the services config the control host's clone holds. The helpers
  refuse to execute when a config they read differs from the clone's
  commit, and the plan names that commit; they cannot tell that a commit is
  unpushed, or that another clone has a newer one.
- **Deploy a host from one control host at a time.** Nothing locks a host
  against two plans, so two at once would interleave their steps on its
  checkout and services.
- **A control host needs no `/etc/monte` or market data.** To replay
  locally instead, fetch data into your own checkout; see
  [In your own checkout](#in-your-own-checkout).

## Build Profiles

| Job | Build | Where it comes from |
| --- | --- | --- |
| Recorders, strategies, LiveViewer, compactor, stats job | release | `target/release`, built by `build-release.sh` |
| Research jobs sent with `RemoteHistoricalResearchClient` | release | The research host's `target/release` |
| Python wrappers (`SignalSampling.run`, `StrategySimulation`) in your own checkout | `dev`, or release with `MONTE_CARGO_PROFILE=release` | Built by the wrapper in that checkout |
| Historical dispatch, and backfill without `--binary-dir` | release | `cargo run --release` in that checkout |
| `cargo test`, the Python test suite, and CI | `dev` | Built by the tests |

- Release and `dev` produce identical output; release runs replays 5-7x
  faster. `dev` compiles faster and keeps overflow checks and
  `debug_assert!`s, which is why tests use it.
- Performance work profiles release binaries; see
  [Profiling](../core-workflow/profiling.md).

## Running Research

### On a research host, from a control host

The usual path. The host replays with whatever its `target/release` holds.

1. Deploy the code you want to replay to the research host: merge it, then
   run `build-release.sh --pull` there as `monte`. A job replays the host's
   build, not your checkout.
2. A job reads the research host's host config, such as
   `deploy/hosts/fal1/research-host.json` in the control repo, and a
   services config for the data paths; the research host has none of its
   own, so use a prod host's. Scripts under `scripts/research/` and
   `examples/` read the two from `MONTE_RESEARCH_TARGET_HOST_CONFIG` and
   `MONTE_RESEARCH_SERVICES_CONFIG`, relative to `MONTE_CONTROL_REPO`; see
   [Control Hosts](#control-hosts):

   ```sh
   export MONTE_RESEARCH_TARGET_HOST_CONFIG=deploy/hosts/fal1/research-host.json
   export MONTE_RESEARCH_SERVICES_CONFIG=deploy/hosts/fal0/production-services.json
   ```
3. Build the spec in Python and send it:

   ```python
   from monte.deployment.research_files import research_deploy_files
   from monte.signal_sampling.historical_research import (
       RemoteHistoricalResearchClient,
       RemoteHistoricalResearchConfig,
   )

   client = RemoteHistoricalResearchClient(
       RemoteHistoricalResearchConfig.from_deployment_files(
           *research_deploy_files(),
           colo="fal",
       )
   )
   client.sample_signals(spec, output_path="target/samples/fit.csv")  # a directory for npy output
   ```

   The client SSHes in as the host config's `ssh_user` (or SSH's default user
   when omitted), stages uploaded specs in an owner-only temporary directory,
   runs every remote command as the service user (`sudo -u monte -H`) so root
   never executes code or binaries from `/srv/monte`, fetches the partitions
   the spec needs, runs the binary, and copies the output back.
   `run_simulation` and `run_simulation_batch` do the same for strategy
   simulations. Existing hosts that ran research jobs as root before this
   change need a one-time `chown -R monte:monte /data/historical_outputs`.

### In your own checkout

For code the host has not built: a branch, or a change you are trying.

- On a control host with a local copy of the data, or on a research host in a
  checkout of your own, never in `/srv/monte`.
- Set the variables in [Environment Variables](#environment-variables),
  including `MONTE_CARGO_PROFILE=release`; the wrappers build and run that
  checkout's binaries.
- Fetch data with `scripts/signal_sampling/historical_research.py prefetch`,
  which reads `RCLONE_CONFIG`, into a root you then pass as
  `MARKET_DATA_ROOT`.
- Split a long range by UTC day and run the days in parallel. Day shards share no Signal state, so give each one
  warmup (`init_ts`). One replay keeps roughly one core busy.

## Environment Variables

A job sent with `RemoteHistoricalResearchClient` needs nothing set on the
host: the client sets `MARKET_DATA_ROOT` and `RCLONE_CONFIG` in each command.
The `MONTE_CONTROL_REPO` and `MONTE_RESEARCH_*` variables are set on the
control host that sends it. In your own checkout:

| Variable | Set it to | Read by |
| --- | --- | --- |
| `MONTE_CARGO_PROFILE` | `release` for replays of real data; unset for tests | `SignalSampling.run`, `StrategySimulation` |
| `MARKET_DATA_ROOT` | The colo's tree, such as `/data/market_data/fal`, or wherever you fetched it | `signal_sampling`, `strategy_simulation` |
| `RCLONE_CONFIG` | Your own copy (such as `$MONTE_CONTROL_REPO/deploy/rclone.conf`); `/etc/monte/rclone.conf` is `0600 monte:monte` for service jobs and `RemoteHistoricalResearchClient` | `historical_research.py prefetch`, rclone |
| `PYTHONPATH` | `src` | Every Python entry point |
| `SIGNAL_SAMPLING_ROOT` | A directory for outputs, if a spec has no `output_path` | `SignalSampling.run` |
| `MONTE_CONTROL_REPO` | Your clone of the control repo, such as `~/git/monte-control` | `hosts.py`, `ship-release.py`, `services.py validate`, research scripts |
| `MONTE_RESEARCH_TARGET_HOST_CONFIG` | The host config of the host to run jobs on, such as `deploy/hosts/fal1/research-host.json`; relative to the control repo | Scripts under `scripts/research/` and `examples/` |
| `MONTE_RESEARCH_SERVICES_CONFIG` | A services config, such as a prod host's `production-services.json`; relative to the control repo | Scripts under `scripts/research/` and `examples/` |

- On a prod host, never point `MONTE_CARGO_PROFILE=release` at
  `/srv/monte`: a wrapper build there replaces production's binaries.
- Services read their own variables from `/etc/monte/monte.env`; see
  [Live Recording Setup](recorder-setup/README.md).
