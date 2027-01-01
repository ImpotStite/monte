# Troubleshooting & FAQ

Quick answers to the most common errors and surprises across local research,
simulation, deployment, and live trading.

## Contents

- [Local Research & Simulation](#local-research--simulation)
- [Deployment & Recording](#deployment--recording)
- [Live Trading](#live-trading)
- [Docs & Local UIs](#docs--local-uis)

## Local Research & Simulation

| Symptom / Error | Likely Cause | Fix |
| --- | --- | --- |
| `SignalSampling.run` or `StrategySimulation` is very slow on real data | Running with default Cargo `dev` profile (debug build). | Prefix commands with `MONTE_CARGO_PROFILE=release` (5–7× faster, identical output). Leave unset for unit tests. |
| An example script fails after `Using monte v... release binaries` | The checkout is newer than the release it downloaded, so the two disagree. | Re-run with `--build` to compile the checkout ([Quickstart](quickstart.md#release-binaries-or-your-own-build)). |
| `ModuleNotFoundError: No module named 'monte'` | `PYTHONPATH` is not pointing at `src`. | Prefix Python commands with `PYTHONPATH=src` (e.g. `PYTHONPATH=src python3 ...`). |
| Signal values are blank in `samples.csv` or Actor places no orders | A Signal's `is_valid` is `false` (book not yet seeded, spread wider than filter, or insufficient depth). | Add warmup (`init_ts` before `start_ts`), check spread/depth limits (`max_depth_bps`), and inspect invalid rates before fitting ([Signals](concepts/signals.md#validity)). |
| Simulation PnL ignores on-chain gas | Simulator charges default venue trading fees (`fees_bps`), not EVM gas. | Set [`gas`](reference/config-schema.md#gas) on KURU2 and Pendle. Account for it separately on other on-chain venues; see [Build A Strategy](core-workflow/build-a-strategy.md). |
| `Quoter` or `Strategy` fails to build on `quantity` | Configured `quantity` is off the venue's size grid or below its minimum quantity. | Use a valid grid multiple above the venue minimum; `quantity` is never auto-rounded ([Order size rules](concepts/actors/README.md#order-size-rules-and-minimums)). |

## Deployment & Recording

| Symptom / Error | Likely Cause | Fix |
| --- | --- | --- |
| `hosts.py` / `ship-release.py` prints a plan and changes nothing | Dry-run is the default safety mode. | Review the plan, commit config changes in `$MONTE_CONTROL_REPO`, and re-run with `--execute` ([Deployment](operations/deployment.md)). |
| `hosts.py --execute` refuses to run ("uncommitted changes") | Config files in `$MONTE_CONTROL_REPO` differ from the committed `HEAD`. | Commit your changes in `$MONTE_CONTROL_REPO` first (`git -C "$MONTE_CONTROL_REPO" commit ...`). |
| `hosts.py` fails on a brand-new host with a private repo | `~monte/.ssh/monte-deploy` deploy key isn't installed yet. | Expected on first run: the first run creates `~monte`, then fails at `git clone`. Install the deploy key and `known_hosts` on the server, then re-run `--execute`. |
| Recorder exits at startup mentioning `MARKET_DATA_SEGMENT_SPOOL` | The spool env var is required so segments are never recorded unregistered by accident. | Set `MARKET_DATA_SEGMENT_SPOOL=/data/monte-segment-spool` in prod, or `MARKET_DATA_SEGMENT_SPOOL=none` for local smoke tests ([Live Recording Setup](operations/recorder-setup/README.md#shared-environment)). |
| `build-release.sh` fails with permission denied under `target/release/.fingerprint` | A previous build or pull was run as `root`, leaving root-owned files in `/srv/monte`. | Never build as `root`. Always run `sudo -u monte -H /srv/monte/scripts/deployment/build-release.sh --pull` (re-running `hosts.py` bootstrap repairs ownership). |
| Rebuilt binaries, but service still logs old `git_commit=` | Rebuilds never auto-restart services; running processes keep old inodes. | Restart the unit explicitly (`sudo systemctl restart <unit>`) and verify via `journalctl` ([Running commit](operations/deployment.md#running-commit)). |
| Data Dashboard shows no coverage for a newly recorded instrument | `MARKET_DATA_SEGMENTS_DATABASE_URL` is missing in `/etc/monte/monte.env`, or the 15-min window hasn't closed yet. | Set `MARKET_DATA_SEGMENTS_DATABASE_URL` on the host and check `journalctl -u monte-spool-ingest.service` ([Segment Pipeline](operations/segment-pipeline.md)). |
| Upload timers fail on a host without object storage | `monte-catalog-upload.timer` and `monte-manifest-export.timer` are enabled by default. | Disable them with `sudo systemctl disable --now monte-catalog-upload.timer monte-manifest-export.timer`. |

## Live Trading

| Symptom / Error | Likely Cause | Fix |
| --- | --- | --- |
| Strategy starts up but sends zero orders | Live strategies load in `Stopped` mode by default. | Inspect feeds, position, and quotes in [LiveViewer](core-workflow/live-viewer/README.md), then switch the strategy mode to `Normal`. |
| Strategy refuses to start ("wallet lock held by ...") | Another strategy (or a `--live --max-messages 0` check) already holds the lock for that signer key (or KURU2 AccountCore `account_id`). | Use one dedicated wallet per strategy ([One Wallet Per Strategy](operations/live-strategies.md#one-wallet-per-strategy)). |
| Strategy cancels all orders and pauses quoting | A configured feed became invalid (unseeded, stale >30 s / 90 s on-chain, crossed where `best_bid >= best_ask`, or NATS sequence gapped) or PnL mark went invalid. | Check feed status in LiveViewer and recorder logs; quoting resumes automatically once all feeds and PnL marks are valid again ([When A Feed Is Invalid](concepts/market-data.md#when-a-feed-is-invalid)). |
| Spot strategy refuses to start live ("missing `target_base_quantity`") | Spot venues compute position as `base_balance - target_base_quantity` (spot accounts cannot short, so you pre-hold a neutral base inventory to sell from). | Set `target_base_quantity` in `runtime.json` to the base balance that represents flat ([Position At Startup](operations/live-strategies.md#position-at-startup)). |
| Live strategies stopped after restarting `nats-server` | Restarting NATS drops all connections; strategies run graceful shutdown and stay down (`Restart=no`). | Always set strategies to `Stopped`, stop strategy units, restart NATS, verify recorders reconnected, then restart strategies ([Restarting NATS](operations/nats-server.md#restarting)). |
| LiveViewer returns `421` or `403` behind a reverse proxy | The request carries a non-loopback `Host` or an `Origin` that isn't allowlisted. | Add the proxy origin to `viewer_service.allowed_origins` ([LiveViewer](operations/deployment.md#liveviewer)). |
| LiveViewer returns `403` on strategy control buttons | Missing/stale `X-Control-Token` (open tab predates a viewer restart, or `LIVE_VIEWER_CONTROL_TOKEN` is set without proxy header injection) or read-only mode (`--read-only` / `viewer_service.read_only: true`). | Refresh the browser tab after a viewer restart; if using `LIVE_VIEWER_CONTROL_TOKEN`, have the authenticating proxy inject `X-Control-Token`; or disable read-only mode if control is intended ([LiveViewer](operations/deployment.md#liveviewer)). |

## Docs & Local UIs

| Symptom / Error | Likely Cause | Fix |
| --- | --- | --- |
| LiveViewer (`127.0.0.1:8787`) is unreachable on a remote prod host | LiveViewer binds to loopback by design (it is not read-only). | Forward the port over SSH: `ssh -N -L 8787:127.0.0.1:8787 <host>`, then open `http://127.0.0.1:8787`. |
| Local docs changes don't appear in VitePress | `apps/docs/scripts/sync-content.mjs` copies `docs/` into `apps/docs/content/` at startup. | Run `npm --prefix apps/docs run sync` (or rebuild and preview with `./apps/docs/scripts/preview.sh` / `npm --prefix apps/docs run preview`). |
