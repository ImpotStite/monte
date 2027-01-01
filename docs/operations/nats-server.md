# NATS Server

Every production host runs one local `nats-server` on `127.0.0.1:4222` carrying
the live market-data stream and strategy control/status bus.

Related docs:
- [Deployment](deployment.md) — host installer that sets up `nats-server`.
- [Host Tuning](host-tuning.md#cpu-weights) — `CPUWeight=1000` drop-in.
- [Live Deployment Design](../architecture/live-deployment-design.md) —
  envelope format and subject schemas.

## Contents

- [At a Glance](#at-a-glance)
- [Configuration](#configuration)
  - [Monitoring endpoint](#monitoring-endpoint)
  - [GOMAXPROCS](#gomaxprocs)
- [Restarting](#restarting)
- [Finding Slow Consumers](#finding-slow-consumers)
- [Delivery Latency](#delivery-latency)
  - [Why bursts are held](#why-bursts-are-held)
  - [Measurements](#measurements)
  - [Measuring on a host](#measuring-on-a-host)
- [Authentication](#authentication)
  - [Server config](#server-config)
  - [Rotating passwords](#rotating-passwords)
  - [Client credentials](#client-credentials)
  - [Failures](#failures)

## At a Glance

```mermaid
flowchart LR
    Rec["Recorders"] -->|"md.<venue>.*"| NATS["nats-server (127.0.0.1:4222)"]
    NATS -->|"md.<venue>.*"| Strat["Strategies (monte_bot)"]
    NATS -->|"md.<venue>.*"| Viewer["LiveViewer"]
    Strat <-->|"strategy.<id>.{status,log,control}"| NATS
    Viewer <-->|"strategy.*.{status,log,control}"| NATS
```

- **Three non-default settings** are installed on every host: monitoring on
  `127.0.0.1:8222`, `max_payload: 8MB` (default 1 MB), and `GOMAXPROCS=2`
  (cuts p90/p99 burst delivery tails 2–5×).
- **Runs at `CPUWeight=1000`** alongside recorders and strategies
  ([CPU weights](host-tuning.md#cpu-weights)).
- **Restarts stop live strategies:** changing `GOMAXPROCS` or `http` requires a
  full restart (not `reload`), which drops all connections. Always follow
  [Restarting](#restarting).

## Configuration

`/etc/nats-server.conf` on a production host:

```text
host: 127.0.0.1
port: 4222
max_payload: 8MB
http: 127.0.0.1:8222
```

- The [deployment helper](deployment.md#what-the-helper-installs) writes this
  only while the file is still the stock package config. On a host with an
  edited config, add `http` by hand and restart.
- Keep `host` and `http` bound to `127.0.0.1`; nothing off-host needs direct
  access.

### Monitoring endpoint

`http: 127.0.0.1:8222` exposes nats-server's read-only monitoring API (client
names, subjects, and counters — never message payloads):

| Endpoint | Shows |
| --- | --- |
| `/varz` | Server totals: messages/bytes in & out, CPU, memory, `slow_consumers` |
| `/connz?subs=1&sort=pending_bytes` | Every connection: client name, pending bytes, message counts, subscribed subjects |

### GOMAXPROCS

A systemd drop-in caps nats-server's Go scheduler at two threads (production
uses 10–17% of one core, leaving ample headroom; see
[Delivery Latency](#delivery-latency) for why this helps). `hosts.py` writes
it if missing and runs `daemon-reload` without restarting a running server. To
install manually:

```sh
sudo mkdir -p /etc/systemd/system/nats-server.service.d
printf '[Service]\nEnvironment=GOMAXPROCS=2\n' \
  | sudo tee /etc/systemd/system/nats-server.service.d/gomaxprocs.conf
sudo systemctl daemon-reload
```

- Check: `systemctl show nats-server -p Environment`
- Undo: delete `gomaxprocs.conf`, run `sudo systemctl daemon-reload`, and
  restart.

## Restarting

Changing `GOMAXPROCS` or `http` requires a **restart** (`systemctl reload` does
not apply either), and so does picking up an upgraded library such as `libc6`
([Automatic restarts](deployment.md#automatic-restarts)). A restart drops every
connection:
- **Recorders** reconnect automatically within seconds (dropped envelopes cause
  a sequence gap; see [gapped](../architecture/feed-validity.md#gapped)).
- **Live strategies** execute graceful shutdown (cancelling open orders) and
  stay down (`Restart=no`).
- **LiveViewer** reconnects every 2 s and re-seeds books.

Always restart in this order:

1. Set each live strategy to `Stopped` in LiveViewer and confirm zero active
   orders.
2. Stop the strategy units: `sudo systemctl stop monte-strategy-<id>`.
3. Restart NATS: `sudo systemctl restart nats-server`.
4. Confirm recorders reconnected (count should match your recorder units):
   `curl -s 127.0.0.1:8222/connz | grep -c market-data-writer`
5. Start the strategy units again.

## Finding Slow Consumers

Every client identifies itself on connect, so `/connz` shows who owns each
connection:

| Client name | Process |
| --- | --- |
| `monte-<venue>-market-data-writer` | Recorder (Binance, Bybit, Gate, KuCoin, OKX run one per category) |
| `monte-live-bot` | Live strategy (distinguished by subscriptions) |
| `monte-shadow-bot` | Shadow-live strategy |
| `monte-live-viewer`, `monte-live-viewer-strategy` | LiveViewer |
| `monte-strategy-status-publisher` | Strategy status publisher |

A subscriber whose `pending_bytes` stays above zero is falling behind; `/varz`
counts disconnects due to slowness under `slow_consumers`.

## Delivery Latency

Delivery latency is `packet_receive_ts - published_ts_ns`
([Latency Timestamps](../core-workflow/post-trade-analysis.md#latency-timestamps)),
reported on the strategy status line as `delivery_*`
([Envelope Timing](../architecture/prod-strategy-architecture.md#envelope-timing)).

### Why bursts are held

In `nats-server` (`server/client.go`, `writeLoop`, unchanged through v2.15), a
subscriber's write loop defers flushing while any publisher with data for it is
mid-parse, until 64 KB accumulates:

- During a trade burst (one envelope every 5–20 µs), especially across multiple
  recorders at once (e.g. spot + perp moving together), a default thread-per-core
  server frequently wakes the write loop on one core while a publisher is
  mid-parse on another, holding the entire burst until it finishes or hits 64 KB.
- Capping `GOMAXPROCS=2` reduces that concurrent overlap so the write loop
  flushes immediately.

### Measurements

Two Binance recorders publishing 200-trade bursts simultaneously through
`nats-server` v2.10.27 on production hardware (8-core AMD EPYC):

| Server setting | p50 | p90 | p99 |
| --- | --- | --- | --- |
| Default (1 thread/core) | 162–169 µs | 578–581 µs | 1.65–2.3 ms |
| `GOMAXPROCS=2` | 118–123 µs | 181–203 µs | 0.32–0.99 ms |
| `GOMAXPROCS=1` | 130–141 µs | 228–249 µs | 0.50–0.67 ms |

- Single-recorder bursts and steady traffic show no tail at default (~250 µs
  p99).
- In production with heavier multi-venue bursts, Binance delivery reached 3 ms
  p90 and 24 ms p99 before `GOMAXPROCS=2` (124 µs p50 after quiet spells; 1.4 ms
  inside >50-envelope/5 ms bursts).

### Measuring on a host

- **Strategy view:** check `delivery_*` on the strategy status line. Feeds
  [read straight from a recorder](live-strategies.md#reading-a-recorder-directly)
  skip NATS and show as `direct_delivery_*`.
- **External capture:** subscribe on a raw socket, timestamp each read, and
  parse envelopes offline (`read_ts - published_ts_ns`).
- **Server baseline:** publish/subscribe timestamped messages in two separate
  processes (on production hardware: ~52 µs p50, ~100 µs p99; never benchmark
  pub+sub in a single Python process due to GIL thread switching).

## Authentication

**Required on production services hosts.** Without authentication, any local
process (including read-only `monte`-group operator accounts) can publish on
`md.>` or send strategy controls. With it, each client authenticates once in
`CONNECT` (zero per-message cost) and is restricted to its own subjects. Fresh
hosts bootstrapped by `hosts.py` start deny-by-default (`bootstrap-locked`
placeholder user in `/etc/nats-server.conf`); populate per-unit users with
`scripts/deployment/nats-auth.py`.

- **Supported by every client** in this repo (recorders, live/shadow
  strategies, status publishers, LiveViewer) via credentials in the NATS URL.
- **Loopback stays plaintext:** `tls://` URLs are refused by design (reach
  remote NATS servers via SSH tunnel instead).

### Server config

Add an `authorization` block to `/etc/nats-server.conf` (`0640 root:nats`) with
bcrypt-hashed passwords (`python3-bcrypt` or `scripts/deployment/nats-auth.py`;
Ubuntu's `nats-server` v2.10 package does not include a `passwd` subcommand):

```text
authorization {
  users = [
    {
      user: recorder-binance
      password: "$2b$11$..."
      permissions: {
        publish: ["md.binance.>"]
        subscribe: { deny: ">" }
      }
    }
    {
      user: strategy-example
      password: "$2b$11$..."
      permissions: {
        publish: ["strategy.example.status", "strategy.example.log"]
        subscribe: ["md.>", "strategy.example.control"]
        allow_responses: true
      }
    }
    {
      user: live-viewer
      password: "$2b$11$..."
      permissions: {
        publish: ["strategy.*.control"]
        subscribe: ["md.>", "strategy.*.status", "strategy.*.log",
                    "_INBOX.live_viewer.>"]
      }
    }
  ]
}
```

- `strategy.example` uses the strategy's normalized subject token
  (`crates/core/src/strategy_subjects.rs`). Custom `--strategy-status-subject`
  or `--strategy-control-subject` flags must be listed explicitly (including on
  `live-viewer`'s `publish` list).
- **Zero-downtime rollout (credentials first, enforcement last):**
  `nats-server` v2.10+ accepts client credentials in `CONNECT` and records
  `authorized_user` in `/connz?auth=1` even before `authorization` is enabled
  (and `systemctl reload nats-server` cannot add `no_auth_user` from an empty
  value, whereas it *can* add `authorization { users = [...] }` without
  dropping credentialed connections). Use `scripts/deployment/nats-auth.py` on
  the host (dry-run by default; pass `--execute` to apply). `prepare` and
  `enforce` include every `monte-strategy-*.service` unit on the host, stopped
  ones too. If a unit's strategy ID can't be read from its config, they stop and
  name the unit; pass `--strategy UNIT.service:STRATEGY_ID` to supply it, or to
  add a unit with another name. The ID of a `--live-sim` unit ends in `_sim`.
  They also stop if that ID contradicts the unit's config, if two units share an
  ID (such as a replaced unit that was never removed), or if a unit file can't be
  read. `--no-discover-strategies` includes only the strategies you pass, so any
  other strategy loses access once auth is enforced:
  1. **Install per-unit credentials while NATS stays open:**
     ```sh
     sudo python3 /srv/monte/scripts/deployment/nats-auth.py prepare \
       --services-config /etc/monte/production-services.json \
       --restart-non-strategies --execute
     ```
     This writes `/etc/monte/nats-<unit>.env` (`0600 root:root`, read by
     systemd PID 1 before dropping privileges to `monte`) and
     `/etc/systemd/system/<unit>.d/nats.conf`, validates the target
     `nats-server.conf` with `nats-server -t`, reloads systemd, and restarts
     active recorders and LiveViewer. Live strategies are never restarted
     automatically: remove any `--nats-url` flag from each strategy unit's
     `ExecStart=` (CLI flags override `NATS_URL` from `EnvironmentFile`), then
     restart each strategy safely ([Restarting](#restarting)).
  2. **Verify every active client is authenticated:**
     ```sh
     python3 /srv/monte/scripts/deployment/nats-auth.py verify
     ```
     (wraps `curl -s '127.0.0.1:8222/connz?auth=1'` and exits non-zero if any
     connection has no `authorized_user` or still uses a temporary
     `no_auth_user`).
  3. **Enforce authorization without restarting NATS:**
     ```sh
     sudo python3 /srv/monte/scripts/deployment/nats-auth.py enforce \
       --services-config /etc/monte/production-services.json \
       --execute
     ```
     This re-verifies `/connz?auth=1` and refuses if the reload would disconnect
     any client, because it is unauthenticated or its user is missing from the
     new configuration. The error lists every such client and how to keep it
     connected. `--force` continues anyway, with the same list as a warning and
     under `would_disconnect` in the output. If you provisioned `dev-readonly`,
     pass `--include-dev-readonly` here too.

     The command then writes `/etc/nats-server.conf` (`0640 root:nats`),
     validates with `nats-server -t`, runs
     `systemctl reload nats-server` (keeping all credentialed clients connected
     and enforcing their subject permissions immediately), and probes that an
     unauthenticated connection is rejected with `Authorization Violation`.

### Rotating passwords

Rotate passwords if one may have leaked. Unlike the first rollout, this
interrupts clients: NATS accepts only one password per user, so once
authentication is enforced it rejects a new password until `enforce` installs
it, and then disconnects any client still using the old one. Live strategies
lose market data while the recorders are rejected, so stop them even when you
rotate only the recorders.

`prepare` keeps existing passwords unless you pass one or both of these flags:

| Flag | Replaces the passwords of |
| --- | --- |
| `--rotate-non-strategies` | Recorders, LiveViewer, and `dev-readonly` if included |
| `--rotate-strategies` | Every included strategy |

1. Set each live strategy to `Stopped` in LiveViewer, confirm zero active
   orders, and stop its unit.
2. Write the new passwords, here for every client. Leave out `--execute` first
   to preview the affected users under `rotate_users`:
   ```sh
   sudo python3 /srv/monte/scripts/deployment/nats-auth.py prepare \
     --services-config /etc/monte/production-services.json \
     --rotate-non-strategies --rotate-strategies \
     --restart-non-strategies --execute
   ```
3. Run `enforce` right away, as in step 3 of the rollout above. Until then,
   recorders keep writing to disk but can't publish. If you provisioned
   `dev-readonly`, pass `--include-dev-readonly` to both commands.
4. Confirm that the recorders reconnected (they retry at least every 10 s), as
   in [Restarting](#restarting), then start the strategy units.

### Client credentials

| URL form | Sent in `CONNECT` |
| --- | --- |
| `nats://user:pass@127.0.0.1:4222` | `user` + `pass` |
| `nats://token@127.0.0.1:4222` | `auth_token` |

- Percent-encode reserved characters (`%20`, `%2F`, `%3F`, `%23`, `%40`, `%3A`,
  `%25`). Only `nats://`, `tcp://`, or bare `host:port` are accepted; `tls://`,
  `ws://`, `?`, `#`, or extra `@` are rejected. NKeys, JWTs, and `.creds` are
  not supported.
- Every client redacts passwords/tokens to `***` in logs and LiveViewer status
  (`monte_market_data::nats_auth::parse_nats_url`).
- Put `MARKET_DATA_NATS_URL` (recorders) and `NATS_URL` (strategies,
  LiveViewer) in a `0600 root:root` `EnvironmentFile`, never `--nats-url` (which
  leaks in `ps`).
- **Per-unit identities:** because generated units share one `EnvironmentFile`,
  override a unit's URL via a drop-in adding a second `EnvironmentFile=` after
  the shared one (e.g. `/etc/systemd/system/<unit>.service.d/nats.conf` →
  `EnvironmentFile=/etc/monte/nats-<unit>.env`, owned `0600 root:root`).
  Systemd loads `EnvironmentFile=` as `root` before dropping privileges to
  `monte`, so `monte`-group operator accounts and other `monte` processes cannot
  read the credential files on disk.
- **`monte_bot --live` requires credentials:** `--live` refuses an
  unauthenticated `NATS_URL` by default; pass `--allow-unauthenticated-nats`
  only when intentionally connecting to an unauthenticated local test server.
- **Read-only developer tunnels:** pass `--include-dev-readonly` to
  `scripts/deployment/nats-auth.py prepare` and `enforce` to provision a
  subscribe-only `dev-readonly` user (`publish: { deny: ">" }`,
  `subscribe: ["md.>", "strategy.*.status", "strategy.*.log"]`) with
  credentials stored in `/etc/monte/nats-dev-readonly.env` (`0600 root:root`).

### Failures

| Condition | Client behavior |
| --- | --- |
| No credentials in URL | Sends `CONNECT` without creds; accepted only if `no_auth_user` is configured, else rejected below. |
| Auth rejected (`-ERR 'Authorization Violation'`) | Fails at connect with actionable error. Strategies exit; recorders keep writing to disk and retry with backoff up to 10 s. |
| Server requires TLS (`tls_required`) | Aborts before sending `CONNECT` (never sends creds in cleartext). Use loopback or SSH tunnel. |
| Permission denied (`-ERR 'Permissions Violation'`) | Connection stays open. Publishers skip and rate-limit log the denied subject; requestors return an error; strategies denied a market-data subscription exit. |
