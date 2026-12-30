# Host Tuning

Production hosts share CPU and I/O across recorders, NATS, strategies, archive
compression, and occasional SSH sessions or builds. The settings below keep the
live market-data path predictable when the host is busy.

All three are configured in a host's `production-services.json` and applied by
re-running the deployment helper (`scripts/deployment/hosts.py --execute`); see
[Deployment](deployment.md).

## Contents

- [CPU weights](#cpu-weights)
- [CPU isolation](#cpu-isolation)
- [Segment compaction](#segment-compaction)

## CPU weights

Strategies share the host with the recorders. When something wants every core at
once — such as every recorder closing its 15-minute segment together, or a
release build — whatever waits for a core delays the market data a strategy acts
on: tens of milliseconds at segment boundaries, and more during a build.
`CPUWeight` decides who runs first under contention, and costs nothing while
CPUs are free.

There are two tiers: the live market-data path, then everything else.

| Who | `CPUWeight` | Set by |
| --- | --- | --- |
| Strategies (`monte-strategy-*`) | 1000 | drop-in `monte-strategy-.service.d/cpu-weight.conf` |
| `nats-server` | 1000 | drop-in `nats-server.service.d/cpu-weight.conf` |
| Recorders | 1000 | the recorder units |
| Segment compactor, LiveViewer, spool ingestion, uploads, manifests, market stats | 20 | their units |
| `user.slice` (SSH sessions, including builds) | 20 | drop-in `user.slice.d/cpu-weight.conf` |

- **Recorders, NATS, and strategies are equal** because data reaches a strategy
  from a recorder through NATS: a strategy ahead of the recorder it reads would
  only wait for its data sooner.
- **Recorders' compression stays out of the way without a lower weight.** Inside
  each recorder, compression threads run at nice 10, below the thread that reads
  and publishes. With [segment compaction](#segment-compaction) enabled,
  recorders write at a fast zstd level and archive compression moves to the
  compactor at weight 20. Without it, recorders compressing at a high level when
  every segment closes compete with strategies on equal terms for those seconds.
- **`user.slice` needs its own weight.** Weights compare siblings only, and an
  SSH session's processes live in `user.slice`, beside `system.slice`: without
  it, a build gets half the host regardless of unit weights.
- **Strategy units are written by hand**, so theirs comes from a prefix drop-in
  that applies to every unit starting with `monte-strategy-` (systemd 246+).

The host install step writes these drop-ins automatically and reloads systemd.
Check a running unit's weight on the target host:

```sh
cat /sys/fs/cgroup/system.slice/monte-strategy-<id>.service/cpu.weight
cat /sys/fs/cgroup/user.slice/cpu.weight
```

## CPU isolation

A busy-polling thread — a recorder's feed thread, a strategy's live loop, or
the [direct waker](recorder-setup/README.md#direct-waker) — spins on its core continuously and gains nothing if anything else runs there.
`cpu_isolation` reserves dedicated cores for those threads (one thread per core)
and keeps everything else off them. Without it, nothing is isolated and no
recorder busy polls.

To busy poll one recorder on CPU 7 of an 8-CPU host, add `cpu_isolation` at the
top level of `production-services.json` and `busy_poll_cpu` to that recorder's
entry (other keys omitted):

```json
{
  "repo_path": "/srv/monte",
  "colo": "tok",
  "cpu_isolation": {
    "cpu_count": 8,
    "isolated_cpus": [7]
  },
  "recorders": [
    {
      "name": "binance-perp",
      "binary": "binance_recorder",
      "busy_poll_cpu": 7,
      "extra_env": {"BINANCE_CATEGORY": "perp", "SEGMENT_SECONDS": "900"},
      "instruments": [{"category": "perp", "symbol": "BTCUSDT"}]
    }
  ]
}
```

| Key | Where | Meaning |
| --- | --- | --- |
| `cpu_count` | `cpu_isolation` | The host's CPUs, as `nproc --all` prints them. The install stops if the host has a different count. |
| `isolated_cpus` | `cpu_isolation` | Cores nothing else runs on. Each has at most one owner below; an unowned core sits idle. At least one core must stay shared. |
| `strategies` | `cpu_isolation`, optional | Maps each busy-polling strategy unit name to its core: `{"monte-strategy-<id>.service": 6}`. |
| `direct_waker` | top level, optional | `{"cpu": 7}`: the isolated core the [direct waker](recorder-setup/README.md#direct-waker) spins on. |
| `busy_poll_cpu` | recorder entry, optional | Isolated core that recorder busy polls on. Only websocket recorders support busy polling. |

### Configuring recorders and strategies

- **Recorders:** `busy_poll_cpu` sets `MARKET_DATA_BUSY_POLL=1` and
  `MARKET_DATA_PIN_CPU` on the generated unit, so `extra_env` may not set them.
  See [Busy Polling And CPU Pinning](recorder-setup/README.md#busy-polling-and-cpu-pinning)
  for what it buys.
- **Strategies:** because strategy units are written by hand, a busy-polling
  strategy needs two things: its entry under `cpu_isolation.strategies` (which
  installs its drop-in) and `--busy-poll --pin-cpu N` with the same `N` in its
  `ExecStart` (see [live strategies](live-strategies.md#busy-polling-and-cpu-pinning)):

  ```json
  "cpu_isolation": {
    "cpu_count": 8,
    "isolated_cpus": [6, 7],
    "strategies": {"monte-strategy-<id>.service": 6}
  }
  ```

- **Choosing cores:** pick the highest CPU numbers and leave CPU 0 shared (it
  handles more interrupts). Where `lscpu` shows two threads per core, two CPUs
  share a physical core, and a spinning thread slows its sibling. Check
  `/sys/devices/system/cpu/cpu7/topology/thread_siblings_list` and isolate the
  sibling with no owner so it stays idle.

- **Direct waker:** `direct_waker.cpu` names its core and sets everything else.
  One serves every recorder and strategy on the host.

### Applying, checking, and turning off

- **Apply:** commit the config and deploy with `hosts.py --execute`. The
  installer checks `cpu_count`, writes the drop-ins, reloads systemd (moving
  running units off the isolated cores), and restarts recorders. Restart each
  listed strategy yourself.
- **Check on the target host:**

  ```sh
  journalctl -u monte-recorder-binance-perp | grep "feed thread"
  cat /sys/fs/cgroup/system.slice/cpuset.cpus.effective
  pid=$(systemctl show -p MainPID --value monte-recorder-binance-perp)
  grep Cpus_allowed_list /proc/$pid/task/*/status
  ```

  The recorder logs `feed thread pinned to cpu 7` and
  `feed thread busy polling`. `system.slice` prints the shared cores (`0-6`).
  The recorder's main thread alone lists its core (`7`), while its other threads
  list the shared cores. For any other unit, inspect `Cpus_allowed_list` the
  same way (a unit's own cgroup has no `cpuset.cpus.effective` unless CPUs are
  set on it directly). Per-CPU kernel threads (`ksoftirqd/7`, `kworker/7:*`,
  IRQ threads) remain on every core; keeping those off requires kernel boot
  options rather than systemd.
- **Turn off:** remove `cpu_isolation` and every `busy_poll_cpu`, then deploy.
  The slice drop-ins are written empty, lifting the limit. Any strategy drop-in
  remains on the host: delete
  `/etc/systemd/system/<unit>.d/cpu-isolation.conf` and restart that strategy.

### How it works

- **Shared cores:** drop-ins restrict `system.slice`, `user.slice`, and
  `init.scope` to the non-isolated cores (all other units, SSH sessions, builds,
  and PID 1).
- **Isolated owners:** each owner runs in `monte-isolated.slice`, beside
  `system.slice`, allowed to use the shared cores plus its own core. Systemd
  treats dashes in slice names as nesting, so its cgroup path is
  `/sys/fs/cgroup/monte.slice/monte-isolated.slice`
  (`systemctl show -p ControlGroup <unit>`). An owner cannot stay in
  `system.slice` because a unit inherits its slice's CPUs and the kernel rejects
  pinning to a disallowed CPU with `EINVAL`.
- **Validation:** `services.py validate` and `hosts.py` refuse a core with two
  owners, an owner whose core is not in `isolated_cpus`, a CPU at or above
  `cpu_count`, no shared core, a recorder that cannot busy poll, or `extra_env`
  setting `MARKET_DATA_BUSY_POLL` / `MARKET_DATA_PIN_CPU`.

## Segment compaction

Recorders compressing at a high zstd level all do it at once when every segment
closes on the same 15-minute boundary, competing with the live stream for CPU.
Segment compaction moves archive-level compression out of the recorders into a
low-priority background service:

```json
"segment_compaction": {"enabled": true}
```

- **Recorders** write at `recording_zstd_level` (default `3`) and announce
  finalized segments to `spool_root` (default `/data/monte-compaction-spool`).
  The generator sets both on every recorder unit, so a recorder's `extra_env`
  may not set `AVRO_ZSTD_LEVEL` or `MARKET_DATA_SEGMENT_SPOOL`.
- **`monte-segment-compactor.service`** recompresses each segment to
  `archive_zstd_level` (default `9`), `workers` at a time (default `2`), then
  forwards its spool event unchanged to `segment_spool_root` for ingestion. It
  runs at `Nice=19`, `CPUWeight=20`, and idle I/O priority.
- **Rows are untouched:** each Avro block is decompressed and recompressed, and
  the header keeps its schema and metadata plus `archive_zstd_level`. A segment
  already at that level is forwarded without being rewritten.
- **Corrupt off-chain segments**, such as one left damaged by a full disk, are
  renamed to `<start>_<end>.avro.corrupt` and logged as `CORRUPT segment set aside`. The
  rows before the damage are saved as `<start>_<last row>.avro` and registered
  under that name, so the lost time shows as a gap. If no row is readable,
  nothing is registered. Nothing uploads the `.corrupt` file: delete
  it once you have looked at it.
- **Corrupt on-chain segments** (from venues whose events come from a
  blockchain, such as KURU2) keep their name and stay in the compaction spool,
  retried on each pass with an error in the journal. An on-chain recorder will
  not restart from a segment that ends partway through a window, and replay
  does not notice a missing one, so it would build a wrong book. Leaving the
  damaged file in place makes replay fail instead.
- **Other failures**, such as a full disk, leave the event in the compaction
  spool to be retried on each pass, with an error in the journal. Other
  segments proceed.
- **Level 9 vs. 19:** on the busiest 15-minute window measured (118 segments,
  402 MB at level 3), two workers took 57 seconds (99 CPU seconds) to reach
  level 9 (370 MB), and 405 seconds (702 CPU seconds) to reach level 19 (325 MB).
  Ingestion and upload wait for compaction, so registration is delayed by that
  duration.
- **Install ordering:** the host installer starts the compactor before
  restarting recorders into its spool.
- **Existing hosts:** `/etc/monte/monte.env` overrides the units, so the
  installer refuses to continue while it sets `MARKET_DATA_SEGMENT_SPOOL` or
  `AVRO_ZSTD_LEVEL`. Remove those lines first.
- **Turning it off:** points recorders back at the segment spool. Let the
  compactor drain `/data/monte-compaction-spool` first (or forward remaining
  events by hand), because events left there are never ingested.

Check the compactor on the target host:

```sh
systemctl status monte-segment-compactor.service
journalctl -u monte-segment-compactor.service -n 50 --no-pager
ls /data/monte-compaction-spool | wc -l
```
