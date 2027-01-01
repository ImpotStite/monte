# Finalizer And Repair

How to repair recording trees with `finalize_market_data_files`. Read the
[recording contract](README.md#recording-contract) first: a healthy recorder
never needs this.

New recordings need no separate finalizer job. On rotation, on exit
(including a `RUN_SECONDS` smoke test), and on SIGINT or SIGTERM, the
recorder finalizes its active files itself, and on start it finalizes files
an earlier run of its markets left open.

Use the finalizer only as a maintenance tool:

- **Audit** a recording tree with `--dry-run`.
- **Repair** files left open by a crash, host restart, or external kill.
- **Migrate** older live files whose start timestamp did not come from the
  first recorded event.

## Files left open

A kill, crash, or host restart can leave active files as `STARTNS.avro`. The
recorder finalizes its own on its next start. To repair them without
restarting it, or for a venue that is not running, use `--unfinalized-only`:

- **It touches only files named for their start alone**, so segments already
  registered and uploaded are never renamed.
- **It keeps the readable rows** of a file with a torn last block and removes
  files with none.
- **Always pass `--unfinalized-only` on a registered archive.** Without it,
  the finalizer renames every file whose stop does not match its last row,
  including finalized files already registered and uploaded. Use the
  unrestricted mode only on an unregistered staging tree.
- **Set `MARKET_DATA_SEGMENT_SPOOL`** to the recorder's spool, so the repaired
  segments are registered and uploaded, or to `none` for an unregistered tree.
- **Check with `--dry-run` first**, then apply:

```sh
MARKET_DATA_SEGMENT_SPOOL=/data/monte-segment-spool \
cargo run -q -p monte-market-data-backfill --bin finalize_market_data_files -- \
  --apply \
  --unfinalized-only \
  --root "$MARKET_DATA_ROOT/<venue>"
```

## Recorders still running

Build a skip list of the segments the recorder has open and pass it to the
finalizer, so it leaves the files still being written alone. Run this as `root`
or the recorder's user, since `lsof` cannot list another user's open files:

```sh
pids="$(pgrep -d, -f '(recorder hyperliquid|/hyperliquid_recorder)$')" &&
lsof -Fn -a -p "$pids" \
  | awk '/^n.*\.avro$/ {print substr($0,2)}' \
  > /tmp/open-avro.txt &&
test -s /tmp/open-avro.txt &&
MARKET_DATA_SEGMENT_SPOOL=/data/monte-segment-spool \
cargo run -q -p monte-market-data-backfill --bin finalize_market_data_files -- \
  --apply \
  --unfinalized-only \
  --root "$MARKET_DATA_ROOT/hyperliquid" \
  --skip-open-list /tmp/open-avro.txt
```

The pattern also matches `hyperliquid_recorder`, the separate program that
units written by older versions start. If no recorder or open segment is found,
the command stops without running the finalizer. Check that the recorder is
running and that you can see its files before trying again.

## Older files with rounded starts

For older live files whose filename start was rounded to a window boundary,
repair the start from the first Avro row while preserving the stop. Do not
run it on current recordings: their rotated files are meant to start on the
window boundary.

```sh
cargo run -q -p monte-market-data-backfill --bin finalize_market_data_files -- \
  --apply \
  --start-from-first-record \
  --root "$MARKET_DATA_ROOT/hyperliquid"
```
