# Segment Pipeline & Troubleshooting

Once recorders finalize 15-minute Avro segments, background timers register them
in Postgres (`market_data_segments`), upload them to object storage, and export
daily manifests. This page covers operating and troubleshooting that pipeline on
a production host.

For host setup and service generation, see [Deployment](deployment.md). For the
underlying schema and lifecycle, see
[Segment Index](../architecture/segment-index.md).

## Contents

- [Segment ingestion and uploads](#segment-ingestion-and-uploads)
- [Recorder diagnostics](#recorder-diagnostics)
- [Missing segment files](#missing-segment-files)
- [Unresolved markets](#unresolved-markets)

## Segment ingestion and uploads

- **`monte-spool-ingest.timer`** registers finalized segments in the Postgres
  segment index independently of **`monte-catalog-upload.timer`**, so upload
  backlogs do not delay new metadata or Data Dashboard coverage.
- The ingestion script locks the spool to prevent overlapping runs.
- Without `MARKET_DATA_SEGMENTS_DATABASE_URL`, ingestion skips its run and the
  upload job keeps the filesystem catalog workflow.
- **Upgrading an older deployment:** the upload script no longer ingests spool
  entries, so install and enable `monte-spool-ingest.timer`. Let any old
  combined job finish its ingestion phase before starting the new timer; an
  in-progress upload can continue while the new ingestion service runs.

Check the jobs on the target host:

```sh
systemctl list-timers monte-spool-ingest.timer monte-catalog-upload.timer
systemctl status monte-spool-ingest.service monte-catalog-upload.service
journalctl -u monte-spool-ingest.service -n 50 --no-pager
```

An inactive ingestion service between timer runs is normal; check its last
result and next run. To trigger ingestion immediately using the unit's
environment and spool lock:

```sh
sudo systemctl start monte-spool-ingest.service
```

- The upload service may stay active meanwhile; its current batch does not
  include newly ingested rows, which later upload runs pick up.
- The daily object-store manifest export (`monte-manifest-export.timer`) is
  separate, so new PostgreSQL rows do not immediately update manifests. Each
  run exports every past UTC day with a segment indexed or uploaded in the last
  seven days. Set `MONTE_MANIFEST_DATE` to export one day instead.

## Recorder diagnostics

Some venues deliver events over shared streams — especially on-chain singleton
or router contracts that emit logs for every market on the contract, not just
the ones configured on your host. Recorders with diagnostic-spool support
record those skipped unconfigured-market events to the diagnostic spool and
keep recording configured markets rather than crashing. Other errors can still
stop a recorder.

- `MARKET_DATA_DIAGNOSTIC_SPOOL` selects the diagnostic spool directory.
- The spool decouples recording from database availability: events accumulate as
  files and the ingest job drains them on its next run.
- Diagnostic ingestion runs after segment ingestion in
  `monte-spool-ingest.service` and cannot fail segment ingestion (segments are
  already committed by then). An unparseable event stays in the spool.
- Summaries are written to `market_data_diagnostics`, keyed by
  `(exchange, kind, detail_key, first_block, first_log_index)`, so re-ingesting
  a summary updates it rather than duplicating it.

Query skipped unconfigured markets in Postgres:

```sql
SELECT exchange, kind, detail_key, event_count, first_block, last_block, observed_at
FROM market_data_diagnostics
WHERE kind = 'unconfigured_market'
ORDER BY observed_at DESC;
```

Any market listed here had its events skipped and has no recorded data: add it
to the recorder's `instruments` in `production-services.json` and backfill the
range it covers.

## Missing segment files

- If a spool entry points to a missing segment file, spool ingestion moves the
  entry into `<segment_spool_root>/retry/`, preserving the original event. A
  JSON report under `retry/errors/` records the missing path, error, and last
  check time.
- The job reports `missing_event_count` and `missing_events`, then continues
  processing valid entries. Database, permission, and other storage errors still
  fail the job.
- Every ingest run retries both the main queue and the retry queue. Restoring
  the segment file at its recorded path lets the next run ingest it
  automatically.
- Only events successfully imported into PostgreSQL are removed (along with
  their retry reports). Do not delete a retry event until the missing data has
  been investigated.

## Segments replaced before automatic re-upload

When a recorded segment file is replaced, ingestion now queues it for upload
again. Earlier versions updated the file's hash in the segment index but left
its row `uploaded`, so object storage kept the old file. Ingesting the file
again does not fix such a row: its hash already matches, so it looks unchanged.

The symptom is `downloaded checksum mismatch` when fetching the file, even
after its day's manifest is exported again. To repair it, on the host that
recorded the segment:

1. Check that the local file is the one to keep, and that its SHA-256 matches
   the row's `sha256`. The upload skips a file that does not match.
2. Put the row back in the upload queue:

   ```sql
   UPDATE market_data_segments
   SET status = 'upload_pending', uploaded_at = NULL, verified_at = NULL,
       updated_at = now()
   WHERE object_key = '<object key>' AND status IN ('uploaded', 'verified');
   ```

3. Wait for the next `monte-catalog-upload.timer` run to mark the row
   `uploaded`.
4. Export and upload that day's manifest again if it does not already list the
   new hash.

## Unresolved markets

- A segment's market is resolved from the `market_definition` header it carries,
  falling back to its market directory's `legacy-market.json` sidecar (for
  segments recorded before their venue wrote definitions; see
  [Older segments: sidecars](../architecture/market-definitions.md#older-segments-sidecars)).
  No checked-in market config is read.
- The importer never falls back to raw addresses, numeric IDs, or directory
  names as symbols for any venue.
- Spool ingestion logs the unresolved market directory and event path, leaves
  the event queued, and continues. Write the market directory's sidecar to retry
  on the next run. Entries with an unrecognized segment path also stay queued.
- The daily catalog build (`catalog.py build`) logs each unresolved market
  directory once and skips its segments. Local scans (`upsert-local`) and
  manifest imports reject unresolved markets.
