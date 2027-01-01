# Segment Index

- **The segment index (`market_data_segments` in Postgres) tracks every
  segment** from finalization through upload and manifest export.
- **Recording never touches the database.** A recorder only writes a spool
  event, so a database outage cannot stop recording.
- **Ingestion and upload run on separate timers,** so an upload backlog does
  not keep new local coverage out of the index.
- **A local row does not prove an object-store copy exists.** Remote consumers
  must use `uploaded` or `verified` rows.
- **The daily manifest export covers yesterday in UTC;** a repaired older date
  needs an explicit export.
- **Every row names its colo.** Each colo records its own copy of a market,
  so upload, manifest export, and upload waits read one colo's rows at a time.
  The Data Dashboard can show several colos but never merges their copies.
- **A replaced segment file is uploaded again.** When ingestion sees new
  contents for an indexed file, its row goes back to the upload queue. Files
  replaced before this was automatic need a
  [manual repair](../operations/segment-pipeline.md#segments-replaced-before-automatic-re-upload),
  and nothing alerts on drift yet.

Operation and repair: [Segment Pipeline & Troubleshooting](../operations/segment-pipeline.md).

## Contents

- [Path](#path)
- [Colos](#colos)
- [Components](#components)
- [Coverage Rules](#coverage-rules)
- [Operational Cost](#operational-cost)
- [Design Choices](#design-choices)

## Path

Recorders write segments to local disk; research hosts fetch them from object
storage. The segment index (the Postgres table `market_data_segments`) tracks
every segment through that path:

```text
recorder finalizes segment
  -> segment spool (local directory)
  -> spool ingest registers it in the segment index
  -> upload copies it to object storage, updating its row after each file
  -> manifest export writes catalog manifests for historical tools
```

- Recording never touches the database: a recorder only writes a spool event
  (`MARKET_DATA_SEGMENT_SPOOL`).
- Ingestion and upload run on separate timers
  (`monte-spool-ingest.timer`, `monte-catalog-upload.timer`), so an
  upload backlog does not keep new local coverage out of the index.
- The Data Dashboard reads the segment index directly through
  `DATABASE_URL`, without waiting for manifest export.
- The normal path does not scan the archive. Catalog scans remain for import
  and repair.

## Colos

A colo is a location an installation runs servers in, such as a data center
or cloud region. Each installation names its own, one row each in its
control repo's `deploy/colos.csv` (`colo_abbrev,description`;
`control-repo-example/` lists `fal` for Falkenstein and `tok` for Tokyo). A name is 2 to 16 lowercase letters or digits, starting with a
letter, ideally three letters. Each colo's recordings are a separate copy of
every market it records, kept in its own trees:

| Where | Segments | Manifests |
| --- | --- | --- |
| Object storage | `{colo}/market-data/v1/` | `{colo}/catalog/v1/` |
| A host's disk | `/data/market_data/{colo}/` | `/data/monte-catalog/{colo}/` |

- A host's services config names its colo (`colo`), which the deployment
  helper and `services.py validate` check against the control repo's
  `deploy/colos.csv`. Hosts check only the name's form, since the file stays
  on the control host. Its `market_data_root` and `catalog_root` are the bases
  the colo's trees are under. Recorders write `MARKET_DATA_ROOT=/data/market_data/{colo}`.
- The index's `colo` column says whose copy a row is. Upload selects only its
  own colo's rows, since only that host has their files.
- Research names the colo it replays (`HistoricalResearchConfig(colo=...)`,
  `RemoteHistoricalResearchConfig.from_deployment_files(..., colo=...)`) and
  fetches it into that colo's local tree. There is no default colo.
- Hourly market stats read `market_stats_job.colo`, by default the host's
  colo; a job that replays local files can read only the host's own. The
  stats table has no colo column, so only one colo's job loads it.
- The Data Dashboard's instrument pages show each colo separately. Its
  Availability page shows the colo the page's `?colo=` names, else
  `DATA_DASHBOARD_COLO`, else `fal`.
- The archive from before colos (`market-data/v1/` at the bucket root) was
  moved into `fal`.

## Components

- `scripts/market_data/metadata_db.py` creates the tables, ingests spool
  events, and exports manifests (`export-manifests`).
- `scripts/market_data/sync.py upload-db` uploads pending segments and
  updates the rows a batch at a time. It stops a copy still running after 10
  minutes, or longer for a file over 60 MB. The run then fails once the rest of
  the batch is recorded, and the next run uploads that file again.
- A spool event whose segment file is missing moves to the spool's `retry/`
  directory with an error report under `retry/errors/`, and is retried on
  each ingest run.
- A spool event whose market cannot be named stays queued until repaired.

Each row stores the segment's paths, object key, instrument identity, time
bounds, file size, hash, codec, status, and timestamps. Status moves from
`closed_local` through `upload_pending` to `uploaded` and `verified`. It moves
back from the last two only when ingestion sees a new hash or size for the
file. The exact schema and transitions are in
[metadata_db.py](../../src/monte/market_data/metadata_db.py).

## Coverage Rules

- A local row does not prove an object-store copy exists. Remote consumers
  must use `uploaded` or `verified` rows; the manifest exporter includes only
  those by default.
- Index freshness and manifest freshness are separate. The daily export
  covers yesterday in UTC; a repaired older date needs an explicit export.

## Operational Cost

- Operators must watch four things: the spool, the ingest timer, the upload
  timer, and the database.
- After a replaced segment file is uploaded, export its day's manifest again
  if that day was already exported. Until then, downloading the file fails its
  checksum. An export that runs before the upload finishes leaves the segment
  out of the manifest without an error.
- Files replaced before re-upload was automatic do not repair themselves; see
  [the manual repair](../operations/segment-pipeline.md#segments-replaced-before-automatic-re-upload).
- Automated reconciliation and alerting are not built yet.

## Design Choices

| Alternative | Why not |
| --- | --- |
| Manifests as the live index (the earlier dashboard) | Large uploads delayed manifest updates, so coverage went stale. |
| Export manifests once per day | Recording health needs intraday coverage. |
| Each recorder writes to Postgres | A database outage would stop recording. |
| List object storage per query | Listings miss local-only segments and upload progress. |
| Scan the filesystem | Too slow as the archive grew. |
