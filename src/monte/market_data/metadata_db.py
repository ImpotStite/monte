from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import re
import subprocess
import tempfile
from typing import Iterable

from monte.market_data.psql import (
    PsqlRunner,
    psql_copy_path,
    psql_copy_to_csv_script,
    psql_env,
    quote_ident,
    quote_table_name,
    require_database_url,
    run_psql_checked,
    run_psql_copy_to_csv,
    run_psql_file,
    sql_in_list,
    sql_literal as _sql_literal,
)
from monte.market_data.catalog import (
    DEFAULT_CHANNEL,
    UnresolvedMarketError,
    PartitionKey,
    Segment,
    classify_partition,
    external_catalog_channel,
    segment_from_path,
    write_manifest,
)
from monte.market_data import colo as colo_layout
from monte.market_data.segment_paths import validate_relative_segment_path
from monte.market_data.spool_retry import (
    acknowledge_event,
    preserve_missing_event,
    spool_event_paths,
)

DEFAULT_DATABASE_URL_ENV = "MARKET_DATA_SEGMENTS_DATABASE_URL"
DEFAULT_TABLE_NAME = "market_data_segments"
SEGMENT_COLUMNS = [
    "colo",
    "exchange",
    "instrument_id",
    "venue_symbol",
    "stream",
    "local_path",
    "object_key",
    "segment_start_ns",
    "segment_end_ns",
    "date",
    "byte_size",
    "sha256",
    "codec",
    "status",
    "closed_at",
    "uploaded_at",
    "verified_at",
]
Runner = PsqlRunner
TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")
REMOTE_READY_STATUSES = ("uploaded", "verified")
LOCAL_UPDATE_STATUSES = ("closed_local", "upload_pending")


@dataclass(frozen=True)
class SpoolIngestBatch:
    row_count: int
    event_paths: tuple[Path, ...]
    missing_events: tuple[dict[str, str], ...] = ()


@dataclass(frozen=True)
class ManifestExportSummary:
    segment_rows: int
    manifests_written: int
    catalog_root: Path

    def to_dict(self) -> dict[str, object]:
        return {
            "segment_rows": self.segment_rows,
            "manifests_written": self.manifests_written,
            "catalog_root": str(self.catalog_root),
        }


def build_schema_sql(*, table_name: str = DEFAULT_TABLE_NAME) -> str:
    table = quote_table_name(table_name)
    return f"""CREATE TABLE IF NOT EXISTS {table} (
    colo TEXT NOT NULL,
    exchange TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    venue_symbol TEXT NOT NULL,
    stream TEXT NOT NULL,
    local_path TEXT NOT NULL,
    object_key TEXT NOT NULL,
    segment_start_ns BIGINT NOT NULL,
    segment_end_ns BIGINT NOT NULL,
    date DATE NOT NULL,
    byte_size BIGINT NOT NULL,
    sha256 TEXT NOT NULL,
    codec TEXT,
    status TEXT NOT NULL,
    closed_at TIMESTAMPTZ,
    uploaded_at TIMESTAMPTZ,
    verified_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (object_key)
);

CREATE INDEX IF NOT EXISTS {index_name(table_name, "time")}
    ON {table} (colo, exchange, instrument_id, stream, segment_start_ns, segment_end_ns);

CREATE INDEX IF NOT EXISTS {index_name(table_name, "date_exchange")}
    ON {table} (date, exchange);

CREATE INDEX IF NOT EXISTS {index_name(table_name, "status_updated")}
    ON {table} (status, updated_at);
"""


DIAGNOSTICS_TABLE_NAME = "market_data_diagnostics"
DIAGNOSTIC_COLUMNS = [
    "exchange",
    "kind",
    "detail_key",
    "event_count",
    "first_block",
    "first_log_index",
    "last_block",
    "last_log_index",
    "elapsed_seconds",
    "observed_at",
]


def build_diagnostics_schema_sql(*, table_name: str = DIAGNOSTICS_TABLE_NAME) -> str:
    table = quote_table_name(table_name)
    return f"""CREATE TABLE IF NOT EXISTS {table} (
    exchange TEXT NOT NULL,
    kind TEXT NOT NULL,
    detail_key TEXT NOT NULL,
    event_count BIGINT NOT NULL,
    first_block BIGINT NOT NULL,
    first_log_index BIGINT NOT NULL,
    last_block BIGINT NOT NULL,
    last_log_index BIGINT NOT NULL,
    elapsed_seconds BIGINT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (exchange, kind, detail_key, first_block, first_log_index)
);

CREATE INDEX IF NOT EXISTS {index_name(table_name, "observed")}
    ON {table} (exchange, kind, observed_at);
"""


def build_diagnostics_upsert_script(
    *,
    csv_path: str | Path,
    table_name: str = DIAGNOSTICS_TABLE_NAME,
) -> str:
    table = quote_table_name(table_name)
    columns = ", ".join(DIAGNOSTIC_COLUMNS)
    return f"""BEGIN;

{build_diagnostics_schema_sql(table_name=table_name)}

CREATE TEMP TABLE market_data_diagnostics_stage (
    exchange TEXT NOT NULL,
    kind TEXT NOT NULL,
    detail_key TEXT NOT NULL,
    event_count BIGINT NOT NULL,
    first_block BIGINT NOT NULL,
    first_log_index BIGINT NOT NULL,
    last_block BIGINT NOT NULL,
    last_log_index BIGINT NOT NULL,
    elapsed_seconds BIGINT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL
) ON COMMIT DROP;

\\copy market_data_diagnostics_stage ({columns}) FROM '{psql_copy_path(csv_path)}' WITH (FORMAT csv, HEADER true, NULL '')

INSERT INTO {table} ({columns})
SELECT DISTINCT ON (exchange, kind, detail_key, first_block, first_log_index) {columns}
FROM market_data_diagnostics_stage
ORDER BY exchange, kind, detail_key, first_block, first_log_index, observed_at DESC
ON CONFLICT (exchange, kind, detail_key, first_block, first_log_index) DO UPDATE SET
    event_count = EXCLUDED.event_count,
    last_block = EXCLUDED.last_block,
    last_log_index = EXCLUDED.last_log_index,
    elapsed_seconds = EXCLUDED.elapsed_seconds,
    observed_at = EXCLUDED.observed_at,
    updated_at = now();

COMMIT;
"""


def write_spool_diagnostics_csv(
    *,
    spool_root: str | Path,
    output_path: str | Path,
) -> SpoolIngestBatch:
    """Flatten spooled diagnostic events into one row per reported key."""
    spool_root = Path(spool_root)
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    event_paths = spool_event_paths(spool_root) if spool_root.exists() else ()
    imported_paths = []
    count = 0
    with output_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=DIAGNOSTIC_COLUMNS)
        writer.writeheader()
        for event_path in event_paths:
            try:
                payload = json.loads(event_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as error:
                logging.getLogger(__name__).error(
                    "Leaving diagnostic spool event %s pending: %s", event_path, error
                )
                continue
            keys = payload.get("keys")
            if not isinstance(keys, list):
                logging.getLogger(__name__).error(
                    "Diagnostic spool event %s has no keys array", event_path
                )
                continue
            for key in keys:
                writer.writerow(
                    {
                        "exchange": payload["exchange"],
                        "kind": payload["kind"],
                        "detail_key": key["detail_key"],
                        "event_count": key["count"],
                        "first_block": key["first_block"],
                        "first_log_index": key["first_log_index"],
                        "last_block": key["last_block"],
                        "last_log_index": key["last_log_index"],
                        "elapsed_seconds": payload["elapsed_seconds"],
                        "observed_at": payload["observed_at"],
                    }
                )
                count += 1
            imported_paths.append(event_path)
    return SpoolIngestBatch(row_count=count, event_paths=tuple(imported_paths))


def ingest_diagnostic_spool(
    *,
    spool_root: str | Path,
    database_url: str,
    table_name: str = DIAGNOSTICS_TABLE_NAME,
    psql_bin: str = "psql",
    runner: Runner | None = None,
) -> subprocess.CompletedProcess[str]:
    runner = runner or run_psql_checked
    env = psql_env(database_url)
    with tempfile.TemporaryDirectory(prefix="monte-diagnostic-spool-") as tmp:
        csv_path = Path(tmp) / "diagnostics.csv"
        batch = write_spool_diagnostics_csv(spool_root=spool_root, output_path=csv_path)
        if batch.row_count == 0:
            result = subprocess.CompletedProcess([psql_bin], 0, "", "")
            result.diagnostic_rows = 0  # type: ignore[attr-defined]
            result.event_rows = 0  # type: ignore[attr-defined]
            return result
        script_path = csv_path.parent / "diagnostics.sql"
        script_path.write_text(
            build_diagnostics_upsert_script(csv_path=csv_path, table_name=table_name),
            encoding="utf-8",
        )
        result = run_psql_file(runner, psql_bin=psql_bin, script_path=script_path, env=env)
        for event_path in batch.event_paths:
            acknowledge_event(Path(spool_root), event_path)
        result.diagnostic_rows = batch.row_count  # type: ignore[attr-defined]
        result.event_rows = len(batch.event_paths)  # type: ignore[attr-defined]
        return result


def build_upsert_script(
    *,
    csv_path: str | Path,
    table_name: str = DEFAULT_TABLE_NAME,
    replace_table: bool = False,
) -> str:
    table = quote_table_name(table_name)
    table_ref = quote_ident(table_name.split(".")[-1])
    columns = ", ".join(SEGMENT_COLUMNS)
    update_assignments = build_upsert_update_assignments(table_ref)
    drop = f"DROP TABLE IF EXISTS {table};\n\n" if replace_table else ""
    return f"""BEGIN;

{drop}{build_schema_sql(table_name=table_name)}

CREATE TEMP TABLE market_data_segments_stage (
    colo TEXT NOT NULL,
    exchange TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    venue_symbol TEXT NOT NULL,
    stream TEXT NOT NULL,
    local_path TEXT NOT NULL,
    object_key TEXT NOT NULL,
    segment_start_ns BIGINT NOT NULL,
    segment_end_ns BIGINT NOT NULL,
    date DATE NOT NULL,
    byte_size BIGINT NOT NULL,
    sha256 TEXT NOT NULL,
    codec TEXT,
    status TEXT NOT NULL,
    closed_at TIMESTAMPTZ,
    uploaded_at TIMESTAMPTZ,
    verified_at TIMESTAMPTZ
) ON COMMIT DROP;

\\copy market_data_segments_stage ({columns}) FROM '{psql_copy_path(csv_path)}' WITH (FORMAT csv, HEADER true, NULL '')

INSERT INTO {table} ({columns})
SELECT DISTINCT ON (object_key) {columns}
FROM market_data_segments_stage
ORDER BY object_key, segment_end_ns DESC, closed_at DESC NULLS LAST
ON CONFLICT (object_key) DO UPDATE SET
        {update_assignments},
        updated_at = now();

COMMIT;
"""


def build_upsert_update_assignments(table: str) -> str:
    same_content = f"{table}.sha256 = EXCLUDED.sha256 AND {table}.byte_size = EXCLUDED.byte_size"
    assignments: list[str] = []
    for column in SEGMENT_COLUMNS:
        if column == "object_key":
            continue
        if column == "status":
            assignments.append(
                f"""status = CASE
            WHEN {same_content}
             AND {table}.status IN ('uploaded', 'verified')
             AND EXCLUDED.status IN ('closed_local', 'upload_pending')
            THEN {table}.status
            ELSE EXCLUDED.status
        END"""
            )
        elif column in {"uploaded_at", "verified_at"}:
            assignments.append(
                f"{column} = CASE WHEN {same_content} "
                f"THEN COALESCE(EXCLUDED.{column}, {table}.{column}) ELSE EXCLUDED.{column} END"
            )
        elif column == "closed_at":
            assignments.append(
                f"{column} = CASE WHEN {same_content} "
                f"THEN COALESCE({table}.{column}, EXCLUDED.{column}) ELSE EXCLUDED.{column} END"
            )
        else:
            assignments.append(f"{column} = EXCLUDED.{column}")
    return ",\n        ".join(assignments)


def write_manifest_segments_csv(
    *,
    catalog_root: str | Path,
    market_data_root: str | Path,
    output_path: str | Path,
    colo: str,
    status: str = "closed_local",
    codec: str | None = None,
) -> int:
    catalog_root = Path(catalog_root)
    market_data_root = Path(market_data_root)
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with output_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=SEGMENT_COLUMNS)
        writer.writeheader()
        for row in iter_manifest_segment_rows(
            catalog_root=catalog_root,
            market_data_root=market_data_root,
            colo=colo,
            status=status,
            codec=codec,
        ):
            writer.writerow(row)
            count += 1
    return count


def write_local_segments_csv(
    *,
    market_data_root: str | Path,
    output_path: str | Path,
    colo: str,
    status: str = "upload_pending",
    codec: str | None = None,
    date: str | None = None,
) -> int:
    market_data_root = Path(market_data_root)
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with output_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=SEGMENT_COLUMNS)
        writer.writeheader()
        for row in iter_local_segment_rows(
            market_data_root=market_data_root,
            colo=colo,
            status=status,
            codec=codec,
            date=date,
        ):
            writer.writerow(row)
            count += 1
    return count


def iter_local_segment_rows(
    *,
    market_data_root: Path,
    colo: str,
    status: str,
    codec: str | None,
    date: str | None = None,
) -> Iterable[dict[str, object]]:
    for path in sorted(market_data_root.rglob("*.avro")):
        if date and not _path_matches_date(path, date):
            continue
        segment = segment_from_path(
            market_data_root,
            path,
            closed_only=True,
        )
        if segment is None:
            continue
        yield segment_row(
            market_data_root=market_data_root,
            segment=segment,
            colo=colo,
            status=status,
            codec=codec,
            closed_at=_file_mtime_iso(path),
        )


def write_spool_segments_csv(
    *,
    market_data_root: str | Path,
    spool_root: str | Path,
    output_path: str | Path,
    colo: str,
    status: str = "upload_pending",
    codec: str | None = None,
) -> SpoolIngestBatch:
    market_data_root = Path(market_data_root)
    spool_root = Path(spool_root)
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    event_paths = spool_event_paths(spool_root)
    imported_paths = []
    missing_events = []
    count = 0
    with output_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=SEGMENT_COLUMNS)
        writer.writeheader()
        for event_path in event_paths:
            payload = json.loads(event_path.read_text(encoding="utf-8"))
            raw_path = payload.get("local_path")
            if not isinstance(raw_path, str) or not raw_path:
                raise ValueError(f"segment spool event {event_path} is missing local_path")
            path = Path(raw_path)
            if not path.is_absolute():
                path = market_data_root / path
            try:
                # A missing file has no header to name its market, so look for
                # the file before resolving the market.
                path.stat()
                segment = segment_from_path(
                    market_data_root,
                    path,
                    closed_only=True,
                )
                if segment is None:
                    raise UnresolvedMarketError(f"segment spool event {event_path} did not map to a closed segment")
                row = segment_row(
                    market_data_root=market_data_root,
                    segment=segment,
                    colo=colo,
                    status=status,
                    codec=codec,
                    closed_at=str(payload.get("created_at") or _file_mtime_iso(path)),
                )
            except UnresolvedMarketError as error:
                logging.getLogger(__name__).error(
                    "Leaving spool event %s pending for %s: %s", event_path, path, error
                )
                continue
            except FileNotFoundError as error:
                # Only a missing segment is recoverable, not a missing queue file.
                if error.filename is None or Path(error.filename).absolute() != path.absolute():
                    raise
                missing_events.append(preserve_missing_event(spool_root, event_path, path, error))
                continue
            writer.writerow(row)
            imported_paths.append(event_path)
            count += 1
    return SpoolIngestBatch(
        row_count=count, event_paths=tuple(imported_paths), missing_events=tuple(missing_events)
    )


def segment_row(
    *,
    market_data_root: Path,
    segment: Segment,
    colo: str,
    status: str,
    codec: str | None,
    closed_at: str,
) -> dict[str, object]:
    local_path = market_data_root / segment.path
    return {
        "colo": colo_layout.require_colo(colo),
        "exchange": segment.partition.exchange,
        "instrument_id": segment.partition.instrument_id,
        "venue_symbol": segment.partition.instrument,
        "stream": segment.source_stream,
        "local_path": str(local_path),
        "object_key": "/".join([colo_layout.data_prefix(colo), segment.path]),
        "segment_start_ns": segment.start_ns,
        "segment_end_ns": segment.end_ns or "",
        "date": segment.partition.date,
        "byte_size": segment.byte_size,
        "sha256": segment.sha256,
        "codec": codec or "",
        "status": status,
        "closed_at": closed_at,
        "uploaded_at": "",
        "verified_at": "",
    }


def iter_manifest_segment_rows(
    *,
    catalog_root: Path,
    market_data_root: Path,
    colo: str,
    status: str,
    codec: str | None,
) -> Iterable[dict[str, object]]:
    for manifest_path in sorted(catalog_root.rglob("manifest.json")):
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        exchange = str(manifest.get("exchange") or "").upper()
        instrument_id = str(manifest.get("instrument_id") or "")
        venue_symbol = str(manifest.get("instrument") or "")
        date = str(manifest.get("date") or "")
        if not exchange or not instrument_id or not date:
            continue
        for segment in manifest.get("segments", []):
            if not isinstance(segment, dict):
                continue
            if not segment.get("closed") or segment.get("end_ns") is None:
                continue
            relative_path = str(segment.get("path") or "")
            if not relative_path:
                continue
            # The path, not the manifest, says which instrument a segment is.
            # Every venue resolves here: an allowlist grew one venue per commit
            # and silently trusted whichever ones it missed.
            local_path = market_data_root / relative_path
            partition = classify_partition(
                tuple(Path(relative_path).parts[:-4]), segment_path=local_path
            )
            if partition is None or partition[0].exchange != exchange:
                raise ValueError(f"invalid {exchange} segment path in {manifest_path}: {relative_path}")
            instrument_id = partition[0].instrument_id
            venue_symbol = partition[0].instrument
            yield {
                "colo": colo_layout.require_colo(colo),
                "exchange": exchange,
                "instrument_id": instrument_id,
                "venue_symbol": venue_symbol,
                "stream": str(segment.get("source_stream") or "events"),
                "local_path": str(local_path),
                "object_key": "/".join([colo_layout.data_prefix(colo), relative_path]),
                "segment_start_ns": int(segment["start_ns"]),
                "segment_end_ns": int(segment["end_ns"]),
                "date": date,
                "byte_size": int(segment.get("byte_size") or 0),
                "sha256": str(segment.get("sha256") or ""),
                "codec": codec or "",
                "status": status,
                "closed_at": "",
                "uploaded_at": "",
                "verified_at": "",
            }


def upsert_manifest_segments(
    *,
    catalog_root: str | Path,
    market_data_root: str | Path,
    database_url: str,
    table_name: str = DEFAULT_TABLE_NAME,
    colo: str,
    status: str = "closed_local",
    codec: str | None = None,
    psql_bin: str = "psql",
    replace_table: bool = False,
    runner: Runner | None = None,
) -> subprocess.CompletedProcess[str]:
    runner = runner or run_psql_checked
    env = psql_env(database_url)
    with tempfile.TemporaryDirectory(prefix="monte-segment-metadata-") as tmp:
        tmp_path = Path(tmp)
        csv_path = tmp_path / "segments.csv"
        row_count = write_manifest_segments_csv(
            catalog_root=catalog_root,
            market_data_root=market_data_root,
            output_path=csv_path,
            colo=colo,
            status=status,
            codec=codec,
        )
        script_path = tmp_path / "upsert.sql"
        script_path.write_text(
            build_upsert_script(
                csv_path=csv_path,
                table_name=table_name,
                replace_table=replace_table,
            ),
            encoding="utf-8",
        )
        result = run_psql_file(runner, psql_bin=psql_bin, script_path=script_path, env=env)
        result.segment_rows = row_count  # type: ignore[attr-defined]
        return result


def upsert_local_segments(
    *,
    market_data_root: str | Path,
    database_url: str,
    table_name: str = DEFAULT_TABLE_NAME,
    colo: str,
    status: str = "upload_pending",
    codec: str | None = None,
    date: str | None = None,
    psql_bin: str = "psql",
    replace_table: bool = False,
    runner: Runner | None = None,
) -> subprocess.CompletedProcess[str]:
    runner = runner or run_psql_checked
    env = psql_env(database_url)
    with tempfile.TemporaryDirectory(prefix="monte-segment-metadata-") as tmp:
        tmp_path = Path(tmp)
        csv_path = tmp_path / "segments.csv"
        row_count = write_local_segments_csv(
            market_data_root=market_data_root,
            output_path=csv_path,
            colo=colo,
            status=status,
            codec=codec,
            date=date,
        )
        result = _run_upsert_csv(
            csv_path=csv_path,
            database_url_env=env,
            table_name=table_name,
            psql_bin=psql_bin,
            replace_table=replace_table,
            runner=runner,
        )
        result.segment_rows = row_count  # type: ignore[attr-defined]
        return result


def ingest_segment_spool(
    *,
    market_data_root: str | Path,
    spool_root: str | Path,
    database_url: str,
    table_name: str = DEFAULT_TABLE_NAME,
    colo: str,
    status: str = "upload_pending",
    codec: str | None = None,
    psql_bin: str = "psql",
    runner: Runner | None = None,
) -> subprocess.CompletedProcess[str]:
    runner = runner or run_psql_checked
    env = psql_env(database_url)
    with tempfile.TemporaryDirectory(prefix="monte-segment-spool-") as tmp:
        tmp_path = Path(tmp)
        csv_path = tmp_path / "segments.csv"
        batch = write_spool_segments_csv(
            market_data_root=market_data_root,
            spool_root=spool_root,
            output_path=csv_path,
            colo=colo,
            status=status,
            codec=codec,
        )
        if batch.row_count == 0:
            result = subprocess.CompletedProcess([psql_bin], 0, "", "")
            result.segment_rows = 0  # type: ignore[attr-defined]
            result.event_rows = 0  # type: ignore[attr-defined]
            result.missing_events = batch.missing_events  # type: ignore[attr-defined]
            return result
        result = _run_upsert_csv(
            csv_path=csv_path,
            database_url_env=env,
            table_name=table_name,
            psql_bin=psql_bin,
            replace_table=False,
            runner=runner,
        )
        for event_path in batch.event_paths:
            acknowledge_event(Path(spool_root), event_path)
        result.segment_rows = batch.row_count  # type: ignore[attr-defined]
        result.event_rows = len(batch.event_paths)  # type: ignore[attr-defined]
        result.missing_events = batch.missing_events  # type: ignore[attr-defined]
        return result


def _run_upsert_csv(
    *,
    csv_path: Path,
    database_url_env: dict[str, str],
    table_name: str,
    psql_bin: str,
    replace_table: bool,
    runner: Runner,
) -> subprocess.CompletedProcess[str]:
    script_path = csv_path.parent / "upsert.sql"
    script_path.write_text(
        build_upsert_script(
            csv_path=csv_path,
            table_name=table_name,
            replace_table=replace_table,
        ),
        encoding="utf-8",
    )
    return run_psql_file(
        runner, psql_bin=psql_bin, script_path=script_path, env=database_url_env
    )


def build_manifest_export_query_script(
    *,
    csv_path: str | Path,
    table_name: str,
    colo: str,
    date: str | None = None,
    updated_days: int | None = None,
    statuses: tuple[str, ...] = REMOTE_READY_STATUSES,
) -> str:
    """Select one UTC `date`, or every past day with a row updated in `updated_days`."""
    if (date is None) == (updated_days is None):
        raise ValueError("pass either date or updated_days")
    if updated_days is not None and updated_days < 1:
        raise ValueError("updated_days must be at least 1")
    table = quote_table_name(table_name)
    columns = ", ".join(SEGMENT_COLUMNS)
    ready = (
        f"colo = {_sql_literal(colo_layout.require_colo(colo))} "
        f"AND status IN ({sql_in_list(statuses)})"
    )
    if date is not None:
        days = f"date = {_sql_literal(date)}"
    else:
        # A manifest lists a whole day, so select all rows of each day.
        days = (
            "date < (now() AT TIME ZONE 'UTC')::date AND (instrument_id, date) IN ("
            f"SELECT instrument_id, date FROM {table} WHERE {ready} "
            f"AND updated_at >= now() - interval '{int(updated_days)} days')"
        )
    query = (
        f"SELECT {columns} "
        f"FROM {table} "
        f"WHERE {ready} AND {days} "
        "ORDER BY exchange, instrument_id, stream, segment_start_ns"
    )
    return psql_copy_to_csv_script(query, csv_path)


def export_manifests_from_database(
    *,
    catalog_root: str | Path,
    market_data_root: str | Path,
    database_url: str,
    date: str | None = None,
    updated_days: int | None = None,
    table_name: str = DEFAULT_TABLE_NAME,
    colo: str,
    statuses: tuple[str, ...] = REMOTE_READY_STATUSES,
    psql_bin: str = "psql",
    runner: Runner | None = None,
) -> ManifestExportSummary:
    return run_psql_copy_to_csv(
        build_script=lambda csv_path: build_manifest_export_query_script(
            csv_path=csv_path,
            table_name=table_name,
            colo=colo,
            date=date,
            updated_days=updated_days,
            statuses=statuses,
        ),
        parse_csv=lambda csv_path: write_manifests_from_segments_csv(
            csv_path=csv_path,
            catalog_root=catalog_root,
            market_data_root=market_data_root,
            colo=colo,
        ),
        database_url=database_url,
        psql_bin=psql_bin,
        runner=runner,
        prefix="monte-manifest-export-",
        script_name="export.sql",
    )


def write_manifests_from_segments_csv(
    *,
    csv_path: str | Path,
    catalog_root: str | Path,
    market_data_root: str | Path,
    colo: str,
) -> ManifestExportSummary:
    catalog_root = Path(catalog_root)
    market_data_root = Path(market_data_root)
    manifests: dict[PartitionKey, list[Segment]] = {}
    row_count = 0
    with Path(csv_path).open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            path = _relative_path_from_row(row, market_data_root=market_data_root, colo=colo)
            key = _partition_key_from_row(row, path)
            manifests.setdefault(key, []).append(
                Segment(
                    partition=key,
                    source_stream=row["stream"],
                    path=path,
                    start_ns=int(row["segment_start_ns"]),
                    end_ns=int(row["segment_end_ns"]),
                    closed=True,
                    byte_size=int(row["byte_size"]),
                    sha256=row["sha256"],
                )
            )
            row_count += 1
    for key, segments in manifests.items():
        write_manifest(
            catalog_root=catalog_root,
            market_data_root=market_data_root,
            key=key,
            segments=segments,
        )
    return ManifestExportSummary(
        segment_rows=row_count,
        manifests_written=len(manifests),
        catalog_root=catalog_root,
    )


def index_name(table_name: str, suffix: str) -> str:
    if not TABLE_RE.fullmatch(table_name):
        quote_table_name(table_name)
    base = table_name.split(".")[-1]
    return quote_table_name(f"{base}_{suffix}_idx")


def _partition_key_from_row(row: dict[str, str], path: str) -> PartitionKey:
    exchange = row["exchange"].upper()
    instrument_id = row["instrument_id"]
    prefix = f"{exchange}."
    instrument = instrument_id.removeprefix(prefix)
    if instrument == instrument_id:
        instrument = row["venue_symbol"]
    match path.split("/"):
        case ["external", exchange_dir, _, external_channel, *_]:
            channel = external_catalog_channel(exchange_dir, external_channel)
        case _:
            channel = DEFAULT_CHANNEL
    return PartitionKey(
        exchange=exchange,
        instrument=instrument,
        channel=channel,
        date=row["date"],
    )


def _relative_path_from_row(
    row: dict[str, str],
    *,
    market_data_root: Path,
    colo: str,
) -> str:
    object_key = row["object_key"].strip("/")
    prefix = colo_layout.data_prefix(colo)
    if object_key == prefix:
        raise ValueError("segment object_key cannot equal the data prefix")
    if object_key.startswith(f"{prefix}/"):
        return validate_relative_segment_path(object_key[len(prefix) + 1 :])
    raw_local = row.get("local_path") or ""
    if not raw_local:
        raise ValueError(f"segment row missing local_path for object_key={row['object_key']!r}")
    resolved_root = market_data_root.resolve()
    resolved_local = Path(raw_local).resolve()
    if resolved_root not in resolved_local.parents:
        raise ValueError(
            f"segment row escapes colo prefix {prefix!r} and market_data_root {resolved_root}: "
            f"object_key={row['object_key']!r}, local_path={row['local_path']!r}"
        )
    return validate_relative_segment_path(
        resolved_local.relative_to(resolved_root).as_posix()
    )


def _path_matches_date(path: Path, date: str) -> bool:
    year, month, day = date.split("-")
    parts = path.parts
    return len(parts) >= 4 and tuple(parts[-4:-1]) == (year, month, day)


def _file_mtime_iso(path: Path) -> str:
    return (
        datetime.fromtimestamp(path.stat().st_mtime, timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


def main(argv: list[str] | None = None) -> int:
    parser = arg_parser()
    args = parser.parse_args(argv)
    if args.command == "schema":
        print(build_schema_sql(table_name=args.table_name))
        return 0
    if args.command == "upsert-manifests":
        database_url = require_database_url(parser, args.database_url_env)
        result = upsert_manifest_segments(
            catalog_root=args.catalog_root,
            market_data_root=args.market_data_root,
            database_url=database_url,
            table_name=args.table_name,
            colo=args.colo,
            status=args.status,
            codec=args.codec,
            psql_bin=args.psql_bin,
            replace_table=args.replace_table,
        )
        print(
            json.dumps(
                {
                    "completed": True,
                    "table": args.table_name,
                    "segment_rows": getattr(result, "segment_rows", None),
                    "database_url_env": args.database_url_env,
                },
                indent=2,
            )
        )
        return 0
    if args.command == "upsert-local":
        database_url = require_database_url(parser, args.database_url_env)
        result = upsert_local_segments(
            market_data_root=args.market_data_root,
            database_url=database_url,
            table_name=args.table_name,
            colo=args.colo,
            status=args.status,
            codec=args.codec,
            date=args.date,
            psql_bin=args.psql_bin,
            replace_table=args.replace_table,
        )
        print(
            json.dumps(
                {
                    "completed": True,
                    "table": args.table_name,
                    "segment_rows": getattr(result, "segment_rows", None),
                    "database_url_env": args.database_url_env,
                },
                indent=2,
            )
        )
        return 0
    if args.command == "ingest-diagnostics":
        database_url = require_database_url(parser, args.database_url_env)
        result = ingest_diagnostic_spool(
            spool_root=args.spool_root,
            database_url=database_url,
            table_name=args.table_name,
            psql_bin=args.psql_bin,
        )
        print(
            json.dumps(
                {
                    "diagnostic_rows": getattr(result, "diagnostic_rows", 0),
                    "event_rows": getattr(result, "event_rows", 0),
                }
            )
        )
        return 0

    if args.command == "ingest-spool":
        database_url = require_database_url(parser, args.database_url_env)
        result = ingest_segment_spool(
            market_data_root=args.market_data_root,
            spool_root=args.spool_root,
            database_url=database_url,
            table_name=args.table_name,
            colo=args.colo,
            status=args.status,
            codec=args.codec,
            psql_bin=args.psql_bin,
        )
        print(
            json.dumps(
                {
                    "completed": True,
                    "table": args.table_name,
                    "segment_rows": getattr(result, "segment_rows", None),
                    "event_rows": getattr(result, "event_rows", None),
                    "missing_event_count": len(getattr(result, "missing_events", ())),
                    "missing_events": getattr(result, "missing_events", ()),
                    "database_url_env": args.database_url_env,
                },
                indent=2,
            )
        )
        return 0
    if args.command == "export-manifests":
        if args.updated_days is not None and args.updated_days < 1:
            parser.error("--updated-days must be at least 1")
        database_url = require_database_url(parser, args.database_url_env)
        summary = export_manifests_from_database(
            catalog_root=args.catalog_root,
            market_data_root=args.market_data_root,
            database_url=database_url,
            date=args.date,
            updated_days=args.updated_days,
            table_name=args.table_name,
            colo=args.colo,
            statuses=tuple(args.status),
            psql_bin=args.psql_bin,
        )
        print(json.dumps(summary.to_dict(), indent=2))
        return 0
    parser.error("a command is required")
    return 2


def _add_colo_arg(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--colo", required=True, help="the colo whose segments these are (see colo.py)"
    )


def arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="market-data-metadata-db",
        description="Load market-data segment metadata into Postgres.",
    )
    subparsers = parser.add_subparsers(dest="command")
    schema = subparsers.add_parser("schema", help="print the segment metadata schema")
    schema.add_argument("--table-name", default=DEFAULT_TABLE_NAME)
    upsert = subparsers.add_parser("upsert-manifests", help="upsert manifest segments")
    upsert.add_argument("--market-data-root", required=True)
    upsert.add_argument("--catalog-root", required=True)
    upsert.add_argument("--database-url-env", default=DEFAULT_DATABASE_URL_ENV)
    upsert.add_argument("--table-name", default=DEFAULT_TABLE_NAME)
    _add_colo_arg(upsert)
    upsert.add_argument("--status", default="closed_local")
    upsert.add_argument("--codec")
    upsert.add_argument("--psql-bin", default="psql")
    upsert.add_argument("--replace-table", action="store_true")
    local = subparsers.add_parser(
        "upsert-local",
        help="scan local finalized Avro files and upsert segment rows",
    )
    local.add_argument("--market-data-root", required=True)
    local.add_argument("--database-url-env", default=DEFAULT_DATABASE_URL_ENV)
    local.add_argument("--table-name", default=DEFAULT_TABLE_NAME)
    _add_colo_arg(local)
    local.add_argument("--status", default="upload_pending")
    local.add_argument("--codec")
    local.add_argument("--date", help="limit scan to YYYY-MM-DD")
    local.add_argument("--psql-bin", default="psql")
    local.add_argument("--replace-table", action="store_true")
    spool = subparsers.add_parser(
        "ingest-spool",
        help="upsert finalized segment events from a durable local spool",
    )
    diagnostics = subparsers.add_parser(
        "ingest-diagnostics",
        help="upsert recorder diagnostics (e.g. unconfigured markets) from a local spool",
    )
    diagnostics.add_argument("--spool-root", required=True)
    diagnostics.add_argument("--database-url-env", default=DEFAULT_DATABASE_URL_ENV)
    diagnostics.add_argument("--table-name", default=DIAGNOSTICS_TABLE_NAME)
    diagnostics.add_argument("--psql-bin", default="psql")
    spool.add_argument("--market-data-root", required=True)
    spool.add_argument("--spool-root", required=True)
    spool.add_argument("--database-url-env", default=DEFAULT_DATABASE_URL_ENV)
    spool.add_argument("--table-name", default=DEFAULT_TABLE_NAME)
    _add_colo_arg(spool)
    spool.add_argument("--status", default="upload_pending")
    spool.add_argument("--codec")
    spool.add_argument("--psql-bin", default="psql")
    export = subparsers.add_parser(
        "export-manifests",
        help="export object-store manifests from uploaded Postgres segment rows",
    )
    export.add_argument("--market-data-root", required=True)
    export.add_argument("--catalog-root", required=True)
    days = export.add_mutually_exclusive_group(required=True)
    days.add_argument("--date", help="export one UTC day")
    days.add_argument(
        "--updated-days",
        type=int,
        help="export every past UTC day with a segment indexed or uploaded in this many days",
    )
    export.add_argument("--database-url-env", default=DEFAULT_DATABASE_URL_ENV)
    export.add_argument("--table-name", default=DEFAULT_TABLE_NAME)
    _add_colo_arg(export)
    export.add_argument(
        "--status",
        action="append",
        default=list(REMOTE_READY_STATUSES),
        help="status to include; may be repeated",
    )
    export.add_argument("--psql-bin", default="psql")
    return parser


if __name__ == "__main__":
    raise SystemExit(main())
