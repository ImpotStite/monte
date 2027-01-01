from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import contextlib
import csv
from dataclasses import dataclass
import json
import logging
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable

from monte.market_data.psql import (
    psql_copy_to_csv_script,
    psql_env,
    quote_table_name,
    require_database_url,
    run_psql_checked as _run_db_checked,
    run_psql_copy_to_csv,
    run_psql_file,
    sql_in_list,
    sql_literal as _sql_literal,
)
from monte.market_data.fetch_batch import download_segment_batch, segment_batches
from monte.market_data.legacy_market import LEGACY_MARKET_FILE
from monte.market_data.metadata_db import (
    DEFAULT_DATABASE_URL_ENV,
    DEFAULT_TABLE_NAME,
    SEGMENT_COLUMNS,
)
from monte.market_data.segment_paths import (
    resolve_contained_path,
    segment_market_dir_relative,
    validate_local_segment_file,
    validate_relative_local_segment,
    validate_relative_segment_path,
)
from monte._hashing import file_sha256
from monte._subprocess import run_checked as _run_checked
from monte._config import read_json as _read_json
from monte.market_data import colo as colo_layout

logger = logging.getLogger(__name__)

JsonObject = dict[str, Any]
DEFAULT_UPLOAD_STATUSES = ("closed_local", "upload_pending", "uploading")
# Each status update is a round trip to a remote database and each copy is an
# rclone process, so a database upload marks a batch at a time and copies in
# parallel; one at a time it managed about 2,000 files an hour.
DEFAULT_UPLOAD_BATCH_SIZE = 500
DEFAULT_UPLOAD_CONCURRENCY = 16
DEFAULT_UPLOAD_STATE_FLUSH_INTERVAL = 64
# A copy that never ends would hold up every other upload, and rclone's own
# limits have missed one that retried for half an hour. Large segments get
# longer, at a rate far below any working link's.
MIN_COPY_TIMEOUT_SECONDS = 600
MIN_COPY_BYTES_PER_SECOND = 100_000


@dataclass(frozen=True)
class ObjectStore:
    """One colo's segments and manifests in object storage."""

    remote: str
    data_prefix: str
    catalog_prefix: str

    @classmethod
    def for_colo(cls, remote: str, colo: str) -> "ObjectStore":
        return cls(
            remote=remote,
            data_prefix=colo_layout.data_prefix(colo),
            catalog_prefix=colo_layout.catalog_prefix(colo),
        )

    def data_path(self, relative_path: str) -> str:
        return self.remote_path(self.data_prefix, relative_path)

    def catalog_path(self, partition: str) -> str:
        return self.remote_path(self.catalog_prefix, partition, "manifest.json")

    def remote_path(self, *parts: str) -> str:
        suffix = "/".join(_clean_part(part) for part in parts if _clean_part(part))
        remote = self.remote.rstrip("/")
        if remote.endswith(":"):
            return f"{remote}{suffix}" if suffix else remote
        return f"{remote}/{suffix}" if suffix else remote


@dataclass(frozen=True)
class SyncAction:
    kind: str
    local_path: str
    remote_path: str
    byte_size: int | None = None
    sha256: str | None = None
    partition: str | None = None
    source_path: str | None = None
    object_key: str | None = None

    def to_dict(self) -> JsonObject:
        payload: JsonObject = {
            "kind": self.kind,
            "local_path": self.local_path,
            "remote_path": self.remote_path,
        }
        if self.byte_size is not None:
            payload["byte_size"] = self.byte_size
        if self.sha256 is not None:
            payload["sha256"] = self.sha256
        if self.partition is not None:
            payload["partition"] = self.partition
        if self.source_path is not None:
            payload["source_path"] = self.source_path
        if self.object_key is not None:
            payload["object_key"] = self.object_key
        return payload


@dataclass(frozen=True)
class UploadedSegment:
    remote_path: str
    source_path: str | None
    byte_size: int
    sha256: str
    uploaded_at_ns: int

    @classmethod
    def from_dict(cls, remote_path: str, payload: JsonObject) -> "UploadedSegment":
        byte_size = payload.get("byte_size")
        uploaded_at_ns = payload.get("uploaded_at_ns")
        sha256 = payload.get("sha256")
        if not isinstance(byte_size, int):
            raise ValueError(f"upload state record for {remote_path} is missing byte_size")
        if not isinstance(uploaded_at_ns, int):
            raise ValueError(f"upload state record for {remote_path} is missing uploaded_at_ns")
        if not isinstance(sha256, str) or not sha256:
            raise ValueError(f"upload state record for {remote_path} is missing sha256")
        source_path = payload.get("source_path")
        if source_path is not None and not isinstance(source_path, str):
            raise ValueError(f"upload state record for {remote_path} has invalid source_path")
        return cls(
            remote_path=remote_path,
            source_path=source_path,
            byte_size=byte_size,
            sha256=sha256,
            uploaded_at_ns=uploaded_at_ns,
        )

    def to_dict(self) -> JsonObject:
        payload: JsonObject = {
            "byte_size": self.byte_size,
            "sha256": self.sha256,
            "uploaded_at_ns": self.uploaded_at_ns,
        }
        if self.source_path is not None:
            payload["source_path"] = self.source_path
        return payload


class UploadState:
    schema_version = 1

    def __init__(self, segments: dict[str, UploadedSegment] | None = None) -> None:
        self.segments = segments or {}

    @classmethod
    def load(cls, path: str | Path) -> "UploadState":
        path = Path(path)
        if not path.exists():
            return cls()
        payload = _read_json(path)
        if payload.get("schema_version") != cls.schema_version:
            raise ValueError(f"unsupported upload state schema_version in {path}")
        raw_segments = payload.get("segments", {})
        if not isinstance(raw_segments, dict):
            raise ValueError(f"upload state segments must be an object in {path}")
        segments: dict[str, UploadedSegment] = {}
        for remote_path, record in raw_segments.items():
            if not isinstance(remote_path, str) or not isinstance(record, dict):
                raise ValueError(f"invalid upload state record in {path}")
            segments[remote_path] = UploadedSegment.from_dict(remote_path, record)
        return cls(segments)

    def has_uploaded(self, action: SyncAction) -> bool:
        if action.kind != "upload_segment":
            return False
        if action.byte_size is None or action.sha256 is None:
            return False
        segment = self.segments.get(action.remote_path)
        return (
            segment is not None
            and segment.byte_size == action.byte_size
            and segment.sha256 == action.sha256
        )

    def mark_uploaded(self, action: SyncAction, *, uploaded_at_ns: int | None = None) -> None:
        if action.kind != "upload_segment":
            return
        if action.byte_size is None or action.sha256 is None:
            return
        self.segments[action.remote_path] = UploadedSegment(
            remote_path=action.remote_path,
            source_path=action.source_path,
            byte_size=action.byte_size,
            sha256=action.sha256,
            uploaded_at_ns=uploaded_at_ns or time.time_ns(),
        )

    def write(self, path: str | Path) -> None:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "schema_version": self.schema_version,
            "segments": {
                remote_path: segment.to_dict()
                for remote_path, segment in sorted(self.segments.items())
            },
        }
        tmp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                "w",
                encoding="utf-8",
                dir=path.parent,
                prefix=f".{path.name}.",
                suffix=".tmp",
                delete=False,
            ) as handle:
                tmp_path = Path(handle.name)
                json.dump(payload, handle, indent=2, sort_keys=True)
                handle.write("\n")
            tmp_path.replace(path)
        except BaseException:
            if tmp_path is not None:
                with contextlib.suppress(OSError):
                    tmp_path.unlink(missing_ok=True)
            raise


@dataclass(frozen=True)
class UploadPlan:
    actions: tuple[SyncAction, ...]
    manifest_payloads: dict[str, JsonObject]
    skipped_active_segments: int
    skipped_uploaded_segments: int = 0

    def to_dict(self) -> JsonObject:
        return {
            "actions": [action.to_dict() for action in self.actions],
            "skipped_active_segments": self.skipped_active_segments,
            "skipped_uploaded_segments": self.skipped_uploaded_segments,
        }


@dataclass(frozen=True)
class FetchPlan:
    actions: tuple[SyncAction, ...]
    needs_remote_manifest: bool = False

    def to_dict(self) -> JsonObject:
        return {
            "actions": [action.to_dict() for action in self.actions],
            "needs_remote_manifest": self.needs_remote_manifest,
        }


@dataclass(frozen=True)
class DatabaseSegmentRow:
    local_path: str
    object_key: str
    byte_size: int
    sha256: str


@dataclass(frozen=True)
class DatabaseUploadPlan:
    actions: tuple[SyncAction, ...]
    skipped_missing_files: int = 0
    skipped_size_mismatch: int = 0
    skipped_hash_mismatch: int = 0

    def to_dict(self) -> JsonObject:
        return {
            "actions": [action.to_dict() for action in self.actions],
            "skipped_missing_files": self.skipped_missing_files,
            "skipped_size_mismatch": self.skipped_size_mismatch,
            "skipped_hash_mismatch": self.skipped_hash_mismatch,
        }


@dataclass(frozen=True)
class ManifestUploadPlan:
    actions: tuple[SyncAction, ...]
    catalog_root: str
    remote_root: str

    def to_dict(self) -> JsonObject:
        return {"actions": [action.to_dict() for action in self.actions]}


Runner = Callable[[list[str]], subprocess.CompletedProcess[str]]
DbRunner = Callable[..., subprocess.CompletedProcess[str]]


def build_upload_plan(
    *,
    market_data_root: str | Path,
    catalog_root: str | Path,
    store: ObjectStore,
    include_active: bool = False,
    upload_state: UploadState | None = None,
    manifest_first: bool = False,
    max_segment_uploads: int | None = None,
) -> UploadPlan:
    market_data_root = Path(market_data_root)
    catalog_root = Path(catalog_root)
    actions: list[SyncAction] = []
    manifest_payloads: dict[str, JsonObject] = {}
    skipped_active_segments = 0
    skipped_uploaded_segments = 0
    segment_uploads = 0

    for manifest_path in sorted(catalog_root.rglob("manifest.json")):
        partition = manifest_path.parent.relative_to(catalog_root).as_posix()
        manifest = _read_json(manifest_path)
        closed_segments = []
        partition_actions: list[SyncAction] = []
        for segment in manifest.get("segments", []):
            if not isinstance(segment, dict):
                continue
            closed = bool(segment.get("closed"))
            if not closed and not include_active:
                skipped_active_segments += 1
                continue
            local_path, relative_path, byte_size = validate_relative_local_segment(
                market_data_root=market_data_root,
                relative_path=str(segment["path"]),
                data_prefix=store.data_prefix,
            )
            action = SyncAction(
                kind="upload_segment",
                local_path=str(local_path),
                remote_path=store.data_path(relative_path),
                byte_size=byte_size,
                sha256=str(segment.get("sha256") or file_sha256(local_path)),
                partition=partition,
                source_path=relative_path,
            )
            if upload_state is not None and upload_state.has_uploaded(action):
                skipped_uploaded_segments += 1
            elif max_segment_uploads is not None and segment_uploads >= max_segment_uploads:
                pass
            else:
                partition_actions.append(action)
                segment_uploads += 1
            closed_segments.append(segment)

        payload = {
            **manifest,
            "segments": closed_segments,
            "segment_count": len(closed_segments),
            "closed_segment_count": sum(1 for segment in closed_segments if segment.get("closed")),
            "active_segment_count": sum(1 for segment in closed_segments if not segment.get("closed")),
        }
        manifest_payloads[partition] = payload
        manifest_action = SyncAction(
            kind="upload_manifest",
            local_path=str(manifest_path),
            remote_path=store.catalog_path(partition),
            byte_size=len(_manifest_bytes(payload)),
            partition=partition,
        )
        if manifest_first:
            actions.append(manifest_action)
            actions.extend(partition_actions)
        else:
            actions.extend(partition_actions)
            actions.append(manifest_action)

    return UploadPlan(
        actions=tuple(actions),
        manifest_payloads=manifest_payloads,
        skipped_active_segments=skipped_active_segments,
        skipped_uploaded_segments=skipped_uploaded_segments,
    )


def _copy_segment(
    action: SyncAction, *, rclone_bin: str, runner: Runner | None
) -> subprocess.CompletedProcess[str]:
    argv = [rclone_bin, "copyto", action.local_path, action.remote_path]
    if runner is not None:
        return runner(argv)
    timeout = max(
        MIN_COPY_TIMEOUT_SECONDS, (action.byte_size or 0) / MIN_COPY_BYTES_PER_SECOND
    )
    return _run_checked(argv, timeout=timeout)


def execute_upload_plan(
    plan: UploadPlan,
    *,
    rclone_bin: str = "rclone",
    runner: Runner | None = None,
    upload_state: UploadState | None = None,
    upload_state_path: str | Path | None = None,
    flush_interval: int = DEFAULT_UPLOAD_STATE_FLUSH_INTERVAL,
    keep_published: bool = False,
) -> list[subprocess.CompletedProcess[str]]:
    """Execute upload actions, checkpointing upload_state every `flush_interval` segments.

    With `keep_published`, a manifest keeps the segments the remote one lists by then.

    Python exceptions flush pending state in `finally:` without masking the primary
    error. Hard termination (`SIGTERM`/`SIGKILL`) can lose up to `flush_interval - 1`
    checkpoints, which are safely re-uploaded on the next run since `rclone copyto`
    is idempotent for immutable closed segments.
    """
    if flush_interval < 1:
        raise ValueError("flush_interval must be >= 1")
    copy_runner = runner
    runner = runner or _run_checked
    results: list[subprocess.CompletedProcess[str]] = []
    dirty_since_flush = 0
    in_flight_error = False
    flush_failed = False
    try:
        with tempfile.TemporaryDirectory(prefix="monte-upload-manifests-") as tmpdir:
            tmp_root = Path(tmpdir)
            for action in plan.actions:
                if action.kind == "upload_segment":
                    results.append(
                        _copy_segment(action, rclone_bin=rclone_bin, runner=copy_runner)
                    )
                    if upload_state is not None:
                        upload_state.mark_uploaded(action)
                        if action.byte_size is not None and action.sha256 is not None:
                            dirty_since_flush += 1
                            if (
                                upload_state_path is not None
                                and dirty_since_flush >= flush_interval
                            ):
                                try:
                                    upload_state.write(upload_state_path)
                                except BaseException:
                                    flush_failed = True
                                    raise
                                dirty_since_flush = 0
                elif action.kind == "upload_manifest":
                    if action.partition is None:
                        raise ValueError("manifest action missing partition")
                    tmp_path = resolve_contained_path(tmp_root, f"{action.partition}/manifest.json")
                    tmp_path.parent.mkdir(parents=True, exist_ok=True)
                    payload = plan.manifest_payloads[action.partition]
                    if keep_published:
                        remote = read_remote_manifest(
                            action.remote_path, rclone_bin=rclone_bin, runner=runner
                        )
                        payload = merge_manifest(remote, payload)
                    tmp_path.write_bytes(_manifest_bytes(payload))
                    results.append(
                        runner([rclone_bin, "copyto", str(tmp_path), action.remote_path])
                    )
                else:
                    raise ValueError(f"unsupported upload action {action.kind}")
    except BaseException:
        in_flight_error = True
        raise
    finally:
        if (
            dirty_since_flush > 0
            and not flush_failed
            and upload_state is not None
            and upload_state_path is not None
        ):
            if in_flight_error:
                try:
                    upload_state.write(upload_state_path)
                except Exception as exc:
                    logger.warning(
                        "failed to flush upload state to %s after upload error: %s",
                        upload_state_path,
                        exc,
                    )
            else:
                upload_state.write(upload_state_path)
    return results


def read_remote_manifest(
    remote_path: str, *, rclone_bin: str = "rclone", runner: Runner | None = None
) -> JsonObject | None:
    """The manifest at `remote_path`, or None when the store has none there."""
    runner = runner or _run_checked
    try:
        text = runner([rclone_bin, "cat", remote_path]).stdout
    except subprocess.CalledProcessError as error:
        if error.returncode not in (3, 4):
            raise
        return None
    return json.loads(text) if text else None


def merge_manifest(previous: JsonObject | None, added: JsonObject) -> JsonObject:
    """`added` with the segments only `previous` lists. Raise if one overlaps
    an added segment of its stream: replay would read those events twice."""
    if previous is None:
        return added
    if previous["instrument_id"] != added["instrument_id"]:
        raise ValueError("remote manifest instrument mismatch")
    paths = {segment["path"] for segment in added["segments"]}
    kept = [segment for segment in previous["segments"] if segment["path"] not in paths]
    for segment in added["segments"]:
        for other in kept:
            if (
                other["path"].rpartition("/")[0] == segment["path"].rpartition("/")[0]
                and other["start_ns"] < segment["end_ns"]
                and (other.get("end_ns") is None or other["end_ns"] > segment["start_ns"])
            ):
                raise ValueError(f"overlapping remote segment: {other['path']}")
    segments = sorted(kept + added["segments"], key=lambda row: row["start_ns"])
    closed = sum(bool(row.get("closed")) for row in segments)
    return previous | dict(
        segments=segments,
        segment_count=len(segments),
        closed_segment_count=closed,
        active_segment_count=len(segments) - closed,
        generated_at=added["generated_at"],
    )


def build_database_upload_plan(
    *,
    rows: list[DatabaseSegmentRow],
    store: ObjectStore,
    market_data_root: str | Path,
    max_segment_uploads: int | None = None,
    verify_local_sha256: bool = True,
) -> DatabaseUploadPlan:
    actions: list[SyncAction] = []
    skipped_missing_files = 0
    skipped_size_mismatch = 0
    skipped_hash_mismatch = 0
    for row in rows:
        try:
            local_path, relative_path, actual_size = validate_local_segment_file(
                local_path=row.local_path,
                market_data_root=market_data_root,
                data_prefix=store.data_prefix,
                object_key=row.object_key,
            )
        except FileNotFoundError:
            skipped_missing_files += 1
            continue
        if actual_size != row.byte_size:
            skipped_size_mismatch += 1
            continue
        if verify_local_sha256 and file_sha256(local_path) != row.sha256:
            skipped_hash_mismatch += 1
            continue
        if max_segment_uploads is not None and len(actions) >= max_segment_uploads:
            break
        actions.append(
            SyncAction(
                kind="upload_segment",
                local_path=str(local_path),
                remote_path=store.remote_path(row.object_key),
                byte_size=row.byte_size,
                sha256=row.sha256,
                source_path=relative_path,
                object_key=row.object_key,
            )
        )
    return DatabaseUploadPlan(
        actions=tuple(actions),
        skipped_missing_files=skipped_missing_files,
        skipped_size_mismatch=skipped_size_mismatch,
        skipped_hash_mismatch=skipped_hash_mismatch,
    )


def execute_database_upload_plan(
    plan: DatabaseUploadPlan,
    *,
    database_url: str,
    table_name: str = DEFAULT_TABLE_NAME,
    psql_bin: str = "psql",
    rclone_bin: str = "rclone",
    runner: Runner | None = None,
    db_runner: DbRunner | None = None,
    batch_size: int = DEFAULT_UPLOAD_BATCH_SIZE,
    concurrency: int = DEFAULT_UPLOAD_CONCURRENCY,
) -> list[subprocess.CompletedProcess[str]]:
    """Upload `plan` a batch at a time: mark the batch uploading, copy its files
    in parallel, then mark the files that copied as uploaded.

    Every failed copy in a batch, including one that ran out of time, is reported
    and the first is raised, after the rest of the batch is recorded; the failed
    rows stay `uploading`, which the next run selects again. A row whose segment
    was replaced meanwhile has another hash, keeps its status, and is uploaded
    by the next run.
    """
    if batch_size < 1 or concurrency < 1:
        raise ValueError("batch_size and concurrency must be positive")
    db_runner = db_runner or _run_db_checked
    env = psql_env(database_url)

    def set_status(segments: list[tuple[str, str]], status: str) -> None:
        update_segment_status(
            segments=segments,
            status=status,
            database_env=env,
            table_name=table_name,
            psql_bin=psql_bin,
            runner=db_runner,
        )

    results: list[subprocess.CompletedProcess[str]] = []
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        for start in range(0, len(plan.actions), batch_size):
            batch = plan.actions[start : start + batch_size]
            segments: list[tuple[str, str]] = []
            for action in batch:
                if action.object_key is None or action.sha256 is None:
                    raise ValueError("database upload action is missing object_key or sha256")
                segments.append((action.object_key, action.sha256))
            set_status(segments, "uploading")
            futures = [
                pool.submit(_copy_segment, action, rclone_bin=rclone_bin, runner=runner)
                for action in batch
            ]
            uploaded: list[tuple[str, str]] = []
            failures: list[tuple[str, BaseException]] = []
            for segment, future in zip(segments, futures):
                try:
                    results.append(future.result())
                except Exception as error:
                    failures.append((segment[0], error))
                else:
                    uploaded.append(segment)
            if uploaded:
                set_status(uploaded, "uploaded")
            if failures:
                for object_key, error in failures:
                    print(f"copy failed: {object_key}: {error}", file=sys.stderr)
                print(f"{len(failures)} of {len(batch)} copies failed", file=sys.stderr)
                raise failures[0][1]
    return results


def build_manifest_upload_plan(
    *,
    catalog_root: str | Path,
    store: ObjectStore,
) -> ManifestUploadPlan:
    catalog_root = Path(catalog_root)
    actions = [
        SyncAction(
            kind="upload_manifest",
            local_path=str(path),
            remote_path=store.catalog_path(path.parent.relative_to(catalog_root).as_posix()),
            partition=path.parent.relative_to(catalog_root).as_posix(),
        )
        for path in sorted(catalog_root.rglob("manifest.json"))
    ]
    return ManifestUploadPlan(
        actions=tuple(actions),
        catalog_root=str(catalog_root),
        remote_root=store.remote_path(store.catalog_prefix),
    )


def execute_manifest_upload_plan(
    plan: ManifestUploadPlan,
    *,
    rclone_bin: str = "rclone",
    runner: Runner | None = None,
) -> None:
    """Upload the manifests that differ from the remote ones.

    A catalog holds every past day, so one rclone lists the remote catalog and
    compares checksums instead of copying each manifest again.
    """
    if not plan.actions:
        return
    runner = runner or _run_checked
    runner(
        [
            rclone_bin,
            "copy",
            "--checksum",
            "--fast-list",
            "--transfers",
            "16",
            "--include",
            "manifest.json",
            plan.catalog_root,
            plan.remote_root,
        ]
    )


def query_database_upload_rows(
    *,
    database_url: str,
    colo: str,
    table_name: str = DEFAULT_TABLE_NAME,
    statuses: tuple[str, ...] = DEFAULT_UPLOAD_STATUSES,
    limit: int | None = None,
    psql_bin: str = "psql",
    runner: DbRunner | None = None,
) -> list[DatabaseSegmentRow]:
    return run_psql_copy_to_csv(
        build_script=lambda csv_path: build_upload_candidate_query_script(
            csv_path=csv_path,
            table_name=table_name,
            colo=colo,
            statuses=statuses,
            limit=limit,
        ),
        parse_csv=read_database_segment_rows,
        database_url=database_url,
        psql_bin=psql_bin,
        runner=runner,
        prefix="monte-db-upload-",
        script_name="select-upload.sql",
    )


def build_upload_candidate_query_script(
    *,
    csv_path: str | Path,
    table_name: str,
    colo: str,
    statuses: tuple[str, ...] = DEFAULT_UPLOAD_STATUSES,
    limit: int | None = None,
) -> str:
    """Select this colo's segments waiting for upload: only its own host has
    their files."""
    table = quote_table_name(table_name)
    limit_clause = f" LIMIT {limit}" if limit is not None else ""
    query = (
        f"SELECT {', '.join(SEGMENT_COLUMNS)} "
        f"FROM {table} "
        f"WHERE colo = {_sql_literal(colo_layout.require_colo(colo))} "
        f"AND status IN ({sql_in_list(statuses)}) "
        f"ORDER BY updated_at, segment_start_ns, object_key{limit_clause}"
    )
    return psql_copy_to_csv_script(query, csv_path)


def read_database_segment_rows(csv_path: str | Path) -> list[DatabaseSegmentRow]:
    rows: list[DatabaseSegmentRow] = []
    with Path(csv_path).open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            rows.append(
                DatabaseSegmentRow(
                    local_path=row["local_path"],
                    object_key=row["object_key"],
                    byte_size=int(row["byte_size"]),
                    sha256=row["sha256"],
                )
            )
    return rows


def update_segment_status(
    *,
    segments: list[tuple[str, str]],
    status: str,
    database_env: dict[str, str],
    table_name: str,
    psql_bin: str,
    runner: DbRunner,
) -> subprocess.CompletedProcess[str]:
    with tempfile.TemporaryDirectory(prefix="monte-db-status-") as tmp:
        script_path = Path(tmp) / "update-status.sql"
        script_path.write_text(
            build_status_update_script(
                segments=segments,
                status=status,
                table_name=table_name,
            ),
            encoding="utf-8",
        )
        return run_psql_file(
            runner, psql_bin=psql_bin, script_path=script_path, env=database_env
        )


def build_status_update_script(
    *,
    segments: list[tuple[str, str]],
    status: str,
    table_name: str,
) -> str:
    """Set the status of the rows that still have these object keys and SHA-256s."""
    table = quote_table_name(table_name)
    values = ", ".join(f"({_sql_literal(key)}, {_sql_literal(sha256)})" for key, sha256 in segments)
    timestamp_update = ""
    if status == "uploaded":
        timestamp_update = ",\n    uploaded_at = now()"
    elif status == "verified":
        timestamp_update = ",\n    verified_at = now()"
    return f"""UPDATE {table}
SET status = {_sql_literal(status)}{timestamp_update},
    updated_at = now()
WHERE (object_key, sha256) IN (VALUES {values});
"""


def build_fetch_partition_plan(
    *,
    market_data_root: str | Path,
    catalog_root: str | Path,
    store: ObjectStore,
    partition: str,
    refresh_manifest: bool = False,
    defer_segments_until_download: bool = False,
) -> FetchPlan:
    market_data_root = Path(market_data_root)
    catalog_root = Path(catalog_root)
    partition = _clean_partition(partition)
    manifest_path = resolve_contained_path(catalog_root, f"{partition}/manifest.json")
    actions: list[SyncAction] = []

    missing = not manifest_path.exists()
    if refresh_manifest or missing:
        actions.append(
            SyncAction(
                kind="download_manifest",
                local_path=str(manifest_path),
                remote_path=store.catalog_path(partition),
                partition=partition,
            )
        )
        # Only previews need segment estimates from a manifest being replaced.
        if missing or defer_segments_until_download:
            return FetchPlan(actions=tuple(actions), needs_remote_manifest=missing)

    manifest = _read_json(manifest_path)
    sidecar_dirs: list[str] = []
    for segment in manifest.get("segments", []):
        if not isinstance(segment, dict):
            continue
        relative_path = validate_relative_segment_path(str(segment["path"]))
        local_path = resolve_contained_path(market_data_root, relative_path)
        expected_hash = str(segment.get("sha256") or "")
        expected_size = segment.get("byte_size")
        if local_path.exists():
            size_matches = (
                not isinstance(expected_size, int)
                or local_path.stat().st_size == expected_size
            )
            if size_matches and (not expected_hash or file_sha256(local_path) == expected_hash):
                continue
        market_dir = segment_market_dir_relative(relative_path)
        sidecar_local_path = resolve_contained_path(
            market_data_root, f"{market_dir}/{LEGACY_MARKET_FILE}"
        )
        if market_dir not in sidecar_dirs and not sidecar_local_path.exists():
            # Older segments name their market only in their market
            # directory's sidecar; replay and the catalog need it beside them.
            sidecar_dirs.append(market_dir)
            actions.append(
                SyncAction(
                    kind="download_sidecar",
                    local_path=str(sidecar_local_path),
                    remote_path=store.data_path(market_dir),
                    partition=partition,
                    source_path=f"{market_dir}/{LEGACY_MARKET_FILE}",
                )
            )
        actions.append(
            SyncAction(
                kind="download_segment",
                local_path=str(local_path),
                remote_path=store.data_path(relative_path),
                byte_size=segment.get("byte_size"),
                sha256=expected_hash or None,
                partition=partition,
                source_path=relative_path,
            )
        )

    return FetchPlan(actions=tuple(actions), needs_remote_manifest=False)


def execute_fetch_plan(
    plan: FetchPlan,
    *,
    rclone_bin: str = "rclone",
    runner: Runner | None = None,
) -> list[subprocess.CompletedProcess[str]]:
    runner = runner or _run_checked
    results: list[subprocess.CompletedProcess[str]] = []
    # Segments under one root go in one rclone process, after the manifest
    # and sidecars; see `fetch_batch`.
    batches = segment_batches(plan.actions)
    batched = {id(action) for batch in batches for action in batch.actions}
    for action in plan.actions:
        if id(action) in batched:
            continue
        local_path = Path(action.local_path)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        if action.kind == "download_sidecar":
            # A market directory whose segments carry their definition has no
            # sidecar: copy it if present, without failing if not.
            results.append(
                runner(
                    [
                        rclone_bin,
                        "copy",
                        "--max-depth",
                        "1",
                        "--include",
                        f"/{LEGACY_MARKET_FILE}",
                        action.remote_path,
                        str(local_path.parent),
                    ]
                )
            )
            continue
        results.append(runner([rclone_bin, "copyto", action.remote_path, action.local_path]))
        if action.kind == "download_segment" and action.sha256:
            actual = file_sha256(local_path)
            if actual != action.sha256:
                raise ValueError(
                    f"downloaded checksum mismatch for {local_path}: "
                    f"expected {action.sha256}, got {actual}"
                )
    for batch in batches:
        results.append(download_segment_batch(batch, rclone_bin=rclone_bin, runner=runner))
    return results


def main(argv: list[str] | None = None) -> int:
    parser = _arg_parser()
    args = parser.parse_args(argv)
    store = ObjectStore.for_colo(args.remote, args.colo)
    if args.command == "upload":
        upload_state_path = None
        upload_state = None
        if not args.no_upload_state:
            upload_state_path = (
                Path(args.state_path)
                if args.state_path
                else Path(args.catalog_root) / "upload-state.json"
            )
            upload_state = UploadState.load(upload_state_path)
        plan = build_upload_plan(
            market_data_root=args.market_data_root,
            catalog_root=args.catalog_root,
            store=store,
            include_active=args.include_active,
            upload_state=upload_state,
            manifest_first=args.manifest_first,
            max_segment_uploads=args.max_segment_uploads,
        )
        if args.execute:
            execute_upload_plan(
                plan,
                rclone_bin=args.rclone_bin,
                upload_state=upload_state,
                upload_state_path=upload_state_path,
            )
            print(
                json.dumps(
                    {
                        "completed_actions": len(plan.actions),
                        "skipped_active_segments": plan.skipped_active_segments,
                        "skipped_uploaded_segments": plan.skipped_uploaded_segments,
                    },
                    indent=2,
                )
            )
        else:
            print(json.dumps(plan.to_dict(), indent=2))
        return 0

    if args.command == "upload-db":
        database_url = require_database_url(parser, args.database_url_env)
        rows = query_database_upload_rows(
            database_url=database_url,
            colo=args.colo,
            table_name=args.table_name,
            statuses=tuple(args.status),
            limit=args.max_segment_uploads,
            psql_bin=args.psql_bin,
        )
        plan = build_database_upload_plan(
            rows=rows,
            store=store,
            market_data_root=args.market_data_root,
            max_segment_uploads=args.max_segment_uploads,
            verify_local_sha256=args.verify_local_sha256,
        )
        if args.execute:
            execute_database_upload_plan(
                plan,
                database_url=database_url,
                table_name=args.table_name,
                psql_bin=args.psql_bin,
                rclone_bin=args.rclone_bin,
                batch_size=args.upload_batch_size,
                concurrency=args.upload_concurrency,
            )
            print(
                json.dumps(
                    {
                        "completed_actions": len(plan.actions),
                        "candidate_rows": len(rows),
                        "skipped_missing_files": plan.skipped_missing_files,
                        "skipped_size_mismatch": plan.skipped_size_mismatch,
                        "skipped_hash_mismatch": plan.skipped_hash_mismatch,
                    },
                    indent=2,
                )
            )
        else:
            print(json.dumps({"candidate_rows": len(rows), **plan.to_dict()}, indent=2))
        return 0

    if args.command == "upload-manifests":
        plan = build_manifest_upload_plan(
            catalog_root=args.catalog_root,
            store=store,
        )
        if args.execute:
            execute_manifest_upload_plan(plan, rclone_bin=args.rclone_bin)
            print(json.dumps({"checked_manifests": len(plan.actions)}, indent=2))
        else:
            print(json.dumps(plan.to_dict(), indent=2))
        return 0

    if args.command == "fetch-partition":
        plan = build_fetch_partition_plan(
            market_data_root=args.market_data_root,
            catalog_root=args.catalog_root,
            store=store,
            partition=args.partition,
            refresh_manifest=args.refresh_manifest,
            defer_segments_until_download=args.execute,
        )
        if args.execute:
            completed = 0
            if plan.needs_remote_manifest or args.refresh_manifest:
                execute_fetch_plan(plan, rclone_bin=args.rclone_bin)
                completed += len(plan.actions)
                plan = build_fetch_partition_plan(
                    market_data_root=args.market_data_root,
                    catalog_root=args.catalog_root,
                    store=store,
                    partition=args.partition,
                )
                if plan.needs_remote_manifest:
                    print(
                        "fetch-partition: missing manifest after download from "
                        f"{plan.actions[0].remote_path}",
                        file=sys.stderr,
                    )
                    return 1
            execute_fetch_plan(plan, rclone_bin=args.rclone_bin)
            completed += len(plan.actions)
            print(json.dumps({"completed_actions": completed}, indent=2))
        else:
            print(json.dumps(plan.to_dict(), indent=2))
        return 0

    parser.error("a command is required")
    return 2


def _arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="market-data-sync",
        description="Sync market-data segments and manifests to S3-compatible object storage.",
    )
    subparsers = parser.add_subparsers(dest="command")

    upload = subparsers.add_parser("upload", help="upload local closed segments and manifests")
    _add_common_storage_args(upload)
    upload.add_argument("--market-data-root", required=True)
    upload.add_argument("--catalog-root", required=True)
    upload.add_argument("--include-active", action="store_true")
    upload.add_argument(
        "--manifest-first",
        action="store_true",
        help="upload manifest files before segment files",
    )
    upload.add_argument(
        "--max-segment-uploads",
        type=int,
        help="limit segment uploads in this run; manifests are still uploaded",
    )
    upload.add_argument(
        "--state-path",
        help="upload state JSON path; defaults to CATALOG_ROOT/upload-state.json",
    )
    upload.add_argument(
        "--no-upload-state",
        action="store_true",
        help="disable segment upload-state filtering",
    )
    upload.add_argument("--execute", action="store_true")

    upload_db = subparsers.add_parser(
        "upload-db",
        help="upload segment files selected from the segment index",
    )
    _add_common_storage_args(upload_db)
    upload_db.add_argument("--market-data-root", required=True)
    upload_db.add_argument("--database-url-env", default=DEFAULT_DATABASE_URL_ENV)
    upload_db.add_argument("--table-name", default=DEFAULT_TABLE_NAME)
    upload_db.add_argument(
        "--status",
        action="append",
        default=list(DEFAULT_UPLOAD_STATUSES),
        help="candidate status to upload; may be repeated",
    )
    upload_db.add_argument(
        "--max-segment-uploads",
        type=int,
        help="limit segment uploads in this run",
    )
    upload_db.add_argument(
        "--verify-local-sha256",
        action="store_true",
        default=True,
        help="hash each local file before upload and skip mismatches (always enabled)",
    )
    upload_db.add_argument(
        "--upload-batch-size",
        type=int,
        default=DEFAULT_UPLOAD_BATCH_SIZE,
        help="files per status update",
    )
    upload_db.add_argument(
        "--upload-concurrency",
        type=int,
        default=DEFAULT_UPLOAD_CONCURRENCY,
        help="parallel rclone copies",
    )
    upload_db.add_argument("--psql-bin", default="psql")
    upload_db.add_argument("--execute", action="store_true")

    upload_manifests = subparsers.add_parser(
        "upload-manifests",
        help="upload new and changed manifests without uploading segment files",
    )
    _add_common_storage_args(upload_manifests)
    upload_manifests.add_argument("--catalog-root", required=True)
    upload_manifests.add_argument("--execute", action="store_true")

    fetch = subparsers.add_parser(
        "fetch-partition",
        help="fetch a catalog partition and its segment files",
    )
    _add_common_storage_args(fetch)
    fetch.add_argument("--market-data-root", required=True)
    fetch.add_argument("--catalog-root", required=True)
    fetch.add_argument("--partition", required=True, help="EXCHANGE/INSTRUMENT/CHANNEL/DATE")
    fetch.add_argument("--refresh-manifest", action="store_true")
    fetch.add_argument("--execute", action="store_true")
    return parser


def _add_common_storage_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--remote", required=True, help="rclone remote, e.g. hetzner:bucket")
    parser.add_argument(
        "--colo", required=True, help="the colo whose segments and manifests to read or write"
    )
    parser.add_argument("--rclone-bin", default="rclone")


def _manifest_bytes(payload: JsonObject) -> bytes:
    return f"{json.dumps(payload, indent=2, sort_keys=True)}\n".encode("utf-8")


def _clean_part(part: str) -> str:
    return str(part).strip("/")


def _clean_partition(partition: str) -> str:
    parts = [_clean_part(part) for part in partition.split("/") if _clean_part(part)]
    if len(parts) != 4:
        raise ValueError("partition must have shape EXCHANGE/INSTRUMENT/CHANNEL/DATE")
    return "/".join(parts)


if __name__ == "__main__":
    raise SystemExit(main())
