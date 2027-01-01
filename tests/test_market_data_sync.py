from __future__ import annotations

import contextlib
import hashlib
import io
import json
from pathlib import Path
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
import time
from typing import Callable
import unittest
from unittest.mock import patch

from monte.market_data.fetch_batch import segment_batches
from monte.market_data.sync import (
    DatabaseSegmentRow,
    ObjectStore,
    SyncAction,
    UploadPlan,
    UploadState,
    build_database_upload_plan,
    build_fetch_partition_plan,
    build_manifest_upload_plan,
    execute_manifest_upload_plan,
    build_status_update_script,
    build_upload_plan,
    build_upload_candidate_query_script,
    execute_database_upload_plan,
    execute_upload_plan,
    execute_fetch_plan,
    main,
    merge_manifest,
)
from tests.market_data_fixture import segment_entry, write_file, write_manifest


class MarketDataSyncTests(unittest.TestCase):
    def test_object_store_supports_bucket_scoped_rclone_remote(self) -> None:
        store = ObjectStore.for_colo("market-data-s3:", "fal")

        self.assertEqual(
            store.catalog_path("COINBASE/MONUSD/default/2026-06-30"),
            "market-data-s3:fal/catalog/v1/COINBASE/MONUSD/default/2026-06-30/manifest.json",
        )
        self.assertEqual(
            store.data_path("coinbase/events/MON-USD/2026/06/30/1_2.avro"),
            "market-data-s3:fal/market-data/v1/coinbase/events/MON-USD/2026/06/30/1_2.avro",
        )

    def test_upload_plan_filters_active_segments_and_rewrites_manifest(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            closed = write_file(
                market_data_root / "kuru" / "incremental" / "addr" / "2026" / "06" / "20" / "100_200.avro",
                b"closed",
            )
            active = write_file(
                market_data_root / "kuru" / "incremental" / "addr" / "2026" / "06" / "20" / "300.avro",
                b"active",
            )
            manifest = catalog_root / "KURU" / "MONUSDC" / "default" / "2026-06-20" / "manifest.json"
            write_manifest(
                manifest,
                [
                    segment_entry(market_data_root, closed, 100, 200, True),
                    segment_entry(market_data_root, active, 300, None, False),
                ],
            )

            plan = build_upload_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
            )

            self.assertEqual(plan.skipped_active_segments, 1)
            self.assertEqual([action.kind for action in plan.actions], ["upload_segment", "upload_manifest"])
            self.assertEqual(
                plan.actions[0].remote_path,
                "hetzner:team-bucket/fal/market-data/v1/kuru/incremental/addr/2026/06/20/100_200.avro",
            )
            payload = plan.manifest_payloads["KURU/MONUSDC/default/2026-06-20"]
            self.assertEqual(payload["segment_count"], 1)
            self.assertEqual(payload["active_segment_count"], 0)
            self.assertEqual(payload["segments"][0]["path"], plan.actions[0].source_path)

    def test_upload_plan_can_include_active_segments(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            active = write_file(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "20" / "300.avro",
                b"active",
            )
            manifest = catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json"
            write_manifest(
                manifest,
                [segment_entry(market_data_root, active, 300, None, False)],
            )

            plan = build_upload_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                include_active=True,
            )

            self.assertEqual(plan.skipped_active_segments, 0)
            self.assertEqual(plan.manifest_payloads["COINBASE/MONUSD/default/2026-06-20"]["active_segment_count"], 1)

    def test_upload_plan_skips_segments_already_recorded_in_state(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            closed = write_file(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "20" / "100_200.avro",
                b"closed",
            )
            manifest = catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json"
            write_manifest(
                manifest,
                [segment_entry(market_data_root, closed, 100, 200, True)],
            )
            state_path = root / "upload-state.json"
            state = UploadState()
            first_plan = build_upload_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                upload_state=state,
            )
            state.mark_uploaded(first_plan.actions[0], uploaded_at_ns=123)
            state.write(state_path)

            plan = build_upload_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                upload_state=UploadState.load(state_path),
            )

            self.assertEqual(plan.skipped_uploaded_segments, 1)
            self.assertEqual([action.kind for action in plan.actions], ["upload_manifest"])
            self.assertEqual(plan.manifest_payloads["COINBASE/MONUSD/default/2026-06-20"]["segment_count"], 1)

    def test_upload_plan_can_put_manifests_first_and_limit_segments(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            first = write_file(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "20" / "100_200.avro",
                b"first",
            )
            second = write_file(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "20" / "200_300.avro",
                b"second",
            )
            write_manifest(
                catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json",
                [
                    segment_entry(market_data_root, first, 100, 200, True),
                    segment_entry(market_data_root, second, 200, 300, True),
                ],
            )

            plan = build_upload_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                manifest_first=True,
                max_segment_uploads=1,
            )

            self.assertEqual([action.kind for action in plan.actions], ["upload_manifest", "upload_segment"])
            self.assertEqual(plan.actions[1].source_path, "coinbase/events/MON-USD/2026/06/20/100_200.avro")

    def test_upload_plan_reuploads_segment_when_state_hash_differs(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            closed = write_file(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "20" / "100_200.avro",
                b"closed",
            )
            manifest = catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json"
            write_manifest(
                manifest,
                [segment_entry(market_data_root, closed, 100, 200, True)],
            )
            state = UploadState()
            state.mark_uploaded(
                build_upload_plan(
                    market_data_root=market_data_root,
                    catalog_root=catalog_root,
                    store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                ).actions[0],
                uploaded_at_ns=123,
            )
            write_file(closed, b"changed")
            write_manifest(
                manifest,
                [segment_entry(market_data_root, closed, 100, 200, True)],
            )

            plan = build_upload_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                upload_state=state,
            )

            self.assertEqual(plan.skipped_uploaded_segments, 0)
            self.assertEqual(plan.actions[0].kind, "upload_segment")

    def test_execute_upload_plan_writes_upload_state_after_segment_success(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            state_path = root / "upload-state.json"
            closed = write_file(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "20" / "100_200.avro",
                b"closed",
            )
            write_manifest(
                catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json",
                [segment_entry(market_data_root, closed, 100, 200, True)],
            )
            state = UploadState()
            plan = build_upload_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                upload_state=state,
            )
            calls: list[list[str]] = []

            def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                calls.append(argv)
                return subprocess.CompletedProcess(argv, 0, "", "")

            execute_upload_plan(
                plan,
                runner=fake_runner,
                upload_state=state,
                upload_state_path=state_path,
            )

            self.assertEqual([call[1] for call in calls], ["copyto", "copyto"])
            reloaded = UploadState.load(state_path)
            self.assertTrue(reloaded.has_uploaded(plan.actions[0]))

    def test_execute_upload_plan_preserves_segment_state_after_later_failure(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            state_path = root / "upload-state.json"
            first = write_file(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "20" / "100_200.avro",
                b"first",
            )
            second = write_file(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "20" / "200_300.avro",
                b"second",
            )
            write_manifest(
                catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json",
                [
                    segment_entry(market_data_root, first, 100, 200, True),
                    segment_entry(market_data_root, second, 200, 300, True),
                ],
            )
            state = UploadState()
            plan = build_upload_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                upload_state=state,
            )
            calls = 0

            def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                nonlocal calls
                calls += 1
                if calls == 2:
                    raise subprocess.CalledProcessError(1, argv)
                return subprocess.CompletedProcess(argv, 0, "", "")

            with self.assertRaises(subprocess.CalledProcessError):
                execute_upload_plan(
                    plan,
                    runner=fake_runner,
                    upload_state=state,
                    upload_state_path=state_path,
                )

            reloaded = UploadState.load(state_path)
            self.assertTrue(reloaded.has_uploaded(plan.actions[0]))
            self.assertFalse(reloaded.has_uploaded(plan.actions[1]))

    def test_execute_upload_plan_batches_state_writes_and_flushes_remainder(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            state_path = root / "upload-state.json"
            segments = []
            for idx in range(5):
                seg = write_file(
                    market_data_root
                    / "coinbase"
                    / "events"
                    / "MON-USD"
                    / "2026"
                    / "06"
                    / "20"
                    / f"{idx * 100}_{(idx + 1) * 100}.avro",
                    f"seg-{idx}".encode("utf-8"),
                )
                segments.append(
                    segment_entry(market_data_root, seg, idx * 100, (idx + 1) * 100, True)
                )
            write_manifest(
                catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json",
                segments,
            )
            state = UploadState()
            plan = build_upload_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                upload_state=state,
            )

            write_counts: list[int] = []
            original_write = state.write

            def tracked_write(path: str | Path) -> None:
                write_counts.append(len(state.segments))
                original_write(path)

            state.write = tracked_write  # type: ignore[method-assign]

            execute_upload_plan(
                plan,
                runner=lambda argv: subprocess.CompletedProcess(argv, 0, "", ""),
                upload_state=state,
                upload_state_path=state_path,
                flush_interval=2,
            )

            # 5 segments with flush_interval=2 -> writes at 2, 4, and final remainder 5.
            self.assertEqual(write_counts, [2, 4, 5])
            reloaded = UploadState.load(state_path)
            for action in plan.actions:
                if action.kind == "upload_segment":
                    self.assertTrue(reloaded.has_uploaded(action))

    def test_execute_upload_plan_does_not_double_write_or_mask_primary_error(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            state_path = root / "upload-state.json"
            first = write_file(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "20" / "100_200.avro",
                b"first",
            )
            second = write_file(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "20" / "200_300.avro",
                b"second",
            )
            write_manifest(
                catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json",
                [
                    segment_entry(market_data_root, first, 100, 200, True),
                    segment_entry(market_data_root, second, 200, 300, True),
                ],
            )
            plan = build_upload_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
            )

            # 1) Periodic flush failure must not trigger a second write in finally:.
            state_fail_write = UploadState()
            write_calls = 0

            def failing_write(_path: str | Path) -> None:
                nonlocal write_calls
                write_calls += 1
                raise OSError("disk full")

            state_fail_write.write = failing_write  # type: ignore[method-assign]
            with self.assertRaisesRegex(OSError, "disk full"):
                execute_upload_plan(
                    plan,
                    runner=lambda argv: subprocess.CompletedProcess(argv, 0, "", ""),
                    upload_state=state_fail_write,
                    upload_state_path=state_path,
                    flush_interval=2,
                )
            self.assertEqual(write_calls, 1)

            # 2) Runner error must not be masked if finally: flush also raises OSError.
            state_mask = UploadState()
            state_mask.write = failing_write  # type: ignore[method-assign]
            calls = 0

            def failing_second(argv: list[str]) -> subprocess.CompletedProcess[str]:
                nonlocal calls
                calls += 1
                if calls == 2:
                    raise subprocess.CalledProcessError(1, argv)
                return subprocess.CompletedProcess(argv, 0, "", "")

            with self.assertLogs("monte.market_data.sync", level="WARNING") as logs:
                with self.assertRaises(subprocess.CalledProcessError):
                    execute_upload_plan(
                        plan,
                        runner=failing_second,
                        upload_state=state_mask,
                        upload_state_path=state_path,
                        flush_interval=64,
                    )
            self.assertTrue(any("disk full" in line for line in logs.output))
            self.assertEqual(write_calls, 2)

    def test_execute_upload_plan_validates_flush_interval_exact_multiple_and_noop_mark(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            state_path = root / "upload-state.json"
            segments = []
            for idx in range(4):
                seg = write_file(
                    market_data_root
                    / "coinbase"
                    / "events"
                    / "MON-USD"
                    / "2026"
                    / "06"
                    / "20"
                    / f"{idx * 100}_{(idx + 1) * 100}.avro",
                    f"seg-{idx}".encode("utf-8"),
                )
                segments.append(
                    segment_entry(market_data_root, seg, idx * 100, (idx + 1) * 100, True)
                )
            write_manifest(
                catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json",
                segments,
            )
            state = UploadState()
            plan = build_upload_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                upload_state=state,
            )

            with self.assertRaisesRegex(ValueError, "flush_interval must be >= 1"):
                execute_upload_plan(plan, flush_interval=0)

            # Exact multiple (4 segments, flush_interval=2) writes twice with no redundant finally write.
            write_counts: list[int] = []
            original_write = state.write

            def tracked_write(path: str | Path) -> None:
                write_counts.append(len(state.segments))
                original_write(path)

            state.write = tracked_write  # type: ignore[method-assign]
            execute_upload_plan(
                plan,
                runner=lambda argv: subprocess.CompletedProcess(argv, 0, "", ""),
                upload_state=state,
                upload_state_path=state_path,
                flush_interval=2,
            )
            self.assertEqual(write_counts, [2, 4])

            # Actions lacking byte_size/sha256 are no-ops for mark_uploaded and do not flush.
            noop_state = UploadState()
            noop_writes = 0

            def count_write(_path: str | Path) -> None:
                nonlocal noop_writes
                noop_writes += 1

            noop_state.write = count_write  # type: ignore[method-assign]
            noop_plan = UploadPlan(
                actions=(
                    SyncAction(
                        kind="upload_segment",
                        local_path=str(segments[0]["path"]),
                        remote_path="hetzner:team-bucket/fal/x.avro",
                        byte_size=None,
                        sha256=None,
                    ),
                ),
                manifest_payloads={},
                skipped_active_segments=0,
            )
            execute_upload_plan(
                noop_plan,
                runner=lambda argv: subprocess.CompletedProcess(argv, 0, "", ""),
                upload_state=noop_state,
                upload_state_path=state_path,
                flush_interval=1,
            )
            self.assertEqual(noop_writes, 0)

    def test_upload_state_write_cleans_up_temp_file_on_replace_failure(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Pointing path at an existing directory forces Path.replace() to fail.
            target_dir = root / "upload-state.json"
            target_dir.mkdir()
            state = UploadState()
            with self.assertRaises(OSError):
                state.write(target_dir)
            leftover = [p.name for p in root.iterdir() if p.name.endswith(".tmp")]
            self.assertEqual(leftover, [])

    def test_merged_manifests_compare_segments_of_one_stream(self) -> None:
        def manifest(*rows: tuple[str, int, int]) -> dict[str, object]:
            return {
                "instrument_id": "KURU1.MONUSDC",
                "generated_at": "now",
                "segments": [
                    {
                        "path": f"kuru/{stream}/0xabc/2026/06/28/{start}_{end}.avro",
                        "start_ns": start,
                        "end_ns": end,
                        "closed": True,
                    }
                    for stream, start, end in rows
                ],
            }

        remote = manifest(("incremental", 0, 15), ("incremental", 15, 30), ("snapshot", 0, 30))
        merged = merge_manifest(remote, manifest(("incremental", 0, 15), ("snapshot", 0, 30)))
        self.assertEqual(merged["segment_count"], 3)
        with self.assertRaisesRegex(ValueError, "incremental/0xabc/2026/06/28/15_30.avro"):
            merge_manifest(remote, manifest(("incremental", 20, 40)))

    def test_database_upload_plan_uses_object_keys_and_skips_bad_local_files(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            rel_good = "coinbase/events/MON-USD/2026/06/20/100_200.avro"
            rel_wrong_size = "coinbase/events/MON-USD/2026/06/20/200_300.avro"
            rel_missing = "coinbase/events/MON-USD/2026/06/20/300_400.avro"
            good = write_file(root / rel_good, b"closed")
            wrong_size = write_file(root / rel_wrong_size, b"bad")

            plan = build_database_upload_plan(
                rows=[
                    DatabaseSegmentRow(
                        local_path=str(good),
                        object_key=f"fal/market-data/v1/{rel_good}",
                        byte_size=6,
                        sha256=hashlib.sha256(b"closed").hexdigest(),
                    ),
                    DatabaseSegmentRow(
                        local_path=str(wrong_size),
                        object_key=f"fal/market-data/v1/{rel_wrong_size}",
                        byte_size=99,
                        sha256="unused",
                    ),
                    DatabaseSegmentRow(
                        local_path=str(root / rel_missing),
                        object_key=f"fal/market-data/v1/{rel_missing}",
                        byte_size=1,
                        sha256="unused",
                    ),
                ],
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                market_data_root=root,
            )

            self.assertEqual(len(plan.actions), 1)
            self.assertEqual(plan.skipped_size_mismatch, 1)
            self.assertEqual(plan.skipped_missing_files, 1)
            self.assertEqual(
                plan.actions[0].remote_path,
                f"hetzner:team-bucket/fal/market-data/v1/{rel_good}",
            )
            self.assertEqual(plan.actions[0].source_path, rel_good)

    def test_database_upload_plan_verifies_local_sha256_by_default(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            rel_good = "coinbase/events/MON-USD/2026/06/20/100_200.avro"
            rel_wrong_hash = "coinbase/events/MON-USD/2026/06/20/200_300.avro"
            good = write_file(root / rel_good, b"closed")
            wrong_hash = write_file(root / rel_wrong_hash, b"secret")

            plan = build_database_upload_plan(
                rows=[
                    DatabaseSegmentRow(
                        local_path=str(good),
                        object_key=f"fal/market-data/v1/{rel_good}",
                        byte_size=6,
                        sha256=hashlib.sha256(b"closed").hexdigest(),
                    ),
                    DatabaseSegmentRow(
                        local_path=str(wrong_hash),
                        object_key=f"fal/market-data/v1/{rel_wrong_hash}",
                        byte_size=6,
                        sha256=hashlib.sha256(b"closed").hexdigest(),
                    ),
                ],
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                market_data_root=root,
            )

            self.assertEqual(len(plan.actions), 1)
            self.assertEqual(plan.actions[0].local_path, str(good))
            self.assertEqual(plan.skipped_hash_mismatch, 1)

    def test_database_upload_plan_rejects_escaped_symlink_and_mismatched_key(self) -> None:
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            market_data_root = base / "market_data"
            market_data_root.mkdir()
            secrets = write_file(base / "secrets.env", b"PRIVATE_KEY=1")
            rel = "coinbase/events/MON-USD/2026/06/20/100_200.avro"
            good = write_file(market_data_root / rel, b"closed")
            symlink_rel = "coinbase/events/MON-USD/2026/06/20/200_300.avro"
            symlink_path = market_data_root / symlink_rel
            symlink_path.symlink_to(secrets)
            store = ObjectStore.for_colo("hetzner:team-bucket", "fal")

            # Outside market_data_root (e.g., secrets.env).
            with self.assertRaises(ValueError):
                build_database_upload_plan(
                    rows=[
                        DatabaseSegmentRow(
                            local_path=str(secrets),
                            object_key="fal/market-data/v1/anything/exfil.txt",
                            byte_size=len(b"PRIVATE_KEY=1"),
                            sha256=hashlib.sha256(b"PRIVATE_KEY=1").hexdigest(),
                        )
                    ],
                    store=store,
                    market_data_root=market_data_root,
                )

            # Symlink inside market_data_root pointing outside.
            with self.assertRaises(ValueError):
                build_database_upload_plan(
                    rows=[
                        DatabaseSegmentRow(
                            local_path=str(symlink_path),
                            object_key=f"fal/market-data/v1/{symlink_rel}",
                            byte_size=len(b"PRIVATE_KEY=1"),
                            sha256=hashlib.sha256(b"PRIVATE_KEY=1").hexdigest(),
                        )
                    ],
                    store=store,
                    market_data_root=market_data_root,
                )

            # Symlink inside market_data_root pointing to another file inside market_data_root.
            internal_link_rel = "coinbase/events/MON-USD/2026/06/20/300_400.avro"
            internal_link = market_data_root / internal_link_rel
            internal_link.symlink_to(good)
            with self.assertRaises(ValueError):
                build_database_upload_plan(
                    rows=[
                        DatabaseSegmentRow(
                            local_path=str(internal_link),
                            object_key=f"fal/market-data/v1/{rel}",
                            byte_size=6,
                            sha256=hashlib.sha256(b"closed").hexdigest(),
                        )
                    ],
                    store=store,
                    market_data_root=market_data_root,
                )

            # Valid local file under market_data_root, but attacker-chosen object_key.
            with self.assertRaises(ValueError):
                build_database_upload_plan(
                    rows=[
                        DatabaseSegmentRow(
                            local_path=str(good),
                            object_key="other-colo/anything/exfil.txt",
                            byte_size=6,
                            sha256=hashlib.sha256(b"closed").hexdigest(),
                        )
                    ],
                    store=store,
                    market_data_root=market_data_root,
                )

    def test_fetch_partition_plan_and_batches_reject_path_escape(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            manifest = (
                catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json"
            )
            store = ObjectStore.for_colo("hetzner:team-bucket", "fal")

            for malicious_path in (
                "/root/.ssh/x/../authorized_keys",
                "a/b/c/../../../../../../etc/cron.d/x",
                "coinbase/events/MON-USD/2026/06/20/../escape.avro",
            ):
                write_manifest(
                    manifest,
                    [
                        {
                            "path": malicious_path,
                            "source_stream": "events",
                            "closed": True,
                            "sha256": hashlib.sha256(b"pwn").hexdigest(),
                        }
                    ],
                )
                with self.assertRaises(ValueError):
                    build_fetch_partition_plan(
                        market_data_root=market_data_root,
                        catalog_root=catalog_root,
                        store=store,
                        partition="COINBASE/MONUSD/default/2026-06-20",
                    )

            with self.assertRaises(ValueError):
                segment_batches(
                    [
                        SyncAction(
                            kind="download_segment",
                            local_path=str(market_data_root / "../escape.avro"),
                            remote_path="hetzner:team-bucket/fal/market-data/v1/../escape.avro",
                            source_path="../escape.avro",
                        )
                    ]
                )

    def _database_upload_plan(self, root: Path, count: int):
        rows = []
        for index in range(count):
            rel = f"coinbase/events/MON-USD/2026/06/20/{index}.avro"
            local_path = write_file(root / rel, b"closed")
            rows.append(
                DatabaseSegmentRow(
                    local_path=str(local_path),
                    object_key=f"fal/market-data/v1/{rel}",
                    byte_size=6,
                    sha256=hashlib.sha256(b"closed").hexdigest(),
                )
            )
        return build_database_upload_plan(
            rows=rows,
            store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
            market_data_root=root,
        )

    def _status_updates(self, db_calls: list[list[str]]) -> list[tuple[str, int]]:
        """(status, row count) of each recorded status-update script."""
        updates = []
        for argv in db_calls:
            script = Path(argv[-1]).read_text(encoding="utf-8")
            status = script.split("SET status = '", 1)[1].split("'", 1)[0]
            updates.append((status, script.count("fal/market-data/v1/")))
        return updates

    def _recording_db_runner(self, db_calls: list[list[str]]):
        def runner(argv: list[str], *, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
            # The script lives in a temporary directory removed after the call.
            copy = Path(self._tmp) / f"update-{len(db_calls)}.sql"
            copy.write_text(Path(argv[-1]).read_text(encoding="utf-8"), encoding="utf-8")
            db_calls.append([*argv[:-1], str(copy)])
            return subprocess.CompletedProcess(argv, 0, "", "")

        return runner

    def test_execute_database_upload_plan_updates_status_once_per_batch(self) -> None:
        with TemporaryDirectory() as tmp:
            self._tmp = tmp
            plan = self._database_upload_plan(Path(tmp), 5)
            db_calls: list[list[str]] = []
            copied: list[str] = []

            def fake_copy_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                copied.append(argv[3])
                return subprocess.CompletedProcess(argv, 0, "", "")

            execute_database_upload_plan(
                plan,
                database_url="postgresql://user:pass@example.com/db",
                runner=fake_copy_runner,
                db_runner=self._recording_db_runner(db_calls),
                batch_size=2,
                concurrency=3,
            )

            self.assertEqual(sorted(copied), sorted(action.remote_path for action in plan.actions))
            self.assertEqual(
                self._status_updates(db_calls),
                [
                    ("uploading", 2),
                    ("uploaded", 2),
                    ("uploading", 2),
                    ("uploaded", 2),
                    ("uploading", 1),
                    ("uploaded", 1),
                ],
            )

    def test_execute_database_upload_plan_records_the_batch_before_a_failed_copy_stops_it(self) -> None:
        with TemporaryDirectory() as tmp:
            self._tmp = tmp
            plan = self._database_upload_plan(Path(tmp), 4)
            failing = plan.actions[1].remote_path
            db_calls: list[list[str]] = []
            copied: list[str] = []

            def fake_copy_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                if argv[3] == failing:
                    raise subprocess.CalledProcessError(1, argv)
                copied.append(argv[3])
                return subprocess.CompletedProcess(argv, 0, "", "")

            with self.assertRaises(subprocess.CalledProcessError):
                execute_database_upload_plan(
                    plan,
                    database_url="postgresql://user:pass@example.com/db",
                    runner=fake_copy_runner,
                    db_runner=self._recording_db_runner(db_calls),
                    batch_size=3,
                )

            # The rest of the failed batch is marked uploaded; the failed row
            # stays uploading for the next run, and the next batch never starts.
            self.assertEqual(len(copied), 2)
            self.assertNotIn(plan.actions[3].remote_path, copied)
            self.assertEqual(self._status_updates(db_calls), [("uploading", 3), ("uploaded", 2)])
            uploaded_script = Path(db_calls[1][-1]).read_text(encoding="utf-8")
            self.assertNotIn(plan.actions[1].object_key, uploaded_script)

    def test_execute_database_upload_plan_stops_a_copy_that_hangs(self) -> None:
        with TemporaryDirectory() as tmp:
            self._tmp = tmp
            plan = self._database_upload_plan(Path(tmp), 3)
            hanging = plan.actions[1].remote_path
            rclone = write_file(
                Path(tmp) / "rclone",
                f'#!/bin/sh\n[ "$3" = "{hanging}" ] && exec sleep 60\nexit 0\n'.encode(),
            )
            rclone.chmod(0o755)
            db_calls: list[list[str]] = []
            started = time.monotonic()
            with (
                patch("monte.market_data.sync.MIN_COPY_TIMEOUT_SECONDS", 2),
                contextlib.redirect_stderr(io.StringIO()) as errors,
                self.assertRaises(subprocess.TimeoutExpired),
            ):
                execute_database_upload_plan(
                    plan,
                    database_url="postgresql://user:pass@example.com/db",
                    rclone_bin=str(rclone),
                    db_runner=self._recording_db_runner(db_calls),
                )
            self.assertLess(time.monotonic() - started, 30)
            self.assertIn(plan.actions[1].object_key, errors.getvalue())
            self.assertEqual(self._status_updates(db_calls), [("uploading", 3), ("uploaded", 2)])

    def test_a_large_segment_gets_longer_to_copy(self) -> None:
        timeouts = []

        def fake_rclone(argv: list[str], timeout: float) -> subprocess.CompletedProcess[str]:
            timeouts.append(timeout)
            return subprocess.CompletedProcess(argv, 0, "", "")

        with patch("monte.market_data.sync._run_checked", fake_rclone):
            for byte_size in (None, 50_000_000, 1_000_000_000):
                action = SyncAction("upload_segment", "a.avro", "remote:a.avro", byte_size)
                execute_upload_plan(UploadPlan((action,), {}, skipped_active_segments=0))
        self.assertEqual(timeouts, [600, 600, 10_000])

    def test_execute_database_upload_plan_leaves_a_segment_replaced_meanwhile_pending(self) -> None:
        with (
            TemporaryDirectory() as tmp,
            contextlib.closing(sqlite3.connect(":memory:", check_same_thread=False)) as db,
        ):
            plan = self._database_upload_plan(Path(tmp), 2)
            same, replaced = plan.actions
            db.create_function("now", 0, lambda: "now")
            db.execute(
                "CREATE TABLE market_data_segments "
                "(object_key, sha256, status, uploaded_at, updated_at)"
            )
            db.executemany(
                "INSERT INTO market_data_segments (object_key, sha256) VALUES (?, ?)",
                [(action.object_key, action.sha256) for action in plan.actions],
            )

            def copy(argv: list[str]) -> subprocess.CompletedProcess[str]:
                if argv[3] == replaced.remote_path:
                    # Ingestion registers the replacement while the old file is copied.
                    db.execute(
                        "UPDATE market_data_segments SET sha256 = 'new', status = 'upload_pending' "
                        "WHERE object_key = ?",
                        [replaced.object_key],
                    )
                return subprocess.CompletedProcess(argv, 0, "", "")

            def psql(argv: list[str], *, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
                db.executescript(Path(argv[-1]).read_text(encoding="utf-8"))
                return subprocess.CompletedProcess(argv, 0, "", "")

            execute_database_upload_plan(
                plan,
                database_url="postgresql://user:pass@example.com/db",
                runner=copy,
                db_runner=psql,
                concurrency=1,
            )

            rows = db.execute("SELECT object_key, status, uploaded_at FROM market_data_segments")
            self.assertEqual(
                sorted(rows),
                [(same.object_key, "uploaded", "now"), (replaced.object_key, "upload_pending", None)],
            )

    def test_database_upload_sql_helpers(self) -> None:
        query = build_upload_candidate_query_script(
            csv_path="/tmp/segments.csv",
            table_name="analytics.market_data_segments",
            colo="tok",
            statuses=("upload_pending",),
            limit=10,
        )
        update = build_status_update_script(
            segments=[("fal/market-data/v1/a.avro", "aa"), ("fal/market-data/v1/o'b.avro", "bb")],
            status="uploaded",
            table_name="analytics.market_data_segments",
        )

        self.assertIn('FROM "analytics"."market_data_segments"', query)
        self.assertIn("status IN ('upload_pending')", query)
        # Only this colo's host has the files of its pending segments.
        self.assertIn("WHERE colo = 'tok' AND status", query)
        self.assertIn("LIMIT 10", query)
        self.assertEqual(query.count("\n"), 1)
        self.assertIn("uploaded_at = now()", update)
        self.assertIn(
            "(object_key, sha256) IN (VALUES ('fal/market-data/v1/a.avro', 'aa'), "
            "('fal/market-data/v1/o''b.avro', 'bb'))",
            update,
        )

    def test_manifest_upload_plan_only_uploads_manifests(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest = root / "catalog" / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json"
            write_manifest(manifest, [])

            plan = build_manifest_upload_plan(
                catalog_root=root / "catalog",
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
            )

            self.assertEqual(len(plan.actions), 1)
            self.assertEqual(plan.actions[0].kind, "upload_manifest")
            self.assertEqual(
                plan.actions[0].remote_path,
                "hetzner:team-bucket/fal/catalog/v1/COINBASE/MONUSD/default/2026-06-20/manifest.json",
            )

    def test_manifest_upload_copies_the_catalog_in_one_command(self) -> None:
        with TemporaryDirectory() as tmp:
            catalog = Path(tmp)
            store = ObjectStore.for_colo("hetzner:team-bucket", "fal")
            commands: list[list[str]] = []

            def upload() -> None:
                plan = build_manifest_upload_plan(catalog_root=catalog, store=store)
                execute_manifest_upload_plan(plan, runner=commands.append)

            upload()
            self.assertEqual(commands, [])

            for day in ("2026-06-20", "2026-06-21"):
                write_manifest(catalog / "COINBASE/MONUSD/default" / day / "manifest.json", [])
            upload()
            (command,) = commands
            self.assertEqual(command[:2], ["rclone", "copy"])
            self.assertEqual(command[-2:], [tmp, "hetzner:team-bucket/fal/catalog/v1"])
            # Only manifests, and only those whose contents differ.
            self.assertIn("--checksum", command)
            self.assertEqual(command[command.index("--include") + 1], "manifest.json")

    def test_fetch_partition_plan_uses_local_manifest_and_missing_segments(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            relative = "coinbase/events/MON-USD/2026/06/20/100_200.avro"
            manifest = catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json"
            write_manifest(
                manifest,
                [
                    {
                        "path": relative,
                        "source_stream": "events",
                        "start_ns": 100,
                        "end_ns": 200,
                        "closed": True,
                        "byte_size": 6,
                        "sha256": hashlib.sha256(b"closed").hexdigest(),
                    }
                ],
            )

            plan = build_fetch_partition_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                partition="COINBASE/MONUSD/default/2026-06-20",
            )

            self.assertFalse(plan.needs_remote_manifest)
            # The market directory's sidecar first: older segments name their
            # market only there.
            self.assertEqual(
                [action.kind for action in plan.actions], ["download_sidecar", "download_segment"]
            )
            self.assertEqual(
                plan.actions[0].remote_path,
                "hetzner:team-bucket/fal/market-data/v1/coinbase/events/MON-USD",
            )
            self.assertEqual(
                plan.actions[0].local_path,
                str(market_data_root / "coinbase/events/MON-USD/legacy-market.json"),
            )
            self.assertEqual(
                plan.actions[1].remote_path,
                f"hetzner:team-bucket/fal/market-data/v1/{relative}",
            )

            # A sidecar already here is not fetched again.
            write_file(market_data_root / "coinbase/events/MON-USD/legacy-market.json", b"{}")
            plan = build_fetch_partition_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                partition="COINBASE/MONUSD/default/2026-06-20",
            )
            self.assertEqual([action.kind for action in plan.actions], ["download_segment"])

            write_file(market_data_root / relative, b"closed")
            plan = build_fetch_partition_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                partition="COINBASE/MONUSD/default/2026-06-20",
            )
            self.assertEqual(plan.actions, ())

    def test_fetch_partition_plan_short_circuits_on_byte_size_mismatch(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            relative = "coinbase/events/MON-USD/2026/06/20/100_200.avro"
            manifest = catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json"
            write_file(market_data_root / "coinbase/events/MON-USD/legacy-market.json", b"{}")
            write_file(market_data_root / relative, b"short")
            write_manifest(
                manifest,
                [
                    {
                        "path": relative,
                        "source_stream": "events",
                        "start_ns": 100,
                        "end_ns": 200,
                        "closed": True,
                        "byte_size": 10,
                        "sha256": hashlib.sha256(b"ten-bytes!").hexdigest(),
                    }
                ],
            )

            with patch("monte.market_data.sync.file_sha256") as mock_sha256:
                plan = build_fetch_partition_plan(
                    market_data_root=market_data_root,
                    catalog_root=catalog_root,
                    store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                    partition="COINBASE/MONUSD/default/2026-06-20",
                )
            self.assertEqual([action.kind for action in plan.actions], ["download_segment"])
            mock_sha256.assert_not_called()

            # Missing byte_size still falls through to file_sha256.
            write_manifest(
                manifest,
                [
                    {
                        "path": relative,
                        "source_stream": "events",
                        "start_ns": 100,
                        "end_ns": 200,
                        "closed": True,
                        "sha256": hashlib.sha256(b"short").hexdigest(),
                    }
                ],
            )
            with patch(
                "monte.market_data.sync.file_sha256",
                return_value=hashlib.sha256(b"short").hexdigest(),
            ) as mock_sha256:
                plan = build_fetch_partition_plan(
                    market_data_root=market_data_root,
                    catalog_root=catalog_root,
                    store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                    partition="COINBASE/MONUSD/default/2026-06-20",
                )
            self.assertEqual(plan.actions, ())
            mock_sha256.assert_called_once()

    def test_fetch_partition_without_local_manifest_only_fetches_manifest(self) -> None:
        with TemporaryDirectory() as tmp:
            plan = build_fetch_partition_plan(
                market_data_root=Path(tmp) / "market_data",
                catalog_root=Path(tmp) / "catalog",
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                partition="KURU/MONUSDC/default/2026-06-20",
            )

            self.assertTrue(plan.needs_remote_manifest)
            self.assertEqual(len(plan.actions), 1)
            self.assertEqual(plan.actions[0].kind, "download_manifest")
            self.assertEqual(
                plan.actions[0].remote_path,
                "hetzner:team-bucket/fal/catalog/v1/KURU/MONUSDC/default/2026-06-20/manifest.json",
            )

    def test_fetch_partition_cli_fails_when_copy_writes_no_manifest(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            partition = "COINBASE/MONUSD/default/2026-06-20"
            remote = "offline:bucket"
            remote_manifest = ObjectStore.for_colo(remote, "fal").catalog_path(partition)
            catalog = root / "catalog"
            output = io.StringIO()
            errors = io.StringIO()

            with (
                patch(
                    "monte.market_data.sync._run_checked",
                    return_value=subprocess.CompletedProcess([], 0),
                ) as copy,
                contextlib.redirect_stdout(output),
                contextlib.redirect_stderr(errors),
            ):
                rc = main([
                    "fetch-partition", "--remote", remote, "--colo", "fal",
                    "--market-data-root", str(root / "market_data"), "--catalog-root", str(catalog),
                    "--partition", partition, "--execute",
                ])

            self.assertNotEqual(rc, 0, output.getvalue())
            self.assertEqual(output.getvalue(), "")
            self.assertIn("missing manifest", errors.getvalue())
            self.assertIn(remote_manifest, errors.getvalue())
            copy.assert_called_once_with([
                "rclone", "copyto", remote_manifest, str(catalog / partition / "manifest.json"),
            ])

    def test_fetch_partition_cli_fetches_the_segments_of_the_manifest_it_downloads(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            remote_manifest = root / "remote" / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json"
            first, second, third = (
                f"coinbase/events/MON-USD/2026/06/20/{start}_{start + 100}.avro"
                for start in (100, 200, 300)
            )

            def publish(relatives: list[str]) -> None:
                write_manifest(
                    remote_manifest,
                    [
                        {"path": relative, "source_stream": "events", "closed": True,
                         "sha256": hashlib.sha256(relative.encode()).hexdigest()}
                        for relative in relatives
                    ],
                )

            def fake_rclone(argv: list[str]) -> subprocess.CompletedProcess[str]:
                if argv[1] == "copyto" and argv[2].endswith("manifest.json"):
                    write_file(Path(argv[-1]), remote_manifest.read_bytes())
                    return subprocess.CompletedProcess(argv, 0, "", "")
                if argv[1] == "copyto":
                    targets = [Path(argv[-1])]
                else:
                    names = Path(argv[argv.index("--files-from-raw") + 1]).read_text().split()
                    targets = [Path(argv[-1]) / name for name in names]
                for target in targets:
                    write_file(target, str(target.relative_to(root / "market_data")).encode())
                return subprocess.CompletedProcess(argv, 0, "", "")

            def fetch(*extra: str) -> int:
                output = io.StringIO()
                with patch("monte.market_data.sync._run_checked", fake_rclone), contextlib.redirect_stdout(output):
                    main([
                        "fetch-partition", "--remote", "hetzner:team-bucket", "--colo", "fal",
                        "--market-data-root", str(root / "market_data"), "--catalog-root", str(root / "catalog"),
                        "--partition", "COINBASE/MONUSD/default/2026-06-20", "--execute", *extra,
                    ])
                return json.loads(output.getvalue())["completed_actions"]

            write_file(root / "market_data/coinbase/events/MON-USD/legacy-market.json", b"{}")
            # A fresh host has no manifest yet: one run fetches it and its segments.
            publish([first])
            self.assertEqual(fetch(), 2)
            self.assertTrue((root / "market_data" / first).exists())
            # A refresh fetches both new segments in one batch.
            publish([first, second, third])
            self.assertEqual(fetch("--refresh-manifest"), 3)
            self.assertTrue((root / "market_data" / second).exists())
            self.assertTrue((root / "market_data" / third).exists())

            # A refresh can replace a broken cache without reading it first.
            cached = root / "catalog" / remote_manifest.relative_to(root / "remote")
            cached.write_text("{")
            self.assertEqual(fetch("--refresh-manifest"), 1)
            self.assertEqual(cached.read_bytes(), remote_manifest.read_bytes())
            self.assertEqual(fetch(), 0)

    def test_execute_fetch_plan_verifies_checksum(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            relative = "coinbase/events/MON-USD/2026/06/20/100_200.avro"
            manifest = catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json"
            write_manifest(
                manifest,
                [
                    {
                        "path": relative,
                        "source_stream": "events",
                        "start_ns": 100,
                        "end_ns": 200,
                        "closed": True,
                        "byte_size": 6,
                        "sha256": hashlib.sha256(b"closed").hexdigest(),
                    }
                ],
            )
            plan = build_fetch_partition_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                partition="COINBASE/MONUSD/default/2026-06-20",
            )

            calls: list[list[str]] = []

            def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                calls.append(argv)
                if argv[1] == "copyto":
                    Path(argv[3]).write_bytes(b"closed")
                return subprocess.CompletedProcess(argv, 0, "", "")

            results = execute_fetch_plan(plan, runner=fake_runner)

            self.assertEqual(len(results), 2)
            # The sidecar is copied if the bucket has one, without failing if
            # the segments carry their definition instead.
            self.assertEqual(
                calls[0],
                [
                    "rclone",
                    "copy",
                    "--max-depth",
                    "1",
                    "--include",
                    "/legacy-market.json",
                    "hetzner:team-bucket/fal/market-data/v1/coinbase/events/MON-USD",
                    str(market_data_root / "coinbase/events/MON-USD"),
                ],
            )

    def test_execute_fetch_plan_fetches_a_days_segments_in_one_rclone_copy(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            relatives = [
                f"coinbase/events/MON-USD/2026/06/20/{start}_{start + 100}.avro"
                for start in (100, 200, 300)
            ]
            write_manifest(
                catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json",
                [
                    {
                        "path": relative,
                        "source_stream": "events",
                        "closed": True,
                        "sha256": hashlib.sha256(relative.encode()).hexdigest(),
                    }
                    for relative in relatives
                ],
            )
            # The sidecar is already here, so the plan is only segments.
            write_file(market_data_root / "coinbase/events/MON-USD/legacy-market.json", b"{}")
            plan = build_fetch_partition_plan(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                store=ObjectStore.for_colo("hetzner:team-bucket", "fal"),
                partition="COINBASE/MONUSD/default/2026-06-20",
            )
            calls: list[list[str]] = []
            listed: list[str] = []

            def fake_rclone(corrupt: str | None) -> Callable[[list[str]], subprocess.CompletedProcess[str]]:
                def run(argv: list[str]) -> subprocess.CompletedProcess[str]:
                    calls.append(argv)
                    names = Path(argv[argv.index("--files-from-raw") + 1]).read_text().split()
                    listed.extend(names)
                    for name in names:
                        target = Path(argv[-1]) / name
                        target.parent.mkdir(parents=True, exist_ok=True)
                        target.write_bytes(b"bad" if name == corrupt else name.encode())
                    return subprocess.CompletedProcess(argv, 0, "", "")

                return run

            execute_fetch_plan(plan, runner=fake_rclone(None))

            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0][:2], ["rclone", "copy"])
            self.assertIn("--no-traverse", calls[0])
            self.assertEqual(
                calls[0][-2:],
                ["hetzner:team-bucket/fal/market-data/v1", str(market_data_root)],
            )
            self.assertEqual(listed, relatives)
            for relative in relatives:
                self.assertTrue((market_data_root / relative).exists())

            # Each segment is still checked against its manifest hash.
            for relative in relatives:
                (market_data_root / relative).unlink()
            with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                execute_fetch_plan(plan, runner=fake_rclone(relatives[1]))

    def test_cli_upload_dry_run_outputs_actions(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            closed = write_file(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "20" / "100_200.avro",
                b"closed",
            )
            write_manifest(
                catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json",
                [segment_entry(market_data_root, closed, 100, 200, True)],
            )

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = main(
                    [
                        "upload",
                        "--market-data-root",
                        str(market_data_root),
                        "--catalog-root",
                        str(catalog_root),
                        "--remote",
                        "hetzner:team-bucket",
                        "--colo",
                        "tok",
                    ]
                )

            self.assertEqual(rc, 0)
            payload = json.loads(stdout.getvalue())
            self.assertEqual(payload["skipped_active_segments"], 0)
            self.assertEqual(payload["actions"][0]["kind"], "upload_segment")
            self.assertEqual(payload["actions"][1]["kind"], "upload_manifest")
            self.assertTrue(payload["actions"][0]["remote_path"].startswith("hetzner:team-bucket/tok/market-data/v1/"))
            self.assertTrue(payload["actions"][1]["remote_path"].startswith("hetzner:team-bucket/tok/catalog/v1/"))


if __name__ == "__main__":
    unittest.main()
