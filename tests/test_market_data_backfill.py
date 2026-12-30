from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from tests.fixtures.market_data.external import generate_synthetic as avro
from monte.market_data.backfill import (
    BackfillRequest,
    RpcClient,
    build_backfill_plan,
    execute_backfill_plan,
    main,
    promote_closed_segments,
)


class MarketDataBackfillTests(unittest.TestCase):
    def test_requires_explicit_warmup_source(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="kuru",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("."),
                end_block=20,
            )

            with self.assertRaisesRegex(ValueError, "seed-checkpoint or --replay-start-block"):
                build_backfill_plan(request)

    def test_remote_upload_requires_colo(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="tardis",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("."),
                catalog_root=root / "catalog",
                remote="remote:bucket",
            )

            with self.assertRaisesRegex(ValueError, "colo is required"):
                request.validate()

    def test_plan_without_end_block_stops_at_the_finalized_head(self) -> None:
        class FakeRpc(RpcClient):
            """One block per second; latest is 90, finalized is 80."""

            def __init__(self) -> None:
                super().__init__("http://unused")

            def call(self, method: str, params: list[object]) -> object:
                assert method == "eth_getBlockByNumber", method
                tag = params[0]
                block = 80 if tag == "finalized" else int(str(tag), 16)
                assert block <= 90, block
                return {"number": hex(block), "timestamp": hex(block)}

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="kuru",
                write_start_ns=10 * 1_000_000_000,
                write_end_ns=85 * 1_000_000_000,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("/repo"),
                replay_start_block=10,
                skip_catalog=True,
            )

            plan = build_backfill_plan(request, rpc=FakeRpc())

            self.assertEqual(plan.end_block, 80)
            self.assertNotIn("CONFIRMATIONS", plan.writer_env)

    def test_kuru_plan_uses_shared_backfill_shape_with_exchange_env(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="kuru",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("/repo"),
                binary_dir=Path("/repo/target/release"),
                replay_start_block=10,
                end_block=20,
                avro_codec="null",
                segment_seconds=900,
                skip_catalog=True,
            )

            plan = build_backfill_plan(request)

            self.assertEqual(
                plan.writer_command,
                ("/repo/target/release/recorder", "kuru"),
            )
            self.assertEqual(
                plan.finalize_command,
                (
                    "/repo/target/release/finalize_market_data_files",
                    "--root",
                    str(plan.staging_market_data_root),
                    "--apply",
                ),
            )
            self.assertEqual(plan.writer_env["MARKET_DATA_ROOT"], str(plan.staging_market_data_root))
            # The recorder resolves the markets the caller's recorded
            # instruments file lists, and reads no checked-in config.
            self.assertNotIn("KURU_MARKET_DATA_CONFIG", plan.writer_env)
            self.assertNotIn("MARKET_DATA_CONFIG", plan.writer_env)
            self.assertNotIn("MARKET_DATA_RECORDED_INSTRUMENTS", plan.writer_env)
            self.assertNotIn("config_path", plan.to_dict())
            self.assertEqual(plan.writer_env["START_BLOCK"], "10")
            self.assertEqual(plan.writer_env["END_BLOCK"], "20")
            self.assertNotIn("FOLLOW", plan.writer_env)
            self.assertEqual(plan.writer_env["AVRO_CODEC"], "null")
            self.assertEqual(plan.writer_env["SEGMENT_SECONDS"], "900")

    def test_onchain_plans_run_their_recorder_without_a_config(self) -> None:
        for exchange in ["kuru"]:
            with self.subTest(exchange=exchange), TemporaryDirectory() as tmp:
                root = Path(tmp)
                request = BackfillRequest(
                    exchange=exchange,
                    write_start_ns=100,
                    write_end_ns=200,
                    market_data_root=root / "market_data",
                    staging_root=root / "staging",
                    repo_root=Path("/repo"),
                    replay_start_block=10,
                    end_block=20,
                    skip_catalog=True,
                )

                plan = build_backfill_plan(request)

                self.assertEqual(
                    plan.writer_command,
                    (
                        "cargo",
                        "run",
                        "--release",
                        "-q",
                        "-p",
                        "monte-market-data-recorder",
                        "--bin",
                        "recorder",
                        "--",
                        exchange,
                    ),
                )
                # The recorder resolves the markets the caller's recorded
                # instruments file lists, and reads no checked-in config.
                self.assertNotIn(f"{exchange.upper()}_MARKET_DATA_CONFIG", plan.writer_env)
                self.assertNotIn("MARKET_DATA_CONFIG", plan.writer_env)
                self.assertNotIn("FOLLOW", plan.writer_env)

    def test_databento_plan_uses_timestamp_only_backfill(self) -> None:
        cases = (
            ("db", "EQUS.MINI"),
            ("xnas", "XNAS.ITCH"),
            ("arcx", "ARCX.PILLAR"),
            ("bats", "BATS.PITCH"),
            ("xnys", "XNYS.PILLAR"),
            ("iexg", "IEXG.TOPS"),
            ("edgx", "EDGX.PITCH"),
        )
        for exchange, dataset in cases:
            with self.subTest(exchange=exchange, dataset=dataset):
                with TemporaryDirectory() as tmp, patch.dict(
                    os.environ, {"DATABENTO_DATASET": dataset}
                ):
                    root = Path(tmp)
                    request = BackfillRequest(
                        exchange=exchange,
                        write_start_ns=100,
                        write_end_ns=200,
                        market_data_root=root / "market_data",
                        staging_root=root / "staging",
                        repo_root=Path("/repo"),
                        binary_dir=Path("/repo/target/release"),
                        avro_codec="null",
                        segment_seconds=900,
                        skip_catalog=True,
                    )

                    plan = build_backfill_plan(request)

                    self.assertEqual(
                        plan.writer_command,
                        ("/repo/target/release/databento_backfill",),
                    )
                    self.assertIsNone(plan.replay_start_block)
                    self.assertIsNone(plan.end_block)
                    # The backfill resolves its own markets: no market config.
                    self.assertNotIn("DATABENTO_MARKET_DATA_CONFIG", plan.writer_env)
                    self.assertNotIn("MARKET_DATA_CONFIG", plan.writer_env)
                    self.assertEqual(plan.writer_env["WRITE_START_NS"], "100")
                    self.assertEqual(plan.writer_env["WRITE_END_NS"], "200")
                    self.assertEqual(plan.writer_env["AVRO_CODEC"], "null")
                    self.assertEqual(plan.writer_env["SEGMENT_SECONDS"], "900")
                    self.assertNotIn("CHECKPOINT_PATH", plan.writer_env)
                    self.assertNotIn("START_BLOCK", plan.writer_env)
                    self.assertNotIn("END_BLOCK", plan.writer_env)
                    # The raw symbols to backfill come from the caller's recorded
                    # instruments file, which execution passes through unchanged.
                    self.assertNotIn("MARKET_DATA_RECORDED_INSTRUMENTS", plan.writer_env)
                    self.assertTrue(plan.definition.writer_finalizes_segments)

    def test_pyth_plan_uses_timestamp_only_backfill(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="pyth",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("/repo"),
                binary_dir=Path("/repo/target/release"),
                avro_codec="null",
                segment_seconds=900,
                skip_catalog=True,
            )

            plan = build_backfill_plan(request)

            self.assertEqual(plan.writer_command, ("/repo/target/release/pyth_backfill",))
            self.assertIsNone(plan.replay_start_block)
            self.assertIsNone(plan.end_block)
            self.assertEqual(plan.writer_env["WRITE_START_NS"], "100")
            self.assertEqual(plan.writer_env["WRITE_END_NS"], "200")
            self.assertEqual(plan.writer_env["SEGMENT_SECONDS"], "900")
            self.assertNotIn("CHECKPOINT_PATH", plan.writer_env)
            # The writer stages, so it reads the recorded channel from the
            # archive the run will be promoted into.
            self.assertEqual(plan.writer_env["MARKET_DATA_ROOT"], str(plan.staging_market_data_root))
            self.assertEqual(plan.writer_env["PYTH_PRO_ARCHIVE_ROOT"], str(root / "market_data"))
            # The key stays in the caller's environment, never in the plan.
            self.assertNotIn("PYTH_PRO_API_KEY", plan.writer_env)
            self.assertTrue(plan.definition.writer_finalizes_segments)

    def test_databento_execute_skips_generic_finalizer(self) -> None:
        cases = (
            ("db", "EQUS.MINI", "equsm"),
            ("xnas", "XNAS.ITCH", "dbmbp10"),
            ("arcx", "ARCX.PILLAR", "dbmbp10"),
            ("bats", "BATS.PITCH", "dbmbp10"),
            ("xnys", "XNYS.PILLAR", "dbmbp10"),
            ("iexg", "IEXG.TOPS", "dbmbp1"),
            ("edgx", "EDGX.PITCH", "dbmbp10"),
        )
        for exchange, dataset, namespace_dir in cases:
            with self.subTest(exchange=exchange, dataset=dataset):
                with TemporaryDirectory() as tmp, patch.dict(
                    os.environ, {"DATABENTO_DATASET": dataset}
                ):
                    root = Path(tmp)
                    request = BackfillRequest(
                        exchange=exchange,
                        write_start_ns=100,
                        write_end_ns=200,
                        market_data_root=root / "market_data",
                        staging_root=root / "staging",
                        repo_root=Path("/repo"),
                        binary_dir=Path("/repo/target/release"),
                        skip_catalog=True,
                    )
                    plan = build_backfill_plan(request)
                    calls: list[tuple[str, ...]] = []

                    def fake_runner(
                        argv: list[str],
                        *,
                        _plan=plan,
                        _exchange=exchange,
                        _ns=namespace_dir,
                        _calls=calls,
                    ) -> subprocess.CompletedProcess[str]:
                        _calls.append(tuple(argv))
                        if any(Path(arg).name == "databento_backfill" for arg in argv):
                            path = (
                                _plan.staging_market_data_root
                                / _exchange
                                / _ns
                                / "events"
                                / "SPY"
                                / "2026"
                                / "09"
                                / "18"
                                / "100_150.avro"
                            )
                            path.parent.mkdir(parents=True, exist_ok=True)
                            path.write_bytes(b"closed")
                        return subprocess.CompletedProcess(argv, 0, "", "")

                    result = execute_backfill_plan(plan, runner=fake_runner)

                    target = (
                        root
                        / "market_data"
                        / exchange
                        / namespace_dir
                        / "events"
                        / "SPY"
                        / "2026"
                        / "09"
                        / "18"
                        / "100_150.avro"
                    )
                    self.assertEqual(target.read_bytes(), b"closed")
                    self.assertIsNone(result.finalizer)
                    self.assertNotIn(plan.finalize_command, calls)

    def test_databento_rejects_block_options(self) -> None:
        for exchange, dataset in (
            ("db", "EQUS.MINI"),
            ("xnas", "XNAS.ITCH"),
            ("arcx", "ARCX.PILLAR"),
            ("bats", "BATS.PITCH"),
            ("xnys", "XNYS.PILLAR"),
            ("iexg", "IEXG.TOPS"),
            ("edgx", "EDGX.PITCH"),
        ):
            with self.subTest(exchange=exchange):
                with TemporaryDirectory() as tmp, patch.dict(
                    os.environ, {"DATABENTO_DATASET": dataset}
                ):
                    root = Path(tmp)
                    request = BackfillRequest(
                        exchange=exchange,
                        write_start_ns=100,
                        write_end_ns=200,
                        market_data_root=root / "market_data",
                        staging_root=root / "staging",
                        repo_root=Path("/repo"),
                        replay_start_block=10,
                        skip_catalog=True,
                    )

                    with self.assertRaisesRegex(ValueError, "timestamp-based"):
                        build_backfill_plan(request)

    def test_databento_rejects_mismatched_exchange_and_dataset(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for exchange, env in (
                ("db", {"DATABENTO_DATASET": "XNAS.ITCH"}),
                ("xnas", {}),
                ("arcx", {"DATABENTO_DATASET": "BATS.PITCH"}),
                ("bats", {"DATABENTO_DATASET": "ARCX.PILLAR"}),
                ("xnys", {"DATABENTO_DATASET": "ARCX.PILLAR"}),
                ("iexg", {"DATABENTO_DATASET": "EQUS.MINI"}),
                ("edgx", {"DATABENTO_DATASET": "BATS.PITCH"}),
            ):
                with self.subTest(exchange=exchange, env=env):
                    cleaned = {
                        k: v
                        for k, v in os.environ.items()
                        if k not in ("DATABENTO_DATASET", "MARKET_DATA_DATASET")
                    }
                    cleaned.update(env)
                    with patch.dict(os.environ, cleaned, clear=True):
                        request = BackfillRequest(
                            exchange=exchange,
                            write_start_ns=100,
                            write_end_ns=200,
                            market_data_root=root / "market_data",
                            staging_root=root / "staging",
                            repo_root=Path("/repo"),
                            skip_catalog=True,
                        )
                        with self.assertRaisesRegex(ValueError, "expects DATABENTO_DATASET"):
                            build_backfill_plan(request)

    def test_phoenix_writer_checks_staging_even_when_promotion_is_deferred(self) -> None:
        for deferred in (False, True):
            request = BackfillRequest(
                exchange="phoenix",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=Path("market_data"),
                staging_root=Path("staging"),
                repo_root=Path("."),
                skip_promote=deferred,
            )
            self.assertEqual(build_backfill_plan(request).writer_env["PHOENIX_BACKFILL_STAGING"], "1")

    def test_phoenix_promotion_checks_other_windows_before_publishing(self) -> None:
        with TemporaryDirectory() as tmp:
            archive = Path(tmp) / "archive"
            partition = Path("phoenix/events/SOLUSDCP/2026/12/22")

            def promote(run: str, *segments: str) -> None:
                staging = Path(tmp) / run
                (staging / partition).mkdir(parents=True, exist_ok=True)
                for name in segments:
                    (staging / partition / name).write_bytes(b"closed")
                promote_closed_segments(
                    staging_market_data_root=staging, target_market_data_root=archive, exchange_subdir="phoenix"
                )

            promote("first", "100_200.avro")
            promote("first", "100_200.avro")
            with self.assertRaisesRegex(FileExistsError, "overlapping"):
                promote("second", "000_100.avro", "150_200.avro")
            self.assertFalse((archive / partition / "000_100.avro").exists())
            promote("third", "200_300.avro")

    def test_a_failed_promotion_leaves_no_partial_segment(self) -> None:
        def copy_then_fail(source: Path, target: Path) -> None:
            Path(target).write_bytes(Path(source).read_bytes()[:3])
            raise OSError("No space left on device")

        with TemporaryDirectory() as tmp:
            staging, archive = Path(tmp) / "staging", Path(tmp) / "archive"
            segment = "db/equsm/events/SPY/2026/09/18/100_200.avro"
            (staging / segment).parent.mkdir(parents=True)
            (staging / segment).write_bytes(b"closed")

            def promote() -> None:
                promote_closed_segments(
                    staging_market_data_root=staging,
                    target_market_data_root=archive,
                    exchange_subdir="db",
                )

            with patch("monte.market_data.backfill.shutil.copy2", copy_then_fail):
                with self.assertRaisesRegex(OSError, "No space left"):
                    promote()
            self.assertEqual(list(archive.rglob("*.avro")), [])

            promote()
            self.assertEqual((archive / segment).read_bytes(), b"closed")
            self.assertEqual(len([path for path in archive.rglob("*") if path.is_file()]), 1)

    def test_failed_overlapping_promotion_cannot_truncate_completed_copy(self) -> None:
        with TemporaryDirectory() as tmp:
            staging, archive = Path(tmp) / "staging", Path(tmp) / "archive"
            segment = "db/equsm/events/SPY/2026/09/18/100_200.avro"
            (staging / segment).parent.mkdir(parents=True)
            (staging / segment).write_bytes(b"closed")

            def promote() -> None:
                promote_closed_segments(
                    staging_market_data_root=staging,
                    target_market_data_root=archive,
                    exchange_subdir="db",
                )

            def fail_copy(source: Path, target: Path) -> None:
                target.write_bytes(b"cl")
                raise OSError("No space left on device")

            def copy_then_overlap(source: Path, target: Path) -> None:
                shutil.copyfile(source, target)
                # Start a second promotion before the first publishes its copy.
                with patch("monte.market_data.backfill.shutil.copy2", fail_copy):
                    with self.assertRaisesRegex(OSError, "No space left"):
                        promote()

            with patch("monte.market_data.backfill.shutil.copy2", copy_then_overlap):
                promote()

            self.assertEqual((archive / segment).read_bytes(), b"closed")
            self.assertEqual(list(archive.rglob("*.partial")), [])

    def test_overlapping_promotions_respect_overwrite(self) -> None:
        for data, overwrite in [(b"other", False), (b"first", False), (b"other", True)]:
            with self.subTest(data=data, overwrite=overwrite):
                self._check_overlapping_promotions(data, overwrite)

    def _check_overlapping_promotions(self, data: bytes, overwrite: bool) -> None:
        with TemporaryDirectory() as tmp:
            archive = Path(tmp) / "archive"
            segment = "db/equsm/events/SPY/2026/09/18/100_200.avro"
            target = archive / segment
            staging = Path(tmp) / "staging"
            (staging / segment).parent.mkdir(parents=True)
            (staging / segment).write_bytes(data)

            def promote():
                return promote_closed_segments(
                    staging_market_data_root=staging,
                    target_market_data_root=archive,
                    exchange_subdir="db",
                    overwrite=overwrite,
                )

            def copy_then_publish_competitor(source: Path, partial: Path) -> None:
                shutil.copyfile(source, partial)
                # Another writer wins after the initial check but before publication.
                target.write_bytes(b"first")

            with patch("monte.market_data.backfill.shutil.copy2", copy_then_publish_competitor):
                if overwrite:
                    self.assertEqual(promote().copied, (str(target),))
                elif data == b"first":
                    result = promote()
                    self.assertEqual(result.copied, ())
                    self.assertEqual(result.skipped_existing, (str(target),))
                else:
                    with self.assertRaises(FileExistsError):
                        promote()

            self.assertEqual(target.read_bytes(), data if overwrite else b"first")
            self.assertEqual(list(archive.rglob("*.partial")), [])

    def test_execute_promotes_closed_segments_from_staging(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="kuru",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("."),
                replay_start_block=10,
                end_block=20,
                skip_catalog=True,
            )
            plan = build_backfill_plan(request)

            def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                if "recorder" in argv:
                    path = (
                        plan.staging_market_data_root
                        / "kuru"
                        / "incremental"
                        / "addr"
                        / "2026"
                        / "06"
                        / "20"
                        / "100_150.avro"
                    )
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(b"closed")
                return subprocess.CompletedProcess(argv, 0, "", "")

            result = execute_backfill_plan(plan, runner=fake_runner)

            target = (
                root
                / "market_data"
                / "kuru"
                / "incremental"
                / "addr"
                / "2026"
                / "06"
                / "20"
                / "100_150.avro"
            )
            self.assertEqual(target.read_bytes(), b"closed")
            self.assertEqual(result.promotion.copied, (str(target),))
            self.assertEqual(result.finalizer.returncode, 0)

    def test_an_upload_keeps_the_segments_the_store_lists(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            remote = root / "remote"
            hour = 3_600_000_000_000
            midnight = 1_796_083_200_000_000_000
            during_the_next_copy = []
            calls = []

            def rclone(
                argv: list[str], timeout: float | None = None
            ) -> subprocess.CompletedProcess[str]:
                source = Path(argv[2])
                calls.append(argv)
                if source.suffix == ".avro" and during_the_next_copy:
                    during_the_next_copy.pop()()
                if argv[1] == "cat":
                    if not source.exists():
                        raise subprocess.CalledProcessError(4, argv)
                    return subprocess.CompletedProcess(argv, 0, source.read_text(), "")
                Path(argv[3]).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, argv[3])
                return subprocess.CompletedProcess(argv, 0, "", "")

            def backfill(host: str, start: float, end: float, symbol: str = "BTCUSDT") -> None:
                start_ns, end_ns = (midnight + int(at * hour) for at in (start, end))
                plan = build_backfill_plan(
                    BackfillRequest(
                        exchange="tardis",
                        write_start_ns=start_ns,
                        write_end_ns=end_ns,
                        market_data_root=root / host / "market_data",
                        staging_root=root / host / "staging",
                        repo_root=Path("."),
                        catalog_root=root / host / "catalog",
                        remote=str(remote),
                        colo="trds",
                    )
                )

                def writer(argv: list[str]) -> subprocess.CompletedProcess[str]:
                    avro._write_avro_ocf(
                        plan.staging_market_data_root
                        / f"tardis/binance/events/{symbol}/2026/12/01/{start_ns}_{end_ns}.avro",
                        {"market_definition": json.dumps({"instrument": f"BINANCE.{symbol}"}).encode()},
                        [],
                    )
                    return subprocess.CompletedProcess(argv, 0, "", "")

                execute_backfill_plan(plan, runner=writer)

            def listed_hours() -> list[tuple[float, float]]:
                (manifest,) = remote.rglob("BTCUSDT/**/manifest.json")
                return [
                    tuple((row[key] - midnight) / hour for key in ("start_ns", "end_ns"))
                    for row in json.loads(manifest.read_text())["segments"]
                ]

            with patch("monte.market_data.sync._run_checked", rclone):
                backfill("first", 0, 1)
                backfill("second", 1, 2)
                self.assertEqual(listed_hours(), [(0, 1), (1, 2)])
                # The same tree again: only the new segment is uploaded.
                calls.clear()
                backfill("second", 2, 3)
                self.assertEqual([argv[1] for argv in calls], ["cat", "copyto", "cat", "copyto"])
                self.assertEqual(listed_hours(), [(0, 1), (1, 2), (2, 3)])

                with self.assertRaisesRegex(ValueError, "overlapping remote segment"):
                    backfill("third", 0.5, 1.5)
                self.assertEqual(listed_hours(), [(0, 1), (1, 2), (2, 3)])
                self.assertEqual(len(list(remote.rglob("*.avro"))), 3)
                # Nothing was promoted, so the same host can still upload.
                self.assertEqual(list((root / "third/market_data").rglob("*.avro")), [])
                backfill("third", 0, 1, symbol="ETHUSDT")
                backfill("third", 5, 6)
                self.assertEqual(listed_hours(), [(0, 1), (1, 2), (2, 3), (5, 6)])

                during_the_next_copy.append(lambda: backfill("fourth", 4, 5))
                backfill("second", 3, 4)
                self.assertEqual(listed_hours(), [(0, 1), (1, 2), (2, 3), (3, 4), (4, 5), (5, 6)])

    def test_tardis_cli_plan_outputs_json(self) -> None:
        with TemporaryDirectory() as tmp:
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = main(
                    [
                        "plan",
                        "--exchange",
                        "tardis",
                        "--start",
                        "2026-12-01T00:00:00Z",
                        "--end",
                        "2026-12-01T00:15:00Z",
                        "--market-data-root",
                        str(Path(tmp) / "market_data"),
                    ]
                )

            self.assertEqual(rc, 0)
            payload = json.loads(stdout.getvalue())
            self.assertEqual(payload["exchange"], "tardis")
            self.assertIn("tardis_backfill", payload["writer_command"])
            self.assertIsNone(payload["end_block"])

    def test_bullet_plan_uses_timestamp_only_backfill(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="bullet",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("/repo"),
                binary_dir=Path("/repo/target/release"),
                avro_codec="null",
                segment_seconds=900,
                skip_catalog=True,
            )

            plan = build_backfill_plan(request)

            self.assertEqual(plan.writer_command, ("/repo/target/release/bullet_backfill",))
            self.assertIsNone(plan.replay_start_block)
            self.assertIsNone(plan.end_block)
            self.assertEqual(plan.writer_env["MARKET_DATA_ROOT"], str(plan.staging_market_data_root))
            self.assertEqual(plan.writer_env["WRITE_START_NS"], "100")
            self.assertEqual(plan.writer_env["WRITE_END_NS"], "200")
            self.assertEqual(plan.writer_env["AVRO_CODEC"], "null")
            self.assertEqual(plan.writer_env["SEGMENT_SECONDS"], "900")
            self.assertTrue(plan.definition.writer_finalizes_segments)
            self.assertNotIn("START_BLOCK", plan.writer_env)
            self.assertNotIn("END_BLOCK", plan.writer_env)

    def test_cryptohftdata_cli_plan_and_timestamp_only_validation(self) -> None:
        with TemporaryDirectory() as tmp:
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = main(
                    [
                        "plan",
                        "--exchange",
                        "cryptohftdata",
                        "--start",
                        "2026-12-23T03:00:00Z",
                        "--end",
                        "2026-12-23T04:00:00Z",
                        "--market-data-root",
                        str(Path(tmp) / "chft"),
                    ]
                )

            self.assertEqual(rc, 0)
            payload = json.loads(stdout.getvalue())
            self.assertEqual(payload["exchange"], "cryptohftdata")
            self.assertIn("cryptohftdata_backfill", payload["writer_command"])
            self.assertTrue(payload["writer_finalizes_segments"])
            self.assertIsNone(payload["end_block"])

            bad_request = BackfillRequest(
                exchange="cryptohftdata",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=Path(tmp) / "chft",
                staging_root=Path(tmp) / "staging",
                repo_root=Path("."),
                replay_start_block=10,
                skip_catalog=True,
            )
            with self.assertRaisesRegex(ValueError, "timestamp-based"):
                build_backfill_plan(bad_request)


if __name__ == "__main__":
    unittest.main()
