from __future__ import annotations

import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from monte.market_data import quality, staging
from monte.market_data.catalog import build_catalog
from monte.market_data.sync import ObjectStore
from tests.fixtures.market_data.external import generate_synthetic as avro


REAL_SCAN = quality._scan


class DatasetStagingTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.out = self.root / "output"
        self.remote = str(self.root / "remote")
        self.name = "BINANCE.BTCUSDT"
        self.healthy = "BINANCE.ETHUSDT"
        self.a = avro.START_NS
        self.mid = self.a + 30 * quality.SECOND
        self.b = self.a + 60 * quality.SECOND
        self.spec = dict(
            primary=str(self.root / "primary"),
            fallback=str(self.root / "fallback"),
            colo="tok",
            start_ns=self.a,
            end_ns=self.b,
            feeds={
                name: dict(
                    primary=f"binance/spot/events/{name.split('.')[1]}",
                    fallback=f"tardis/binance/events/{name.split('.')[1]}",
                )
                for name in (self.name, self.healthy)
            },
        )
        self.tok = ObjectStore.for_colo(self.remote, "tok")
        self.trds = ObjectStore.for_colo(self.remote, "trds")
        for name in self.spec["feeds"]:
            self.segment(Path(self.tok.data_path("")), name, "primary", self.a, self.b)
        self.index(self.tok)
        self.calls = []
        self.scans = []
        self.backfills = []
        self.missing_key_fails = True
        for target, replacement in [
            ("monte.market_data.sync._run_checked", self.rclone),
            ("monte.market_data.staging.run_checked", self.rclone),
            ("monte.market_data.backfill.runner_with_env", self.writer),
            ("monte.market_data.quality._scan", self.scan),
        ]:
            mock = patch(target, replacement)
            mock.start()
            self.addCleanup(mock.stop)

    def segment(self, root, name, source, a, b):
        path = root / self.spec["feeds"][name][source] / "2026/11/23" / f"{a}_{b}.avro"
        avro._write_avro_ocf(path, {"market_definition": json.dumps(dict(instrument=name)).encode()}, [])
        return path

    def index(self, store):
        root = Path(self.remote)
        build_catalog(market_data_root=root / store.data_prefix, catalog_root=root / store.catalog_prefix)

    def rclone(self, args, timeout=None):
        self.calls.append(args)
        cmd = args[1]
        if cmd == "cat":
            src = Path(args[2])
            if not src.exists():
                return self.missing_key(args)
            return subprocess.CompletedProcess(args, 0, src.read_text())
        if cmd == "copy" and "--files-from-raw" in args:
            paths = Path(args[args.index("--files-from-raw") + 1]).read_text().splitlines()
            for path in paths:
                dst = Path(args[-1]) / path
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(Path(args[-2]) / path, dst)
        elif cmd == "copy":
            self.assertIn("--include", args)
        else:
            self.assertEqual(cmd, "copyto")
            src, dst = map(Path, args[2:4])
            if not src.exists():
                return self.missing_key(args)
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src, dst)
        return subprocess.CompletedProcess(args, 0)

    def missing_key(self, args):
        if self.missing_key_fails:
            raise subprocess.CalledProcessError(4, args)
        return subprocess.CompletedProcess(args, 0, "")

    def writer(self, runner, argv, env, cwd):
        self.assertIn("tardis_backfill", argv)
        recorded = json.loads(Path(env["MARKET_DATA_RECORDED_INSTRUMENTS"]).read_text())
        self.assertEqual(recorded, dict(instruments=[dict(exchange="binance", symbol="BTCUSDT")]))
        a, b = int(env["WRITE_START_NS"]), int(env["WRITE_END_NS"])
        self.backfills.append((a, b))
        self.segment(Path(env["MARKET_DATA_ROOT"]), self.name, "fallback", a, b)
        return subprocess.CompletedProcess(argv, 0)

    def scan(self, spec, name, view, binary):
        alt = (view / "primary/tardis").exists()
        self.scans.append((name, alt))
        self.assertTrue(list(view.rglob("*.avro")))
        issues = []
        if name == self.name and not alt:
            issues = [dict(kind="stale_book_packet", start_ns=self.a, end_ns=self.mid)]
        return dict(moves=[], issues=issues, spans=[dict(source="primary", start_ns=self.a, end_ns=self.b)], changes=10)

    def stage(self, publish=True):
        return staging.stage_dataset(self.spec, self.out, remote=self.remote, backfill_upload=publish)

    def test_partial_store_fills_only_missing_range_preserving_day(self):
        original = self.segment(Path(self.remote) / self.trds.data_prefix, self.name, "fallback", self.a, self.mid)
        self.index(self.trds)
        report = self.stage()
        self.assertEqual(report["status"], "approved")
        self.assertEqual(self.backfills, [(self.mid, self.b)])
        self.assertEqual(self.scans, [(self.name, False), (self.healthy, False), (self.name, True)])
        self.assertFalse(any("trds/" in str(args) and "ETHUSDT" in str(args) for args in self.calls))
        uploads = [args for args in self.calls if "--immutable" in args]
        self.assertEqual(len(uploads), 1)
        self.assertNotEqual(uploads[0][3], str(original))
        manifest = json.loads(Path(self.trds.catalog_path("BINANCE/BTCUSDT/default/2026-11-23")).read_text())
        self.assertEqual([row["start_ns"] for row in manifest["segments"]], [self.a, self.mid])
        self.calls.clear()
        self.assertTrue(self.stage()["cached"])
        self.assertFalse(self.calls)
        quality.verify(self.spec, self.out, rehash=True)

    def test_funding_is_staged_separately_even_with_cached_book_approval(self):
        import os

        subprocess.run(["cargo", "build", "--bin", "funding_sync"], check=True)
        binary = Path(os.environ.get("CARGO_TARGET_DIR", "target")) / "debug/funding_sync"
        self.assertTrue(self.stage()["approved"])
        approval = (self.out / "approved.json").read_bytes()
        env = quality.verify(self.spec, self.out)
        store = ObjectStore.for_colo(self.remote, "univ")
        instrument = "BINANCE.BTCUSDTP"
        start = 1792627200000000000
        simulation = dict(
            include_funding=True, start_ns=start, end_ns=start + 1,
            simulator=dict(instrument=self.name), starting_positions={instrument: 1},
        )
        self.calls.clear()
        with self.assertRaisesRegex(RuntimeError, "missing or invalid funding coverage"):
            staging.stage_funding(simulation, self.out, remote=self.remote, binary=binary)
        self.assertEqual((self.out / "approved.json").read_bytes(), approval)
        shutil.copytree("tests/fixtures/funding/univ", Path(store.data_path("")))
        self.index(store)
        self.assertTrue(self.stage()["cached"])
        root = staging.stage_funding(simulation, self.out, remote=self.remote, binary=binary)
        self.assertEqual(root, Path(env["MONTE_FUNDING_ROOT"]))
        self.assertEqual(len(list(root.rglob("*.avro"))), 1)
        self.assertTrue(all("univ/" in str(call) for call in self.calls))
        self.assertEqual(env, quality.verify(self.spec, self.out, rehash=True))
        self.calls.clear()
        staging.stage_funding(simulation, self.out, remote=self.remote, binary=binary)
        self.assertFalse(self.calls)

    def test_archive_hit_does_not_backfill(self):
        self.segment(Path(self.remote) / self.trds.data_prefix, self.name, "fallback", self.a, self.b)
        self.index(self.trds)
        self.assertTrue(self.stage()["approved"])
        self.assertFalse(self.backfills)

    def test_missing_manifest_read_only_then_publish(self):
        report = self.stage(False)
        self.assertEqual(report["status"], "needs_fallback")
        self.assertEqual(len(report["requests"]), 1)
        self.assertFalse(self.backfills)
        self.assertFalse((self.out / "approved.json").exists())
        self.assertTrue(self.stage()["approved"])
        self.assertEqual(self.backfills, [(self.a, self.b)])
        self.assertEqual(len(self.scans), 3)

    def test_missing_manifest_in_a_bucket_exits_zero(self):
        self.missing_key_fails = False
        self.assertEqual(self.stage(False)["status"], "needs_fallback")
        self.assertTrue(self.stage()["approved"])
        self.assertEqual(self.backfills, [(self.a, self.b)])

    def test_reject_without_alternate(self):
        del self.spec["feeds"][self.name]["fallback"]
        self.assertEqual(self.stage()["status"], "rejected")
        self.assertFalse(self.backfills)
        self.assertFalse(any("trds/" in str(call) for call in self.calls))

    def test_failed_segment_upload_keeps_manifest_and_approval_absent(self):
        with patch.object(staging, "run_checked", side_effect=subprocess.CalledProcessError(5, ["rclone"])):
            with self.assertRaises(subprocess.CalledProcessError):
                self.stage()
        self.assertFalse(Path(self.trds.catalog_path("BINANCE/BTCUSDT/default/2026-11-23")).exists())
        self.assertFalse((self.out / "approved.json").exists())

    def test_competing_catalog_change_is_not_overwritten(self):
        manifest = Path(self.trds.catalog_path("BINANCE/BTCUSDT/default/2026-11-23"))

        def race(argv):
            if argv[1] == "cat":
                manifest.parent.mkdir(parents=True, exist_ok=True)
                manifest.write_text('{"new":true}')
            return self.rclone(argv)

        with patch.object(staging, "run_checked", race), self.assertRaisesRegex(RuntimeError, "manifest changed"):
            self.stage()
        self.assertEqual(json.loads(manifest.read_text()), {"new": True})
        self.assertFalse((self.out / "approved.json").exists())

    def test_per_feed_cache_rechecks_changed_data_and_policy(self):
        self.stage(False)
        self.scans.clear()
        file = next((Path(self.spec["primary"]) / self.spec["feeds"][self.healthy]["primary"]).rglob("*.avro"))
        file.write_bytes(b"changed")
        quality.stage(self.spec, self.out)
        self.assertEqual(self.scans, [(self.healthy, False)])
        self.scans.clear()
        self.spec["feeds"][self.name]["thresholds"] = dict(flat_ns=10 * quality.SECOND)
        quality.stage(self.spec, self.out)
        self.assertEqual(self.scans, [(self.name, False)])

    def test_fallback_fetch_includes_previous_snapshot_segment(self):
        root = Path(self.remote) / self.trds.data_prefix
        seed = self.segment(root, self.name, "fallback", self.a - 900 * quality.SECOND, self.a)
        self.segment(root, self.name, "fallback", self.a, self.b)
        self.index(self.trds)
        self.assertTrue(self.stage()["approved"])
        local = Path(self.spec["fallback"]) / seed.relative_to(root)
        self.assertEqual(local.read_bytes(), seed.read_bytes())
        self.assertFalse(self.backfills)

    def test_primary_fetch_includes_segment_starting_at_the_end(self):
        root = Path(self.tok.data_path(""))
        after = self.segment(root, self.healthy, "primary", self.b, self.b + 900 * quality.SECOND)
        self.index(self.tok)
        self.stage()
        self.assertTrue((Path(self.spec["primary"]) / after.relative_to(root)).exists())

    def test_scanner_crash_aborts_before_archive_writes(self):
        killed = subprocess.CompletedProcess(["scanner"], -9, "", "")
        with patch.object(quality, "_scan", REAL_SCAN), patch.object(subprocess, "run", return_value=killed):
            with self.assertRaises(subprocess.CalledProcessError) as caught:
                self.stage()
        self.assertEqual(caught.exception.returncode, -9)
        self.assertFalse(self.backfills)
        self.assertFalse(any("trds/" in str(call) for call in self.calls))
        self.assertFalse((self.out / "approved.json").exists())

    def test_resume_after_manifest_failure_reuses_immutable_segment(self):
        def fail_manifest(args):
            if args[1] == "copyto" and args[3].endswith("manifest.json"):
                raise subprocess.CalledProcessError(5, args)
            return self.rclone(args)

        with patch.object(staging, "run_checked", fail_manifest), self.assertRaises(subprocess.CalledProcessError):
            self.stage()
        (upload,) = [args for args in self.calls if "--immutable" in args]
        original = Path(upload[3]).read_bytes()
        (saved,) = (self.out / "pending").rglob("*.avro")
        self.assertEqual(saved.read_bytes(), original)
        self.assertFalse((self.out / "approved.json").exists())
        self.assertTrue(self.stage()["approved"])
        self.assertEqual(self.backfills, [(self.a, self.b)])
        self.assertEqual(Path(upload[3]).read_bytes(), original)
        self.assertFalse(saved.exists())

    def test_failed_checksum_never_enters_fallback_inventory(self):
        for batch in (False, True):
            with self.subTest(batch=batch):
                root = Path(self.remote) / self.trds.data_prefix
                if batch:
                    self.segment(root, self.name, "fallback", self.a - quality.SECOND, self.a)
                file = self.segment(root, self.name, "fallback", self.a, self.b)
                self.index(self.trds)
                valid = file.read_bytes()
                file.write_bytes(valid + b"corrupt")
                for _ in range(2):
                    with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                        self.stage()
                    self.assertFalse(list(Path(self.spec["fallback"]).rglob("*.avro")))
                    self.assertFalse((self.out / "approved.json").exists())
                    self.assertFalse(self.backfills)
                file.write_bytes(valid)
                self.assertTrue(self.stage()["approved"])
                shutil.rmtree(self.out)
                shutil.rmtree(self.spec["fallback"])

    def test_preexisting_bad_fallback_is_rechecked_before_selection(self):
        root = Path(self.remote) / self.trds.data_prefix
        file = self.segment(root, self.name, "fallback", self.a, self.b)
        self.index(self.trds)
        valid = file.read_bytes()
        local = Path(self.spec["fallback"]) / file.relative_to(root)
        local.parent.mkdir(parents=True)
        local.write_bytes(b"failed download")
        file.write_bytes(local.read_bytes())
        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            self.stage()
        self.assertFalse((self.out / "approved.json").exists())
        self.assertNotIn((self.name, True), self.scans)
        file.write_bytes(valid)
        self.assertTrue(self.stage()["approved"])
        self.assertEqual(local.read_bytes(), valid)
