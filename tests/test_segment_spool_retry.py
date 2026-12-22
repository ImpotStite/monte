import csv
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from monte.market_data.legacy_market import render_sidecar, sidecar_payload
from monte.market_data.metadata_db import ingest_segment_spool


class SegmentSpoolRetryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.market = self.root / "market"
        self.spool = self.root / "spool"
        self.spool.mkdir()
        self.rows = []
        market_dir = self.market / "crystal/incremental/0x1"
        market_dir.mkdir(parents=True)
        (market_dir / "legacy-market.json").write_text(
            render_sidecar(
                sidecar_payload(
                    venue="crystal", instrument="CRYSTAL.WBTCUSDC", market={"address": "0x1"}, venue_config={}
                )
            )
        )

    def event(self, name, *, exists=True):
        segment = self.market / "crystal/incremental/0x1/2026/09/19" / f"{name}_200.avro"
        segment.parent.mkdir(parents=True, exist_ok=True)
        if exists:
            segment.write_bytes(b"test segment")
        event = self.spool / f"{name}.json"
        event.write_text(json.dumps({"local_path": str(segment)}))
        return segment, event

    def runner(self, argv, *, env):
        csv_path = Path(argv[-1]).parent / "segments.csv"
        with csv_path.open() as handle:
            self.rows.extend(csv.DictReader(handle))
        return subprocess.CompletedProcess(argv, 0, "", "")

    def ingest(self, runner=None):
        return ingest_segment_spool(
            market_data_root=self.market,
            spool_root=self.spool,
            database_url="postgresql://user:pass@example.com/db",
            colo="fal",
            runner=runner or self.runner,
        )

    def test_missing_entry_does_not_block_valid_entry_and_recovers(self):
        missing, bad_event = self.event("100", exists=False)
        good, good_event = self.event("101")
        original = bad_event.read_bytes()
        result = self.ingest()
        self.assertEqual(result.segment_rows, 1)
        self.assertEqual([row["local_path"] for row in self.rows], [str(good)])
        self.assertFalse(good_event.exists())
        self.assertFalse(bad_event.exists())
        retry = self.spool / "retry" / bad_event.name
        report = retry.parent / "errors" / bad_event.name
        self.assertEqual(retry.read_bytes(), original)
        self.assertEqual(json.loads(report.read_text())["local_path"], str(missing))
        self.assertEqual(len(result.missing_events), 1)
        self.assertEqual(result.missing_events[0]["event_path"], str(retry))

        # An entirely missing batch remains recoverable and does not call the database.
        with patch.object(self, "runner", side_effect=AssertionError("unexpected database call")):
            result = self.ingest()
        self.assertEqual(result.segment_rows, 0)
        self.assertEqual(len(result.missing_events), 1)
        self.assertTrue(retry.exists())

        missing.write_bytes(b"recovered segment")
        result = self.ingest()
        self.assertEqual(result.segment_rows, 1)
        self.assertFalse(retry.exists())
        self.assertFalse(report.exists())
        self.assertEqual(result.missing_events, ())

    def test_missing_entry_is_reported_when_only_its_header_named_the_market(self):
        (self.market / "crystal/incremental/0x1/legacy-market.json").unlink()
        missing, event = self.event("100", exists=False)
        result = self.ingest()
        self.assertEqual([entry["local_path"] for entry in result.missing_events], [str(missing)])
        self.assertFalse(event.exists())
        self.assertTrue((self.spool / "retry" / event.name).exists())

    def test_database_failure_preserves_pending_and_retry_entries(self):
        missing, event = self.event("100", exists=False)
        self.ingest()
        missing.write_bytes(b"recovered")
        _, good_event = self.event("101")
        def fail(argv, *, env):
            raise subprocess.CalledProcessError(1, argv)
        with self.assertRaises(subprocess.CalledProcessError):
            self.ingest(runner=fail)
        self.assertTrue(good_event.exists())
        self.assertTrue((self.spool / "retry" / event.name).exists())
        self.assertTrue((self.spool / "retry/errors" / event.name).exists())

    def test_permission_error_remains_fatal(self):
        _, event = self.event("100")
        with patch("monte.market_data.metadata_db.segment_from_path", side_effect=PermissionError("denied")):
            with self.assertRaises(PermissionError):
                self.ingest()
        self.assertTrue(event.exists())
        self.assertEqual(self.rows, [])

    def test_unrelated_missing_file_remains_fatal(self):
        _, event = self.event("100")
        with patch("monte.market_data.metadata_db.segment_from_path", side_effect=FileNotFoundError(2, "missing config", "/config.json")):
            with self.assertRaises(FileNotFoundError):
                self.ingest()
        self.assertTrue(event.exists())

    def test_retry_name_collision_does_not_overwrite_original(self):
        _, event = self.event("100", exists=False)
        retry = self.spool / "retry" / event.name
        retry.parent.mkdir()
        retry.write_text('{"existing": true}')
        with self.assertRaises(FileExistsError):
            self.ingest()
        self.assertTrue(event.exists())
        self.assertEqual(retry.read_text(), '{"existing": true}')


if __name__ == "__main__":
    unittest.main()
