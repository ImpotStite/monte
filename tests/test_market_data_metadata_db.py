from __future__ import annotations

import hashlib
import csv
import json
from pathlib import Path
import subprocess
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from monte.market_data.metadata_db import (
    SEGMENT_COLUMNS,
    build_manifest_export_query_script,
    build_schema_sql,
    build_upsert_script,
    build_upsert_update_assignments,
    upsert_manifest_segments,
    write_local_segments_csv,
    write_manifest_segments_csv,
    write_manifests_from_segments_csv,
    write_spool_segments_csv,
)
from tests.market_data_fixture import segment_entry, write_file, write_manifest, write_sidecar


# The market directories these tests write, and the instrument each one's
# sidecar names.
SIDECAR_INSTRUMENTS = {
    "coinbase/events/MON-USD": "COINBASE.MONUSD",
    "kuru/incremental/0x065c9d28e428a0db40191a54d33d5b7c71a9c394": "KURU.MONUSDC",
    "crystal/incremental/0x39fae95717cfd4bda22317f1c124660a166b6bec": "CRYSTAL.MONUSDC",
    "crystal/snapshot/0x39fae95717cfd4bda22317f1c124660a166b6bec": "CRYSTAL.MONUSDC",
    "binance/usdm/events/BTCUSDT": "BINANCE.BTCUSDTP",
    "bybit/linear/events/BTCUSDT": "BYBIT.BTCUSDTP",
}


class MarketDataMetadataDbTests(unittest.TestCase):
    def test_build_upsert_script_loads_csv_with_null_blanks(self) -> None:
        script = build_upsert_script(
            csv_path="/tmp/segments.csv",
            table_name="analytics.market_data_segments",
        )

        self.assertIn('CREATE TABLE IF NOT EXISTS "analytics"."market_data_segments"', script)
        self.assertIn("PRIMARY KEY (object_key)", script)
        self.assertIn("NULL ''", script)
        self.assertIn("ON CONFLICT (object_key) DO UPDATE SET", script)
        self.assertIn("SELECT DISTINCT ON (object_key)", script)
        self.assertIn("ORDER BY object_key, segment_end_ns DESC", script)
        self.assertIn('"market_data_segments".status IN', script)
        self.assertIn("THEN COALESCE(EXCLUDED.uploaded_at", script)

    def test_replaced_segment_requeues_and_unchanged_segment_keeps_upload_state(self) -> None:
        assignments = build_upsert_update_assignments('"market_data_segments"')
        columns = ", ".join(f"{name} TEXT" for name in SEGMENT_COLUMNS if name != "object_key")
        insert_columns = ", ".join(SEGMENT_COLUMNS)
        placeholders = ", ".join("?" for _ in SEGMENT_COLUMNS)
        with sqlite3.connect(":memory:") as db:
            db.execute(f"CREATE TABLE market_data_segments (object_key TEXT PRIMARY KEY, {columns})")
            upsert = (
                f"INSERT INTO market_data_segments ({insert_columns}) VALUES ({placeholders}) "
                f"ON CONFLICT(object_key) DO UPDATE SET {assignments}"
            )
            def row(
                hash_value: str, size: int, status: str,
                uploaded: str | None = None, verified: str | None = None,
                closed: str | None = None,
            ) -> tuple[object, ...]:
                values = dict.fromkeys(SEGMENT_COLUMNS)
                values.update(
                    object_key="fal/segment.avro", sha256=hash_value, byte_size=size,
                    status=status, uploaded_at=uploaded, verified_at=verified, closed_at=closed,
                )
                return tuple(values[column] for column in SEGMENT_COLUMNS)

            def state() -> tuple[str, str | None, str | None, str | None]:
                return db.execute(
                    "SELECT status, uploaded_at, verified_at, closed_at FROM market_data_segments"
                ).fetchone()

            db.execute(upsert, row("old", 3, "verified", "upload-time", "verify-time", "old-close"))
            db.execute(upsert, row("old", 3, "closed_local", closed="new-close"))
            self.assertEqual(state(), ("verified", "upload-time", "verify-time", "old-close"))
            db.execute(upsert, row("new", 3, "upload_pending", closed="replacement-close"))
            self.assertEqual(state(), ("upload_pending", None, None, "replacement-close"))
            db.execute(upsert, row("new", 3, "uploaded", "new-upload"))
            db.execute(upsert, row("new", 4, "closed_local"))
            self.assertEqual(state(), ("closed_local", None, None, None))

    def test_schema_quotes_table_and_indexes(self) -> None:
        schema = build_schema_sql(table_name="analytics.market_data_segments")

        self.assertIn('CREATE TABLE IF NOT EXISTS "analytics"."market_data_segments"', schema)
        self.assertIn('CREATE INDEX IF NOT EXISTS "market_data_segments_time_idx"', schema)
        self.assertIn("colo TEXT NOT NULL", schema)
        self.assertIn("(colo, exchange, instrument_id, stream, segment_start_ns, segment_end_ns)", schema)

    def test_write_manifest_segments_csv_writes_closed_segments(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market-data"
            catalog_root = root / "catalog"
            closed = self._write_legacy_segment(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "20" / "100_200.avro",
                b"closed",
            )
            manifest = catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-20" / "manifest.json"
            write_manifest(
                manifest,
                market_data_root=market_data_root,
                segments=[
                    segment_entry(market_data_root, closed, 100, 200, True),
                    {
                        "path": "coinbase/events/MON-USD/2026/06/20/300.avro",
                        "source_stream": "events",
                        "start_ns": 300,
                        "end_ns": None,
                        "closed": False,
                        "byte_size": 0,
                        "sha256": "",
                    },
                ],
            )
            csv_path = root / "segments.csv"

            count = write_manifest_segments_csv(
                catalog_root=catalog_root,
                market_data_root=market_data_root,
                output_path=csv_path,
                colo="fal",
                status="closed_local",
            )

            rows = csv_path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(count, 1)
            self.assertEqual(len(rows), 2)
            self.assertIn("fal,COINBASE,COINBASE.MONUSD,MONUSD,events", rows[1])
            self.assertIn("fal/market-data/v1/coinbase/events/MON-USD/2026/06/20/100_200.avro", rows[1])

    def test_write_local_segments_csv_scans_closed_files(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market-data"
            self._write_legacy_segment(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "20" / "100_200.avro",
                b"closed",
            )
            self._write_legacy_segment(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "21" / "300_400.avro",
                b"other",
            )
            csv_path = root / "segments.csv"

            count = write_local_segments_csv(
                market_data_root=market_data_root,
                output_path=csv_path,
                colo="fal",
                status="upload_pending",
                date="2026-06-20",
            )

            rows = list(csv.DictReader(csv_path.open(encoding="utf-8")))
            self.assertEqual(count, 1)
            self.assertEqual(rows[0]["status"], "upload_pending")
            self.assertEqual(rows[0]["colo"], "fal")
            self.assertEqual(rows[0]["object_key"], "fal/market-data/v1/coinbase/events/MON-USD/2026/06/20/100_200.avro")

    def test_write_spool_segments_csv_reads_segment_events(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market-data"
            spool_root = root / "spool"
            segment = self._write_legacy_segment(
                market_data_root / "kuru" / "incremental" / "0x065c9d28e428a0db40191a54d33d5b7c71a9c394" / "2026" / "06" / "20" / "100_200.avro",
                b"closed",
            )
            event = spool_root / "segment.json"
            event.parent.mkdir(parents=True, exist_ok=True)
            event.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "local_path": str(segment),
                        "segment_start_ns": 100,
                        "segment_end_ns": 200,
                        "created_at": "2026-06-20T00:00:00Z",
                    }
                ),
                encoding="utf-8",
            )
            csv_path = root / "segments.csv"

            batch = write_spool_segments_csv(
                market_data_root=market_data_root,
                spool_root=spool_root,
                output_path=csv_path,
                colo="fal",
            )

            rows = list(csv.DictReader(csv_path.open(encoding="utf-8")))
            self.assertEqual(batch.row_count, 1)
            self.assertEqual(batch.event_paths, (event,))
            self.assertEqual(rows[0]["instrument_id"], "KURU.MONUSDC")
            self.assertEqual(rows[0]["closed_at"], "2026-06-20T00:00:00Z")

    def test_write_manifest_segments_csv_resolves_every_venue_from_the_path(self) -> None:
        # Manifests cataloged under a raw market address, or without the perp
        # suffix, must still import under the canonical instrument.
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market-data"
            catalog_root = root / "catalog"
            cases = [
                (
                    "crystal/snapshot/0x39fae95717cfd4bda22317f1c124660a166b6bec",
                    "CRYSTAL/0x39fae95717cfd4bda22317f1c124660a166b6bec",
                ),
                ("binance/usdm/events/BTCUSDT", "BINANCE/BTCUSDT"),
                ("bybit/linear/events/BTCUSDT", "BYBIT/BTCUSDT"),
            ]
            for partition, catalog_key in cases:
                segment = self._write_legacy_segment(
                    market_data_root / partition / "2026" / "10" / "11" / "100_200.avro",
                    partition.encode(),
                )
                write_manifest(
                    catalog_root / catalog_key / "default" / "2026-10-11" / "manifest.json",
                    market_data_root=market_data_root,
                    segments=[segment_entry(market_data_root, segment, 100, 200, True)],
                )
            csv_path = root / "segments.csv"

            write_manifest_segments_csv(
                catalog_root=catalog_root,
                market_data_root=market_data_root,
                output_path=csv_path,
                colo="fal",
                status="closed_local",
            )

            rows = list(csv.DictReader(csv_path.read_text(encoding="utf-8").splitlines()))
            self.assertEqual(
                sorted((row["instrument_id"], row["venue_symbol"]) for row in rows),
                [
                    ("BINANCE.BTCUSDTP", "BTCUSDTP"),
                    ("BYBIT.BTCUSDTP", "BTCUSDTP"),
                    ("CRYSTAL.MONUSDC", "MONUSDC"),
                ],
            )

    def test_write_spool_segments_csv_maps_crystal_market_address(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market-data"
            spool_root = root / "spool"
            market = market_data_root / "crystal" / "{}" / "0x39fae95717cfd4bda22317f1c124660a166b6bec"
            for index, stream in enumerate(("incremental", "snapshot")):
                segment = self._write_legacy_segment(
                    Path(str(market).format(stream)) / "2026" / "10" / "11" / "100_200.avro",
                    stream.encode(),
                )
                (spool_root / f"segment-{index}.json").parent.mkdir(parents=True, exist_ok=True)
                (spool_root / f"segment-{index}.json").write_text(
                    json.dumps({"schema_version": 1, "local_path": str(segment)}),
                    encoding="utf-8",
                )
            csv_path = root / "segments.csv"

            batch = write_spool_segments_csv(
                market_data_root=market_data_root,
                spool_root=spool_root,
                output_path=csv_path,
                colo="fal",
            )

            rows = list(csv.DictReader(csv_path.read_text(encoding="utf-8").splitlines()))
            self.assertEqual(batch.row_count, 2)
            self.assertEqual(
                [(row["exchange"], row["instrument_id"], row["stream"]) for row in rows],
                [("CRYSTAL", "CRYSTAL.MONUSDC", "incremental"), ("CRYSTAL", "CRYSTAL.MONUSDC", "snapshot")],
            )
            self.assertEqual(
                rows[0]["object_key"],
                "fal/market-data/v1/crystal/incremental/0x39fae95717cfd4bda22317f1c124660a166b6bec/2026/10/11/100_200.avro",
            )

    def test_upsert_manifest_segments_uses_libpq_env(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market-data"
            catalog_root = root / "catalog"
            segment = self._write_legacy_segment(
                market_data_root / "kuru" / "incremental" / "0x065c9d28e428a0db40191a54d33d5b7c71a9c394" / "2026" / "06" / "20" / "100_200.avro",
                b"closed",
            )
            write_manifest(
                catalog_root / "KURU" / "MONUSDC" / "default" / "2026-06-20" / "manifest.json",
                market_data_root=market_data_root,
                segments=[segment_entry(market_data_root, segment, 100, 200, True)],
            )
            calls: list[tuple[list[str], dict[str, str]]] = []

            def fake_runner(
                argv: list[str],
                *,
                env: dict[str, str],
            ) -> subprocess.CompletedProcess[str]:
                calls.append((argv, env))
                return subprocess.CompletedProcess(argv, 0, "", "")

            result = upsert_manifest_segments(
                catalog_root=catalog_root,
                market_data_root=market_data_root,
                database_url="postgresql://user:pass@example.com:5432/db?sslmode=require",
                colo="fal",
                runner=fake_runner,
            )

            self.assertEqual(result.segment_rows, 1)
            self.assertEqual(calls[0][0][:4], ["psql", "-v", "ON_ERROR_STOP=1", "-f"])
            self.assertEqual(calls[0][1]["PGHOST"], "example.com")
            self.assertEqual(calls[0][1]["PGDATABASE"], "db")
            self.assertNotIn("postgresql://user:pass", " ".join(calls[0][0]))

    def test_build_manifest_export_query_script_filters_uploaded_rows(self) -> None:
        script = build_manifest_export_query_script(
            csv_path="/tmp/export.csv",
            table_name="analytics.market_data_segments",
            colo="tok",
            date="2026-06-20",
        )

        self.assertIn('FROM "analytics"."market_data_segments"', script)
        # Each colo's manifests list only its own copy of a market.
        ready = "colo = 'tok' AND status IN ('uploaded', 'verified')"
        self.assertIn(f"WHERE {ready} AND date = '2026-06-20'", script)
        self.assertEqual(script.count("\n"), 1)

    def test_manifest_export_of_updated_days_selects_whole_past_days(self) -> None:
        def script(**days) -> str:
            return build_manifest_export_query_script(
                csv_path="/tmp/export.csv", table_name="segments", colo="tok", **days
            )

        ready = "colo = 'tok' AND status IN ('uploaded', 'verified')"
        # Only the inner query looks at the update time. A manifest without the
        # day's older segments would hide them.
        self.assertIn(
            f"WHERE {ready} AND date < (now() AT TIME ZONE 'UTC')::date "
            'AND (instrument_id, date) IN (SELECT instrument_id, date FROM "segments" '
            f"WHERE {ready} AND updated_at >= now() - interval '7 days') ORDER BY",
            script(updated_days=7),
        )
        for days in ({}, {"date": "2026-06-20", "updated_days": 7}, {"updated_days": 0}):
            with self.assertRaises(ValueError):
                script(**days)

    def test_write_manifests_from_segments_csv_exports_uploaded_rows(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            csv_path = root / "segments.csv"
            catalog_root = root / "catalog"
            market_data_root = root / "market-data"
            with csv_path.open("w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=SEGMENT_COLUMNS)
                writer.writeheader()
                writer.writerow(
                    {
                        "exchange": "COINBASE",
                        "instrument_id": "COINBASE.MONUSD",
                        "venue_symbol": "MONUSD",
                        "stream": "events",
                        "local_path": str(market_data_root / "coinbase/events/MON-USD/2026/06/20/100_200.avro"),
                        "object_key": "fal/market-data/v1/coinbase/events/MON-USD/2026/06/20/100_200.avro",
                        "segment_start_ns": "100",
                        "segment_end_ns": "200",
                        "date": "2026-06-20",
                        "byte_size": "6",
                        "sha256": hashlib.sha256(b"closed").hexdigest(),
                        "codec": "zstandard",
                        "status": "uploaded",
                        "closed_at": "",
                        "uploaded_at": "",
                        "verified_at": "",
                    }
                )

            summary = write_manifests_from_segments_csv(
                csv_path=csv_path,
                catalog_root=catalog_root,
                market_data_root=market_data_root,
                colo="fal",
            )

            self.assertEqual(summary.segment_rows, 1)
            self.assertEqual(summary.manifests_written, 1)
            manifest = json.loads(
                (
                    catalog_root
                    / "COINBASE"
                    / "MONUSD"
                    / "default"
                    / "2026-06-20"
                    / "manifest.json"
                ).read_text(encoding="utf-8")
            )
            self.assertEqual(manifest["segments"][0]["path"], "coinbase/events/MON-USD/2026/06/20/100_200.avro")

    def test_write_manifests_from_segments_csv_keeps_external_channels_apart(self) -> None:
        markets = {
            "binance/usdm/events/BTCUSDT": "BINANCE/BTCUSDTP/default",
            "external/binance/btcusdtp/default": "BINANCE/BTCUSDTP/external_default",
            "external/binance/btcusdtp/bbo": "BINANCE/BTCUSDTP/bbo",
            "external/ext_quote/btcusdc/default": "EXT_QUOTE/BTCUSDC/default",
            "external/ext_quote/btcusdc/bbo": "EXT_QUOTE/BTCUSDC/bbo",
        }
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            csv_path = root / "segments.csv"
            with csv_path.open("w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=SEGMENT_COLUMNS, restval="")
                writer.writeheader()
                for market_dir, partition in markets.items():
                    exchange, symbol, _ = partition.split("/")
                    writer.writerow(
                        {
                            "exchange": exchange,
                            "instrument_id": f"{exchange}.{symbol}",
                            "stream": "events",
                            "object_key": f"fal/market-data/v1/{market_dir}/2026/11/23/100_200.avro",
                            "segment_start_ns": "100",
                            "segment_end_ns": "200",
                            "date": "2026-11-23",
                            "byte_size": "6",
                        }
                    )

            write_manifests_from_segments_csv(
                csv_path=csv_path,
                catalog_root=root / "catalog",
                market_data_root=root / "market-data",
                colo="fal",
            )

            exported = {
                path.relative_to(root / "catalog").parent.as_posix(): [
                    segment["path"] for segment in json.loads(path.read_text(encoding="utf-8"))["segments"]
                ]
                for path in (root / "catalog").rglob("manifest.json")
            }
            self.assertEqual(
                exported,
                {
                    f"{partition}/2026-11-23": [f"{market_dir}/2026/11/23/100_200.avro"]
                    for market_dir, partition in markets.items()
                },
            )

    @staticmethod
    def _write_legacy_segment(path: Path, body: bytes) -> Path:
        """Write a segment, and its market directory's sidecar as the
        migration wrote it: these segments carry no definition header."""
        write_file(path, body)
        market_dir = path.parents[3]
        for suffix, instrument in SIDECAR_INSTRUMENTS.items():
            if market_dir.as_posix().endswith(suffix):
                write_sidecar(market_dir, instrument)
        return path

    def test_relative_path_from_row_rejects_escaped_and_traversal_paths(self) -> None:
        from monte.market_data.metadata_db import _relative_path_from_row

        with TemporaryDirectory() as tmp:
            market_data_root = Path(tmp) / "market-data"
            market_data_root.mkdir()
            valid = _relative_path_from_row(
                {
                    "object_key": "fal/market-data/v1/coinbase/events/MON-USD/2026/06/20/100_200.avro",
                    "local_path": str(
                        market_data_root / "coinbase/events/MON-USD/2026/06/20/100_200.avro"
                    ),
                },
                market_data_root=market_data_root,
                colo="fal",
            )
            self.assertEqual(valid, "coinbase/events/MON-USD/2026/06/20/100_200.avro")

            with self.assertRaises(ValueError):
                _relative_path_from_row(
                    {
                        "object_key": "fal/market-data/v1/../../etc/cron.d/pwn",
                        "local_path": str(market_data_root / "x.avro"),
                    },
                    market_data_root=market_data_root,
                    colo="fal",
                )

            with self.assertRaises(ValueError):
                _relative_path_from_row(
                    {
                        "object_key": "other-colo/anything/exfil.txt",
                        "local_path": "/etc/monte/secrets.env",
                    },
                    market_data_root=market_data_root,
                    colo="fal",
                )
