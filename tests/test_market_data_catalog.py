from __future__ import annotations

import contextlib
import hashlib
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.market_data.avro_header import read_avro_metadata
from monte.market_data.catalog import (
    header_symbol,
    UnresolvedMarketError,
    build_catalog,
    classify_partition,
    main,
)
from monte.market_data.legacy_market import render_sidecar, sidecar_payload


class MarketDataCatalogTests(unittest.TestCase):
    def test_build_catalog_writes_positional_manifests(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            self._write_sidecars(market_data_root)
            address = "0x065c9d28e428a0db40191a54d33d5b7c71a9c394"
            incremental = self._write_avro(
                market_data_root
                / "kuru"
                / "incremental"
                / address
                / "2026"
                / "05"
                / "26"
                / "100_200.avro",
                b"incremental",
            )
            snapshot = self._write_avro(
                market_data_root
                / "kuru"
                / "snapshot"
                / address
                / "2026"
                / "05"
                / "26"
                / "50_90.avro",
                b"snapshot",
            )
            self._write_avro(
                market_data_root
                / "coinbase"
                / "events"
                / "MON-USD"
                / "2026"
                / "06"
                / "03"
                / "300.avro",
                b"active coinbase",
            )
            self._write_avro(
                market_data_root
                / "okx"
                / "swap"
                / "events"
                / "MON-USDT-SWAP"
                / "2026"
                / "06"
                / "04"
                / "400_450.avro",
                b"okx",
            )
            self._write_avro(
                market_data_root
                / "lighter"
                / "perp"
                / "events"
                / "MON"
                / "2026"
                / "06"
                / "23"
                / "500_550.avro",
                b"lighter",
            )

            summary = build_catalog(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
            )

            self.assertEqual(summary.scanned_files, 5)
            self.assertEqual(summary.cataloged_segments, 5)
            self.assertEqual(summary.skipped_files, 0)
            kuru_manifest_path = catalog_root / "KURU" / "MONUSDC" / "default" / "2026-05-26" / "manifest.json"
            self.assertTrue(kuru_manifest_path.exists())
            self.assertFalse(any("exchange=" in str(path) for path in catalog_root.rglob("*")))
            kuru_manifest = json.loads(kuru_manifest_path.read_text(encoding="utf-8"))
            self.assertEqual(kuru_manifest["instrument_id"], "KURU.MONUSDC")
            self.assertEqual(kuru_manifest["segment_count"], 2)
            self.assertEqual(kuru_manifest["closed_segment_count"], 2)
            self.assertEqual(kuru_manifest["active_segment_count"], 0)
            self.assertEqual(
                [segment["source_stream"] for segment in kuru_manifest["segments"]],
                ["snapshot", "incremental"],
            )
            self.assertEqual(kuru_manifest["segments"][0]["path"], snapshot.relative_to(market_data_root).as_posix())
            self.assertEqual(kuru_manifest["segments"][1]["path"], incremental.relative_to(market_data_root).as_posix())
            self.assertEqual(
                kuru_manifest["segments"][1]["sha256"],
                hashlib.sha256(b"incremental").hexdigest(),
            )

            coinbase_manifest = json.loads(
                (
                    catalog_root
                    / "COINBASE"
                    / "MONUSD"
                    / "default"
                    / "2026-06-03"
                    / "manifest.json"
                ).read_text(encoding="utf-8")
            )
            self.assertFalse(coinbase_manifest["segments"][0]["closed"])
            self.assertIsNone(coinbase_manifest["segments"][0]["end_ns"])

            self.assertTrue(
                (
                    catalog_root
                    / "OKX"
                    / "MONUSDTP"
                    / "default"
                    / "2026-06-04"
                    / "manifest.json"
                ).exists()
            )
            self.assertTrue(
                (
                    catalog_root
                    / "LIGHTER"
                    / "MONUSDCP"
                    / "default"
                    / "2026-06-23"
                    / "manifest.json"
                ).exists()
            )

    def test_closed_only_skips_active_files(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            self._write_sidecars(market_data_root)
            self._write_avro(
                market_data_root
                / "coinbase"
                / "events"
                / "MON-USD"
                / "2026"
                / "06"
                / "03"
                / "100.avro",
                b"active",
            )
            self._write_avro(
                market_data_root
                / "coinbase"
                / "events"
                / "MON-USD"
                / "2026"
                / "06"
                / "03"
                / "200_300.avro",
                b"closed",
            )

            summary = build_catalog(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
                closed_only=True,
            )

            self.assertEqual(summary.scanned_files, 2)
            self.assertEqual(summary.cataloged_segments, 1)
            manifest = json.loads(
                (
                    catalog_root
                    / "COINBASE"
                    / "MONUSD"
                    / "default"
                    / "2026-06-03"
                    / "manifest.json"
                ).read_text(encoding="utf-8")
            )
            self.assertEqual(manifest["segments"][0]["start_ns"], 200)

    def test_cli_build_outputs_summary(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            self._write_avro(
                market_data_root
                / "hyperliquid"
                / "events"
                / "MON"
                / "2026"
                / "06"
                / "02"
                / "100_200.avro",
                b"hl",
            )
            _write_sidecar(market_data_root / "hyperliquid" / "events" / "MON", "HYPERLIQUID.MONUSDCP")

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = main(
                    [
                        "build",
                        "--market-data-root",
                        str(market_data_root),
                        "--catalog-root",
                        str(catalog_root),
                    ]
                )

            self.assertEqual(rc, 0)
            payload = json.loads(stdout.getvalue())
            self.assertEqual(payload["cataloged_segments"], 1)
            self.assertTrue(
                (
                    catalog_root
                    / "HYPERLIQUID"
                    / "MONUSDCP"
                    / "default"
                    / "2026-06-02"
                    / "manifest.json"
                ).exists()
            )

    def test_hyperliquid_markets_resolve_from_the_segment_header(self) -> None:
        # A host records a coin no sidecar names; the recorder wrote its
        # definition into every segment's header.
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            self._write_avro(
                market_data_root / "hyperliquid" / "events" / "xyz:TSLA" / "2026" / "06" / "02"
                / "100_200.avro",
                _avro_header(
                    {
                        "coin": b"xyz:TSLA",
                        "market_symbol": b"XYZ.TSLAUSDCP",
                        "market_definition": json.dumps(
                            {"instrument": "HYPERLIQUID.XYZ.TSLAUSDCP"}
                        ).encode(),
                    }
                ),
            )

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = main(
                    [
                        "build",
                        "--market-data-root",
                        str(market_data_root),
                        "--catalog-root",
                        str(catalog_root),
                    ]
                )

            self.assertEqual(rc, 0)
            self.assertTrue(
                (
                    catalog_root / "HYPERLIQUID" / "XYZ.TSLAUSDCP" / "default" / "2026-06-02"
                    / "manifest.json"
                ).exists()
            )

    def test_a_market_symbol_header_alone_does_not_name_a_market(self) -> None:
        # Older segments' `market_symbol` was the recorder's spelling, not
        # always the instrument's: the migration wrote a sidecar where it was.
        with TemporaryDirectory() as tmp:
            segment = self._write_avro(
                Path(tmp) / "hyperliquid" / "events" / "MON" / "2026" / "06" / "02" / "100_200.avro",
                _avro_header({"coin": b"MON", "market_symbol": b"MON"}),
            )
            with self.assertRaises(UnresolvedMarketError):
                classify_partition(("hyperliquid", "events", "MON"), segment_path=segment)
            _write_sidecar(Path(tmp) / "hyperliquid" / "events" / "MON", "HYPERLIQUID.MONUSDCP")
            key, _ = classify_partition(("hyperliquid", "events", "MON"), segment_path=segment)
            self.assertEqual(key.instrument_id, "HYPERLIQUID.MONUSDCP")

    def test_an_unresolved_market_is_logged_and_skipped_not_fatal(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            self._write_sidecars(market_data_root)
            for name in ("100_200.avro", "200_300.avro"):
                self._write_avro(
                    market_data_root / "crystal" / "incremental" / "0x99" / "2026" / "06" / "02" / name,
                    b"unresolved",
                )
            self._write_avro(
                market_data_root / "coinbase" / "events" / "MON-USD" / "2026" / "06" / "02"
                / "100_200.avro",
                b"resolved",
            )
            with self.assertLogs("monte.market_data.catalog", level="ERROR") as logs:
                summary = build_catalog(market_data_root=market_data_root, catalog_root=catalog_root)
            self.assertEqual(summary.scanned_files, 3)
            self.assertEqual(summary.cataloged_segments, 1)
            self.assertEqual(summary.skipped_files, 2)
            # Once per market directory, not per segment.
            self.assertEqual(len(logs.output), 1)
            self.assertIn("crystal/incremental/0x99", logs.output[0])
            self.assertTrue(
                (catalog_root / "COINBASE" / "MONUSD" / "default" / "2026-06-02" / "manifest.json").exists()
            )

    def test_okx_markets_resolve_from_the_segment_header(self) -> None:
        # A host records an instrument the checked-in OKX config does not list;
        # the recorder wrote its definition into every segment's header.
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            segment = self._write_avro(
                market_data_root / "okx" / "swap" / "events" / "DOGE-USDT-SWAP" / "2026" / "06"
                / "02" / "100_200.avro",
                _avro_header(
                    {
                        "inst_id": b"DOGE-USDT-SWAP",
                        "market_definition": json.dumps(
                            {"instrument": "OKX.DOGEUSDTP", "inst_id": "DOGE-USDT-SWAP"}
                        ).encode(),
                    }
                ),
            )
            prefix = ("okx", "swap", "events", "DOGE-USDT-SWAP")
            key, _ = classify_partition(prefix, segment_path=segment)
            self.assertEqual((key.exchange, key.instrument), ("OKX", "DOGEUSDTP"))
            # Without the header, it is unresolved.
            with self.assertRaises(UnresolvedMarketError):
                classify_partition(prefix)
    def test_resolving_venues_name_unlisted_markets_from_the_segment_header(self) -> None:
        # Coinbase, Kraken, Lighter, Databento, and HelloTrade recorders name
        # each market themselves and write its definition into every segment.
        cases = [
            (("aster", "events", "BTCUSDT"), "ASTER.BTCUSDTP", "events"),
            (("bitget", "spot", "events", "BTCUSDT"), "BITGET.BTCUSDT", "events"),
            (("bitget", "perp", "events", "BTCUSDT"), "BITGET.BTCUSDTP", "events"),
            (("cdc", "events", "BTC_USD"), "CDC.BTCUSD", "events"),
            (("cdc", "events", "BTCUSD-PERP"), "CDC.BTCUSDP", "events"),
            (("coinbase", "events", "AAVE-USD"), "COINBASE.AAVEUSD", "events"),
            (("gate", "spot", "events", "BTC_USDT"), "GATE.BTCUSDT", "events"),
            (("gate", "perp", "events", "BTC_USDT"), "GATE.BTCUSDTP", "events"),
            (("kucoin", "spot", "events", "BTC-USDT"), "KUCOIN.BTCUSDT", "events"),
            (("kucoin", "perp", "events", "XBTUSDTM"), "KUCOIN.BTCUSDTP", "events"),
            (("kraken", "events", "DOGE-USD"), "KRAKEN.DOGEUSD", "events"),
            (("kraken", "events", "PF_XBTUSD"), "KRAKEN.BTCUSDP", "events"),
            (
                ("polymarket", "events", "6356300951"),
                "POLYMARKET.FED-JAN-2027_YES_01234567",
                "events",
            ),
            (
                ("pendlelob", "events", "143_0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b_pt"),
                "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C",
                "events",
            ),
            (
                ("pendlelob", "events", "143_0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b_yt"),
                "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C",
                "events",
            ),
            (("lighter", "spot", "events", "WEETHUSDC"), "LIGHTER.WEETHUSDC", "events"),
            (("extended", "perp", "events", "BTCUSDCP"), "EXTENDED.BTCUSDCP", "events"),
            (("extended", "spot", "events", "BTCUSDC"), "EXTENDED.BTCUSDC", "events"),
            (("qfex", "events", "AAPLUSDP"), "QFEX.AAPLUSDP", "events"),
            (("kalshi", "event", "events", "KXBTC-26DEC31-T100000"), "KALSHI.KXBTC-26DEC31-T100000", "events"),
            (("kalshi", "perp", "events", "BTCUSDP"), "KALSHI.PERP.BTCUSDP", "events"),
            (("db", "equsm", "events", "AAPL"), "DB.EQUSM.AAPL", "events"),
            (("xnas", "dbcmbp1", "events", "ANT"), "XNAS.DBCMBP1.ANT", "events"),
            (("xnas", "dbmbp10", "events", "SPY"), "XNAS.DBMBP10.SPY", "events"),
            (("xnas", "dbmbo", "snapshots", "SPY"), "XNAS.DBMBO.SPY", "snapshots"),
            (("arcx", "dbmbp10", "events", "SPY"), "ARCX.DBMBP10.SPY", "events"),
            (("arcx", "dbmbo", "snapshots", "SPY"), "ARCX.DBMBO.SPY", "snapshots"),
            (("bats", "dbmbp10", "events", "SPY"), "BATS.DBMBP10.SPY", "events"),
            (("bats", "dbmbo", "snapshots", "SPY"), "BATS.DBMBO.SPY", "snapshots"),
            (("xnys", "dbmbp10", "events", "SPY"), "XNYS.DBMBP10.SPY", "events"),
            (("xnys", "dbmbp10", "events", "BRK B"), "XNYS.DBMBP10.BRKB", "events"),
            (("xnys", "dbmbo", "snapshots", "SPY"), "XNYS.DBMBO.SPY", "snapshots"),
            (("iexg", "dbmbp1", "events", "SPY"), "IEXG.DBMBP1.SPY", "events"),
            (("edgx", "dbmbp10", "events", "SPY"), "EDGX.DBMBP10.SPY", "events"),
            (("edgx", "dbmbo", "snapshots", "SPY"), "EDGX.DBMBO.SPY", "snapshots"),
            (("hellotrade", "events", "DOGE"), "HELLOTRADE.DOGEUSDCP", "events"),
            (("upbit", "events", "KRW-BTC"), "UPBIT.BTCKRW", "events"),
            # Pyth Pro's market directory is the feed id; the instrument
            # keeps every dotted part of the Pyth symbol.
            (("pyth", "events", "346"), "PYTH.METAL.XAUUSD", "events"),
            (("pyth", "events", "3153"), "PYTH.METAL.INDEX.GOLDUSD", "events"),
        ]
        with TemporaryDirectory() as tmp:
            for prefix, instrument, expected_stream in cases:
                with self.subTest(instrument=instrument, stream=expected_stream):
                    path = self._write_avro(
                        Path(tmp).joinpath(*prefix, "2026", "06", "02", "100_200.avro"),
                        _avro_header(
                            {"market_definition": json.dumps({"instrument": instrument}).encode()}
                        ),
                    )
                    key, stream = classify_partition(prefix, segment_path=path)
                    self.assertEqual(f"{key.exchange}.{key.instrument}", instrument)
                    self.assertEqual(stream, expected_stream)
                    with self.assertRaises(UnresolvedMarketError):
                        classify_partition(prefix)
    def test_onchain_markets_resolve_from_the_segment_header(self) -> None:
        # Each on-chain recorder names a market by its address or ID on disk
        # and writes the definition it resolved into every segment's header.
        partitions = [
            (("kuru2", "incremental", "0x1111111111111111111111111111111111111111"), "KURU2", "FOOUSDC"),
            (("crystal", "snapshot", "0x2222222222222222222222222222222222222222"), "CRYSTAL", "FOOUSDC"),
            (
                ("univ3", "snapshot", "0x659bd0bc4167ba25c62e05656f78043e7ed4a9da"),
                "UNIV3",
                "143.MONUSDC_3000",
            ),
            (
                ("univ3", "1", "incremental", "0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640"),
                "UNIV3",
                "1.ETHUSDC_500",
            ),
            (
                ("univ4", "incremental", "0x18a9fc874581f3ba12b7898f80a683c66fd5877fd74b26a85ba9a3a79c549954"),
                "UNIV4",
                "143.MONUSDC_500",
            ),
            (
                ("univ4", "8453", "snapshot", "0x96d4b53a38337a5733179751781178a2613306063c511b78cd02684739288c0a"),
                "UNIV4",
                "8453.ETHUSDC_500",
            ),
            (
                ("slipstream", "99901", "incremental", "0x5ecb73050f35d8bd67231512c3bef91ad0b3dcc7"),
                "SLIPSTREAM",
                "99901.KNTQHYPE_200",
            ),
            (
                ("slipstream", "8453", "snapshot", "0xb2cc224c1c9fee385f8ad6a55b4d94e92359dc59"),
                "SLIPSTREAM",
                "8453.ETHUSDC_100",
            ),
            (
                ("pendle", "143", "incremental", "0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b_pt"),
                "PENDLE",
                "143.PT_SUSDE_28JAN2027_9BF15C",
            ),
            (
                ("pendle", "143", "snapshot", "0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b_yt"),
                "PENDLE",
                "143.YT_SUSDE_28JAN2027_9BF15C",
            ),
        ]
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            for prefix, exchange, symbol in partitions:
                definition = json.dumps({"instrument": f"{exchange}.{symbol}"}).encode()
                self._write_avro(
                    market_data_root.joinpath(*prefix, "2026", "06", "02", "100_200.avro"),
                    _avro_header({"market_definition": definition}),
                )

            with contextlib.redirect_stdout(io.StringIO()):
                rc = main(
                    [
                        "build",
                        "--market-data-root",
                        str(market_data_root),
                        "--catalog-root",
                        str(catalog_root),
                    ]
                )

            self.assertEqual(rc, 0)
            for _, exchange, symbol in partitions:
                self.assertTrue(
                    (catalog_root / exchange / symbol / "default" / "2026-06-02" / "manifest.json").exists(),
                    f"{exchange}.{symbol}",
                )

    def test_external_archive_partitions_resolve_and_preserve_channel(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            default_segment = self._write_avro(
                market_data_root
                / "external"
                / "ext_synth"
                / "monusdc"
                / "default"
                / "2026"
                / "11"
                / "23"
                / "100_200.avro",
                _avro_header(
                    {
                        "market_definition": json.dumps(
                            {"instrument": "EXT_SYNTH.MONUSDC", "channel": "default"}
                        ).encode()
                    }
                ),
            )
            bbo_segment = self._write_avro(
                market_data_root
                / "external"
                / "ext_quote"
                / "btcusdc"
                / "bbo"
                / "2026"
                / "11"
                / "23"
                / "300_400.avro",
                _avro_header(
                    {
                        "market_definition": json.dumps(
                            {"instrument": "EXT_QUOTE.BTCUSDC", "channel": "bbo"}
                        ).encode()
                    }
                ),
            )

            default_key, default_stream = classify_partition(
                ("external", "ext_synth", "monusdc", "default"),
                segment_path=default_segment,
            )
            self.assertEqual(default_key.instrument_id, "EXT_SYNTH.MONUSDC")
            self.assertEqual(default_key.channel, "default")
            self.assertEqual(default_stream, "events")

            bbo_key, bbo_stream = classify_partition(
                ("external", "ext_quote", "btcusdc", "bbo"),
                segment_path=bbo_segment,
            )
            self.assertEqual(bbo_key.instrument_id, "EXT_QUOTE.BTCUSDC")
            self.assertEqual(bbo_key.channel, "bbo")
            self.assertEqual(bbo_stream, "events")

            # Missing header or mismatched exchange must stay unresolved.
            with self.assertRaises(UnresolvedMarketError):
                classify_partition(("external", "ext_synth", "monusdc", "default"))
            mismatched = self._write_avro(
                root / "mismatch" / "external" / "ext_synth" / "monusdc" / "default"
                / "2026" / "11" / "23" / "100_200.avro",
                _avro_header(
                    {"market_definition": json.dumps({"instrument": "OTHER.MONUSDC"}).encode()}
                ),
            )
            with self.assertRaises(UnresolvedMarketError):
                classify_partition(
                    ("external", "ext_synth", "monusdc", "default"),
                    segment_path=mismatched,
                )

            summary = build_catalog(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
            )
            self.assertEqual(summary.scanned_files, 2)
            self.assertEqual(summary.cataloged_segments, 2)
            self.assertTrue(
                (
                    catalog_root / "EXT_SYNTH" / "MONUSDC" / "default" / "2026-11-23" / "manifest.json"
                ).exists()
            )
            self.assertTrue(
                (
                    catalog_root / "EXT_QUOTE" / "BTCUSDC" / "bbo" / "2026-11-23" / "manifest.json"
                ).exists()
            )

    def test_header_symbol_reads_only_the_market_definition(self) -> None:
        with TemporaryDirectory() as tmp:
            path = self._write_avro(
                Path(tmp) / "segment.avro",
                _avro_header(
                    {
                        "market_definition": json.dumps(
                            {"instrument": "HYPERLIQUID.XYZ.TSLAUSDCP"}
                        ).encode(),
                        "market_symbol": b"STALE",
                    }
                ),
            )
            self.assertEqual(header_symbol(path), "XYZ.TSLAUSDCP")
            self.assertIsNone(header_symbol(Path(tmp) / "missing.avro"))
            legacy = self._write_avro(
                Path(tmp) / "legacy.avro", _avro_header({"market_symbol": b"MONUSDCP"})
            )
            self.assertIsNone(header_symbol(legacy))

    def test_the_header_reader_reads_a_recorded_segment(self) -> None:
        metadata = read_avro_metadata(
            Path("tests/fixtures/market_data/hyperliquid/events/BTC/2026/10/26")
            / "1792981807686950167_1792981880000000000.avro"
        )
        self.assertEqual(metadata["coin"], b"BTC")
        self.assertEqual(metadata["market_symbol"], b"BTCUSDCP")
        self.assertEqual(metadata["window_end_ns"], b"1792982700000000000")

    def test_every_fixture_market_directory_resolves(self) -> None:
        # The migration wrote a sidecar into every fixture market directory;
        # each names its market as the retired configs did.
        expected = {
            "kuru/incremental/0x065c9d28e428a0db40191a54d33d5b7c71a9c394": "KURU.MONUSDC",
            "kuru/snapshot/0x851145eaefdc37956b08da829fa31722199f3f07": "KURU.XAUT0USDC",
            "kuru2/snapshot/0xc9de998e272d59a19cea3783c8dd44f87a86405d": "KURU2.MONUSDC",
            "hyperliquid/events/MON": "HYPERLIQUID.MONUSDCP",
            "kraken/events/BTC-USD": "KRAKEN.BTCUSD",
            "kraken/events/PF_XBTUSD": "KRAKEN.BTCUSDP",
            "ondo/perp/events/BTC-USD.P": "ONDO.BTCUSDP",
            "okx/swap/events/MON-USDT-SWAP": "OKX.MONUSDTP",
            "lighter/perp/events/BTC": "LIGHTER.BTCUSDCP",
            "binance/usdm/events/XAUTUSDT": "BINANCE.XAUTUSDTP",
            "aster/events/BTCUSDT": "ASTER.BTCUSDTP",
            "external/ext_synth/monusdc/default": "EXT_SYNTH.MONUSDC",
            "external/ext_synth/macro/default": "EXT_SYNTH.MACRO",
            "slipstream/99901/incremental/0x97796d80b6a1db78632f7451196b04f307329eb6": "SLIPSTREAM.99901.HYPEUSDC_100",
            "slipstream/99901/snapshot/0x97796d80b6a1db78632f7451196b04f307329eb6": "SLIPSTREAM.99901.HYPEUSDC_100",
            "pendle/143/incremental/0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b_pt": "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
            "pendle/143/snapshot/0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b_pt": "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
            "pendle/143/incremental/0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b_yt": "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
            "pendle/143/snapshot/0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b_yt": "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
        }
        fixtures = Path("tests/fixtures/market_data")
        for market_dir, instrument in expected.items():
            with self.subTest(market_dir=market_dir):
                segment = sorted((fixtures / market_dir).rglob("*.avro"))[0]
                key, _ = classify_partition(tuple(market_dir.split("/")), segment_path=segment)
                self.assertEqual(key.instrument_id, instrument)

    def test_external_builtin_venue_default_channel_does_not_collide_with_native(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            native_seg = self._write_avro(
                market_data_root / "binance" / "usdm" / "events" / "BTCUSDT" / "2026" / "06" / "02"
                / "100_200.avro",
                _avro_header(
                    {
                        "market_definition": json.dumps(
                            {"instrument": "BINANCE.BTCUSDT"}
                        ).encode(),
                    }
                ),
            )
            ext_seg = self._write_avro(
                market_data_root / "external" / "binance" / "btcusdt" / "default" / "2026" / "06"
                / "02" / "100_200.avro",
                _avro_header(
                    {
                        "market_definition": json.dumps(
                            {"instrument": "binance.BTCUSDT"}
                        ).encode(),
                    }
                ),
            )
            self.assertTrue(native_seg.exists() and ext_seg.exists())
            escaped, _ = classify_partition(
                ("external", "binance", "btcusdt", "external_default"),
                segment_path=ext_seg,
            )
            self.assertEqual(escaped.channel, "external_external_default")

            summary = build_catalog(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
            )

            self.assertEqual(summary.manifests_written, 2)
            self.assertTrue(
                (
                    catalog_root / "BINANCE" / "BTCUSDT" / "default" / "2026-06-02"
                    / "manifest.json"
                ).exists()
            )
            self.assertTrue(
                (
                    catalog_root / "BINANCE" / "BTCUSDT" / "external_default" / "2026-06-02"
                    / "manifest.json"
                ).exists()
            )

    def test_tardis_markets_resolve_from_the_segment_header(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            market_data_root = root / "market_data"
            catalog_root = root / "catalog"
            cases = [
                ("binance-futures", "BTCUSDT", "BINANCE", "BTCUSDTP", "perp"),
                ("bitget-futures", "BTCUSDT", "BITGET", "BTCUSDTP", "perp"),
                ("coinbase", "BTC-USD", "COINBASE", "BTCUSD", "spot"),
                ("crypto-com", "BTCUSD-PERP", "CDC", "BTCUSDP", "perp"),
                ("gate-io-futures", "BTC_USDT", "GATE", "BTCUSDTP", "perp"),
                ("kraken", "XBT-USD", "KRAKEN", "BTCUSD", "spot"),
                ("kucoin-futures", "XBTUSDTM", "KUCOIN", "BTCUSDTP", "perp"),
                ("lighter", "1", "LIGHTER", "BTCUSDCP", "perp"),
                ("polymarket", "12345", "POLYMARKET", "12345", "prediction"),
                ("upbit", "KRW-BTC", "UPBIT", "BTCKRW", "spot"),
            ]
            for tardis_exchange, tardis_symbol, venue, symbol, kind in cases:
                definition = json.dumps(
                    {
                        "schema_version": 1,
                        "instrument": f"{venue}.{symbol}",
                        "tardis_exchange": tardis_exchange,
                        "tardis_symbol": tardis_symbol,
                        "kind": kind,
                    }
                ).encode("utf-8")
                self._write_avro(
                    market_data_root
                    / "tardis"
                    / tardis_exchange
                    / "events"
                    / tardis_symbol
                    / "2026"
                    / "12"
                    / "01"
                    / "100_200.avro",
                    _avro_header({"market_definition": definition}),
                )

            summary = build_catalog(
                market_data_root=market_data_root,
                catalog_root=catalog_root,
            )
            self.assertEqual(summary.cataloged_segments, len(cases))
            for _, _, venue, symbol, _ in cases:
                self.assertTrue(
                    (
                        catalog_root
                        / venue
                        / symbol
                        / "default"
                        / "2026-12-01"
                        / "manifest.json"
                    ).exists(),
                    f"missing manifest for {venue}.{symbol}",
                )

    def test_slipstream_depth3_partition_returns_none(self) -> None:
        with TemporaryDirectory() as tmp:
            segment = self._write_avro(
                Path(tmp) / "segment.avro",
                _avro_header(
                    {
                        "market_definition": json.dumps(
                            {"instrument": "SLIPSTREAM.99901.KNTQHYPE_200"}
                        ).encode(),
                    }
                ),
            )
            self.assertIsNone(
                classify_partition(
                    ("slipstream", "incremental", "0x5ecb73050f35d8bd67231512c3bef91ad0b3dcc7"),
                    segment_path=segment,
                )
            )

    @staticmethod
    def _write_avro(path: Path, body: bytes) -> Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
        return path

    @staticmethod
    def _write_sidecars(market_data_root: Path) -> None:
        """The sidecars the migration wrote for these market directories."""
        for market_dir, instrument in {
            "kuru/incremental/0x065c9d28e428a0db40191a54d33d5b7c71a9c394": "KURU.MONUSDC",
            "kuru/snapshot/0x065c9d28e428a0db40191a54d33d5b7c71a9c394": "KURU.MONUSDC",
            "coinbase/events/MON-USD": "COINBASE.MONUSD",
            "okx/swap/events/MON-USDT-SWAP": "OKX.MONUSDTP",
            "lighter/perp/events/MON": "LIGHTER.MONUSDCP",
        }.items():
            _write_sidecar(market_data_root / market_dir, instrument)


def _write_sidecar(market_dir: Path, instrument: str) -> None:
    market_dir.mkdir(parents=True, exist_ok=True)
    (market_dir / "legacy-market.json").write_text(
        render_sidecar(
            sidecar_payload(
                venue=instrument.split(".")[0].lower(),
                instrument=instrument,
                market={},
                venue_config={},
            )
        ),
        encoding="utf-8",
    )


def _zigzag(value: int) -> bytes:
    value = (value << 1) ^ (value >> 63)
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _avro_header(metadata: dict[str, bytes]) -> bytes:
    """An Avro object container header carrying `metadata`, with no blocks."""
    body = bytearray(b"Obj\x01")
    body += _zigzag(len(metadata))
    for key, value in metadata.items():
        body += _zigzag(len(key)) + key.encode("utf-8") + _zigzag(len(value)) + value
    body += _zigzag(0)
    return bytes(body) + bytes(16)


if __name__ == "__main__":
    unittest.main()
