from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from monte.market_data import quality as q
from tests.fixtures.market_data.external import generate_synthetic as avro

S = q.SECOND
ROOT = Path("tests/fixtures/market_data")
BIN = Path(os.environ.get("CARGO_TARGET_DIR", "target")) / "debug/market_data_quality"
NAME = "EXT_SYNTH.MONUSDC"


class QualityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        subprocess.run(["cargo", "build", "--bin", "market_data_quality"], check=True)

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.out = self.root / "output"
        self.start = avro.START_NS
        self.spec = dict(
            primary=str(self.root),
            colo="tok",
            start_ns=self.start,
            end_ns=self.start + 600 * S,
            feeds={NAME: dict(primary="external/ext_synth/monusdc/default", asset="MON")},
        )

    def write(self, *, quantities=False, trades=False, invalid=False, gap=False, second_start=300):
        for offset, end in ((0, 300), (second_start, 600)):
            rows = []
            for i in range(offset, end, 10):
                if gap and 100 <= i < 200:
                    continue
                updates = [
                    avro._book_snapshot([(99, 1 + i if quantities else 1)], [] if invalid and i == 300 else [(101, 1)])
                ]
                if trades:
                    updates.append(avro._trade_update("buy", 101, 0.01))
                rows.append(avro._canonical_row(self.start + i * S, "EXT_SYNTH", NAME, "default", i, updates))
            start = self.start + offset * S
            path = (
                self.root / self.spec["feeds"][NAME]["primary"] / "2026/11/23" / f"{start}_{self.start + end * S}.avro"
            )
            avro._write_avro_ocf(
                path, {"market_definition": json.dumps(dict(instrument=NAME, channel="default")).encode()}, rows
            )
        return path

    def stage(self):
        return q.stage(self.spec, self.out, binary=BIN)

    def test_quiet_and_size_changes_across_segments(self):
        self.write()
        result = self.stage()
        self.assertTrue(result["approved"], result)
        (issue,) = result["feeds"][NAME]["issues"]
        self.assertEqual(issue["severity"], "warning")
        self.assertEqual(issue["end_ns"] - issue["start_ns"], 600 * S)
        self.write(quantities=True)
        result = self.stage()
        self.assertEqual(result["feeds"][NAME]["issues"], [])
        self.assertEqual(result["feeds"][NAME]["changes"], 59)

    def test_segment_gap_without_fallback_below_packet_threshold(self):
        self.write(quantities=True, second_start=330)
        report = self.stage()
        self.assertEqual(report["status"], "rejected")
        self.assertEqual(report["requests"], [])
        self.assertEqual(report["feeds"][NAME]["packets"], 57)
        (issue,) = report["feeds"][NAME]["issues"]
        self.assertEqual(issue["kind"], "segment_gap")
        self.assertEqual((issue["start_ns"], issue["end_ns"]), (self.start + 300 * S, self.start + 330 * S))
        self.assertFalse((self.out / "approved.json").exists())

    def test_strict_cli_checks_every_feed_and_no_approval(self):
        self.write(quantities=True)
        self.spec["feeds"]["EXT_SYNTH.MISSING"] = dict(primary="external/ext_synth/missing/default")
        dataset = self.root / "dataset.json"
        dataset.write_text(json.dumps(self.spec))
        with patch("builtins.print"):
            self.assertEqual(q.main([str(dataset), str(self.out), "--strict", "--binary", str(BIN)]), 1)
        report = json.loads((self.out / "report.json").read_text())
        self.assertEqual(report["feeds"][NAME]["changes"], 59)
        self.assertFalse(report["approved"])
        self.assertFalse((self.out / "approved.json").exists())

    def test_invalid_and_gap(self):
        self.write(invalid=True, gap=True)
        result = self.stage()
        self.assertFalse(result["approved"])
        issues = result["feeds"][NAME]["issues"]
        self.assertEqual([x["kind"] for x in q._failures(result["feeds"])], ["packet_gap"])
        self.assertEqual([x["severity"] for x in issues], ["failure", "warning", "warning"])
        self.assertEqual(issues[2]["start_ns"], self.start + 300 * S)
        self.assertFalse((self.out / "approved.json").exists())

    def test_cache_and_healthy_raw_equivalence(self):
        path = self.write(quantities=True)
        report = self.stage()
        self.assertTrue(report["approved"], report)
        raw = self.root / "raw"
        raw.mkdir()
        (raw / "primary").symlink_to(self.root, target_is_directory=True)
        self.assertEqual(report["feeds"], q._classify(self.spec, {NAME: q._scan(self.spec, NAME, raw, BIN)}))
        with patch.object(q, "_scan", side_effect=AssertionError), patch.object(q, "_hash", side_effect=AssertionError):
            self.assertTrue(self.stage()["cached"])
        for change in [dict(end_ns=self.start + 400 * S), dict(thresholds=dict(flat_ns=30 * S))]:
            with self.assertRaises(ValueError):
                q.verify(self.spec | change, self.out)
        with patch.object(q, "VERSION", q.VERSION + 1), self.assertRaises(ValueError):
            q.verify(self.spec, self.out)
        path.write_bytes(b"broken")
        with self.assertRaises(ValueError):
            q.verify(self.spec, self.out)
        self.assertFalse(self.stage()["approved"])
        self.assertFalse((self.out / "approved.json").exists())

    def test_incompatible_scanner_cannot_populate_cache(self):
        self.write(quantities=True)
        for version in ({}, {"version": q.VERSION - 1}):
            payload = dict(issues=[], moves=[], spans=[], changes=59, **version)
            result = subprocess.CompletedProcess([BIN], 0, json.dumps(payload), "")
            with (
                patch.object(subprocess, "run", return_value=result),
                self.assertRaisesRegex(ValueError, "incompatible scanner"),
            ):
                self.stage()
            self.assertFalse((self.out / "approved.json").exists())
            self.assertFalse(list((self.out / "observations").glob("*.json")))
        self.assertTrue(self.stage()["approved"])

    def test_sampling_identical_with_macro_across_rotation(self):
        from monte.signal_sampling import BookSampler, SignalSampling, SignalSamplingSpec
        from tests import test_external_scalar_signal_sampling as sampling

        self.spec.update(primary=str(ROOT), end_ns=avro.END_NS)
        self.spec["feeds"]["EXT_SYNTH.MACRO"] = dict(primary="external/ext_synth/macro/default", scalar=True)
        # The scalar archive starts 4.55 seconds into the book recording.
        early = self.stage()
        self.assertEqual(early["status"], "rejected")
        self.assertEqual(early["feeds"]["EXT_SYNTH.MACRO"]["issues"][0]["kind"], "segment_gap")
        # Initialize at the first book snapshot after both feeds are available.
        self.spec["start_ns"] = self.start + 12 * S
        report = self.stage()
        self.assertTrue(report["approved"], report)
        env = q.verify(self.spec, self.out, rehash=True)
        fields, *_ = sampling._build_signals()
        outputs = []
        for label, root in (("raw", str(ROOT.resolve())), ("validated", env["MARKET_DATA_ROOT"])):
            path = self.root / f"{label}.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[BookSampler(instrument=NAME, intra_packet=False)],
                init_ts=self.spec["start_ns"],
                start_ts=self.spec["start_ns"] + 10 * S,
                end_ts=self.spec["end_ns"],
                output_path=str(path),
                output_format="csv",
            )
            SignalSampling.run(spec, env=env | {"MARKET_DATA_ROOT": root})
            outputs.append(path.read_bytes())
        self.assertGreater(len(outputs[0].splitlines()), 1)
        self.assertEqual(*outputs)

    def test_fresh_packets_frozen_book(self):
        self.write(trades=True)
        result = self.stage()
        self.assertFalse(result["approved"], result)
        (issue,) = result["feeds"][NAME]["issues"]
        self.assertEqual(issue["trades"], 60)
        self.assertEqual(issue["kind"], "unchanged_bbo")

    def test_december_patterns(self):
        for names, start, duration in [
            (["HYPERLIQUID.NEARUSDCP", "HYPERLIQUID.BTCUSDCP", "HYPERLIQUID.ETHUSDCP"], "2026-12-11T05:01:00", 750),
            (["BINANCE.NEARUSDT", "BINANCE.NEARUSDTP"], "2026-12-11T05:01:00", 55140),
            (["LIGHTER.NEARUSDCP"], "2026-12-13T13:01:00", 600),
        ]:
            a = int(q.datetime.fromisoformat(start + "+00:00").timestamp()) * S
            b = a + duration * S
            # Reproduce the timing on canonical archives, independent of
            # any venue parser. Periodic snapshots keep packets fresh.
            self.spec.update(start_ns=a, end_ns=b)
            self.spec["feeds"]["EXT_OTHER.X"] = dict(primary="external/ext_other/x/default", asset="MON")
            for inst, feed in self.spec["feeds"].items():
                rows = []
                for i in range(0, duration, 30):
                    bid = 99 if inst == NAME else 99 + i
                    snap = avro._book_snapshot([(bid, 1)], [(bid + 2, 1)])
                    rows.append(avro._canonical_row(a + i * S, inst.split(".")[0], inst, "default", i, [snap]))
                date = start[:10].replace("-", "/")
                path = self.root / feed["primary"] / date / f"{a}_{b}.avro"
                for previous in path.parent.glob("*.avro"):
                    previous.unlink()
                avro._write_avro_ocf(path, {}, rows)
            report = self.stage()
            self.assertFalse(report["approved"], report)
            (observed,) = report["feeds"][NAME]["issues"]
            self.assertEqual(observed["severity"], "failure")
            self.assertEqual(observed["kind"], "unchanged_bbo")
            self.assertEqual(observed["packets"], duration // 30)
            self.assertEqual(observed["start"], start + ".000000000Z")
            self.assertEqual(observed["end_ns"], b)
            for name in names:
                issue = observed | dict(instrument=name)
                data = {name: dict(issues=[issue])}
                alternate = dict(start_ns=a, end_ns=b, source="tardis_fallback")
                shared = issue | dict(source=["tardis_fallback"], severity="warning", decision="review")
                final = {name: dict(spans=[alternate], issues=[shared] if duration == 600 else [])}
                q._check_repairs(data, final)
                if duration == 600:
                    self.assertTrue(shared["possible_venue_halt"])
                    self.assertEqual(shared["decision"], "reject")
                else:
                    self.assertEqual(issue["decision"], "replaced")

    def test_restoring_peer_exposes_another_freeze(self):
        a, b = self.start, self.start + 600 * S
        target, peer = "BINANCE.BTCUSDT", "BYBIT.BTCUSDTP"
        feeds = {}
        for name in (target, peer):
            feeds[name] = dict(primary=name, fallback=f"tardis/{name}", asset="BTC")
            for partition in (name, f"tardis/{name}"):
                day = self.root / partition / "2026/11/23"
                day.mkdir(parents=True)
                (day / f"{a}_{b}.avro").touch()
        self.spec.update(feeds=feeds, fallback=str(self.root))
        calls = []

        def scan(spec, name, view, binary):
            alternate = (view / "primary/tardis").exists()
            calls.append((name, alternate))
            span = dict(start_ns=a, end_ns=b, source="primary")
            if alternate:
                return dict(spans=[span], issues=[], moves=list(range(a, b, S)), changes=599)
            issue = dict(
                kind="unchanged_bbo" if name == target else "invalid_book",
                start_ns=a,
                end_ns=b,
                clock_changes=0,
                trades=0,
            )
            return dict(spans=[span], issues=[issue], moves=[], changes=0)

        with patch.object(q, "_scan", scan):
            report = self.stage()
        self.assertTrue(report["approved"], report)
        self.assertEqual(calls, [(target, False), (peer, False), (peer, True), (target, True)])
        self.assertEqual(report["sources"], {peer: "fallback", target: "fallback"})

    def test_tardis_packet_evidence_and_seed(self):
        name = "BINANCE.BTCUSDT"
        primary = "binance/spot/events/BTCUSDT"
        alternate = "tardis/binance/events/BTCUSDT"
        self.spec.update(
            feeds={name: dict(primary=primary, fallback=alternate)},
            fallback=str(self.root),
        )
        directory = self.root / alternate
        directory.mkdir(parents=True)
        shutil.copy(ROOT / primary / "legacy-market.json", directory)
        a, b = self.start, self.spec["end_ns"]
        path = directory / "2026/11/23" / f"{a - S}_{b}.avro"
        schema = Path("crates/market_data/schemas/tardis_market_event.avsc").read_bytes()
        n = avro._zigzag

        def row(i, *, lag=0, trade=False, price=101, invalid=False, depth=False, ask_size=None):
            t = a + i * S
            header = (
                n(3 if trade else 2 if depth or ask_size is not None else 1)
                + n(i + 1)
                + n(t - lag)
                + n(t)
                + avro._avro_string("binance")
                + avro._avro_string("BTCUSDT")
            )
            if trade:
                return header + n(2) + n(0) + n(1) + struct.pack("<dd", price, 0.01)
            if ask_size is not None:
                return header + n(1) + n(1) + n(2) + struct.pack("<dd", 101, ask_size) + n(0)
            if depth:
                return header + n(1) + n(1) + n(1) + struct.pack("<dd", 98, 10 + i) + n(0)
            bids = n(1) + struct.pack("<dd", 99, 2 + i) + n(0)
            asks = n(0) if invalid else n(1) + struct.pack("<dd", 101, 1) + n(0)
            return header + n(0) + bids + asks

        def check(rows, kind, end=b):
            with patch.object(avro, "_encode_canonical_event", lambda data: data):
                avro._write_avro_ocf(path, {"avro.schema": schema}, rows)
            report = self.stage()
            self.assertEqual(report["status"], "rejected", report)
            feed = report["feeds"][name]
            (issue,) = [x for x in feed["issues"] if x["severity"] == "failure"]
            self.assertEqual((issue["kind"], issue["start_ns"], issue["end_ns"]), (kind, a, end))
            return feed

        ticks = range(0, 600, 10)
        trades = check([row(i, trade=i > 0) for i in ticks], "unchanged_bbo")
        self.assertEqual(trades["changes"], 0)
        self.assertEqual(trades["issues"][0]["trades"], 59)
        interleaved = [row(0)] + [row(i, trade=True) if i % 20 else row(i, depth=True) for i in ticks if i]
        deep = check(interleaved, "unchanged_bbo")
        self.assertEqual(deep["changes"], 0)
        self.assertEqual(deep["issues"][0]["trades"], 30)
        # Confirm exactly the size already inferred by the engine after each buy.
        confirmed = [row(0)]
        remaining = 1.0
        for i in range(10, 600, 10):
            if i % 20:
                remaining -= 0.01
                confirmed.append(row(i, trade=True))
            else:
                confirmed.append(row(i, ask_size=remaining))
        with patch.object(avro, "_encode_canonical_event", lambda data: data):
            avro._write_avro_ocf(path, {"avro.schema": schema}, confirmed)
        report = self.stage()
        self.assertTrue(report["approved"], report)
        self.assertEqual(report["feeds"][name]["changes"], 29)
        self.assertEqual(report["feeds"][name]["issues"], [])

        # A buy prints past the only recorded ask. The book stays sound, so the
        # sweep is a warning.
        swept = [r for i in ticks for r in (row(i), row(i + 3, trade=True, price=102))]
        with patch.object(avro, "_encode_canonical_event", lambda data: data):
            avro._write_avro_ocf(path, {"avro.schema": schema}, swept)
        report = self.stage()
        self.assertTrue(report["approved"], report)
        issues = report["feeds"][name]["issues"]
        self.assertEqual({(x["kind"], x["severity"]) for x in issues}, {("depleted_book", "warning")})
        self.assertEqual(
            [(x["start_ns"], x["end_ns"], x["trades"]) for x in issues],
            [(a + (i + 3) * S, a + (i + 10) * S, 1) for i in ticks],
        )

        # Deeper bids keep arriving, but nothing restores the ask until `end`.
        def depletion(end):
            deeper = [row(i, depth=True) for i in range(10, end, 10)]
            return [row(0), row(0, trade=True, price=102), *deeper, *[row(i) for i in range(end, 600, 10)]]

        with patch.object(avro, "_encode_canonical_event", lambda data: data):
            avro._write_avro_ocf(path, {"avro.schema": schema}, depletion(59))
        report = self.stage()
        self.assertTrue(report["approved"], report)
        (issue,) = report["feeds"][name]["issues"]
        self.assertEqual((issue["kind"], issue["severity"], issue["end_ns"]), ("depleted_book", "warning", a + 59 * S))
        check(depletion(60), "depleted_book", a + 60 * S)

        # The recorded book itself has no ask until `end`.
        def one_sided(end):
            invalid = [row(i, invalid=True) for i in range(0, end, 10)]
            return [*invalid, row(end - 5, trade=True, price=102), *[row(i) for i in range(end, 600, 10)]]

        with patch.object(avro, "_encode_canonical_event", lambda data: data):
            avro._write_avro_ocf(path, {"avro.schema": schema}, one_sided(50))
        report = self.stage()
        self.assertTrue(report["approved"], report)
        (issue,) = report["feeds"][name]["issues"]
        self.assertEqual((issue["kind"], issue["severity"], issue["end_ns"]), ("invalid_book", "warning", a + 50 * S))
        check(one_sided(60), "invalid_book", a + 60 * S)

        stale = [r for i in ticks for r in (row(i, lag=3600 * S), row(i, depth=True))]
        check(stale, "stale_book_packet")
        # An unrelated update in a later packet also cannot refresh the seed.
        check(
            [row(0, lag=3600 * S), row(5, depth=True), *[row(i) for i in ticks if i]], "stale_book_packet", a + 10 * S
        )
        check([row(i, lag=-3600 * S) for i in ticks], "stale_book_packet")
        check([row(i, lag=lag) for i in ticks for lag in (S, 3600 * S)], "stale_book_packet")
        recovery = [row(i) for i in ticks if i > 0]
        unseeded = [row(-1, invalid=True), *[row(i, trade=True) for i in range(10, 60, 10)]]
        check([*unseeded, *[row(i) for i in range(60, 600, 10)]], "invalid_book", a + 60 * S)
        check([row(-1, lag=600 * S), *recovery], "stale_book_packet", a + 10 * S)

    def test_brief_invalid_books_fail_once_they_add_up_to_the_limit_in_a_day(self):
        midnight = (self.start // q.DAY + 1) * q.DAY
        self.spec.update(start_ns=midnight - q.DAY, end_ns=midnight + q.DAY)

        def severities(*runs, **thresholds):
            issues = [dict(kind="invalid_book", start_ns=midnight + a * S, end_ns=midnight + b * S) for a, b in runs]
            data = dict(spans=[], issues=issues, moves=[], changes=0)
            result = q._classify(self.spec | dict(thresholds=thresholds), {NAME: data})
            return [issue["severity"] for issue in result[NAME]["issues"]]

        self.assertEqual(severities((100, 130), (200, 229)), ["warning"] * 2)
        self.assertEqual(severities((100, 130), (200, 230)), ["failure"] * 2)
        # Each UTC day has its own total, and a run past midnight counts in both.
        self.assertEqual(severities((-200, -150), (100, 150)), ["warning"] * 2)
        self.assertEqual(severities((-20, 10), (100, 149)), ["warning"] * 2)
        self.assertEqual(severities((-20, 10), (100, 150)), ["failure"] * 2)
        self.assertEqual(severities((-200, -150), (-20, 10), (100, 110)), ["failure", "failure", "warning"])
        self.assertEqual(severities((-40, 20)), ["failure"])
        self.assertEqual(severities((100, 130), (200, 230), gap_ns=61 * S), ["warning"] * 2)

    def test_discarded_peer_cannot_force_replacement_of_quiet_feed(self):
        a, b = self.start, self.spec["end_ns"]
        target, peer = "BINANCE.BTCUSDT", "BYBIT.BTCUSDTP"
        feeds = {n: dict(primary=n, fallback=f"tardis/{n}", asset="BTC") for n in (target, peer)}
        self.spec.update(feeds=feeds, fallback=str(self.root))

        def scan(spec, name, view, binary):
            alt = (view / "primary/tardis").exists()
            data = dict(spans=[], issues=[], moves=[], changes=0)
            if name == target:
                data["issues"].append(dict(kind="unchanged_bbo", start_ns=a, end_ns=b, clock_changes=0, trades=0))
            elif not alt:
                data["moves"] = list(range(a, b, S))
                data["issues"].append(dict(kind="invalid_book", start_ns=a, end_ns=a + 60 * S))
            return data

        for partition in (target, peer, f"tardis/{peer}", f"tardis/{target}"):
            day = self.root / partition / "2026/11/23"
            day.mkdir(parents=True)
            (day / f"{a}_{b}.avro").touch()
            if partition.startswith("tardis/"):
                with patch.object(q, "_scan", scan):
                    report = self.stage()
                self.assertTrue(report["approved"], report)
                self.assertEqual(report["sources"], {peer: "fallback", target: "primary"})
                self.assertEqual(report["feeds"][target]["issues"][0]["severity"], "warning")

    def test_tardis_repair(self):
        name = "BINANCE.BTCUSDT"
        primary = "binance/spot/events/BTCUSDT"
        alternate = "tardis/binance/events/BTCUSDT"
        a = 1792966931 * S
        b = a + 5 * S
        self.spec = dict(
            primary=str(ROOT),
            fallback=str(self.root),
            colo="tok",
            start_ns=a,
            end_ns=b,
            feeds={name: dict(primary=primary, fallback=alternate)},
            thresholds=dict(gap_ns=S // 100),
        )
        directory = self.root / alternate
        directory.mkdir(parents=True)
        shutil.copy(ROOT / primary / "legacy-market.json", directory)
        pending = self.stage()
        self.assertEqual(pending["status"], "needs_fallback")
        (request,) = pending["requests"]
        self.assertEqual(
            (request["instrument"], request["colo"], request["start_ns"], request["end_ns"]), (name, "trds", a, b)
        )
        self.assertFalse((self.out / "approved.json").exists())
        schema = Path("crates/market_data/schemas/tardis_market_event.avsc").read_bytes()

        lag = 0

        def snapshot(i):
            t = a + i * S // 100
            n = avro._zigzag
            return (
                n(1)
                + n(i)
                + n(t - lag)
                + n(t)
                + avro._avro_string("binance")
                + avro._avro_string("BTCUSDT")
                + n(0)
                + n(1)
                + struct.pack("<dd", 99, 1 + i)
                + n(0)
                + n(1)
                + struct.pack("<dd", 101, 1)
                + n(0)
            )

        path = directory / "2026/10/25" / f"{a}_{b}.avro"
        with patch.object(avro, "_encode_canonical_event", snapshot):
            avro._write_avro_ocf(path, {"avro.schema": schema}, list(range(500)))
        report = self.stage()
        self.assertTrue(report["approved"], str(report)[:1500])
        self.assertEqual(report["sources"], {name: "fallback"})
        env = q.verify(self.spec, self.out, rehash=True)
        self.assertEqual(env["MARKET_DATA_FALLBACK_ROOT"], "")
        view = Path(env["MARKET_DATA_ROOT"])
        self.assertFalse((view / primary).exists())
        self.assertTrue((view / path.relative_to(self.root)).samefile(path))
        self.assertTrue(self.stage()["cached"])
        self._check_tardis_consumers(env, a, b, name)
        self.assertEqual(report["feeds"][name]["packets"], 500)
        self.assertEqual(report["feeds"][name]["spans"][0]["source"], "tardis_fallback")
        with self.assertRaises(ValueError):
            q.verify(self.spec | dict(colo="fal"), self.out)
        # The last half second is shorter than the replay planner's edge
        # tolerance. Still switch the entire feed, even for healthy early data.
        cut = b - S // 2
        partial = self.root / primary
        day = partial / "2026/10/25"
        day.mkdir(parents=True)
        shutil.copy(ROOT / primary / "legacy-market.json", partial)
        shutil.copy(next((ROOT / primary / "2026/10/25").glob("*.avro")), day / f"{a - S}_{cut}.avro")
        short = self.spec | dict(primary=str(self.root), thresholds={}, end_ns=cut)
        first = q.stage(short, self.root / "first", binary=BIN)
        self.assertEqual(first["sources"], {name: "primary"})
        self.assertTrue(first["approved"], first)
        self.assertFalse((Path(q.verify(short, self.root / "first")["MARKET_DATA_ROOT"]) / "tardis").exists())

        # Keep the healthy leader native in the same view.
        leader = "external/ext_synth/monusdc/default"
        rows = [
            avro._canonical_row(
                a + i * S, "EXT_SYNTH", NAME, "default", i, [avro._book_snapshot([(98, 1 + i)], [(102, 1)])]
            )
            for i in range(5)
        ]
        avro._write_avro_ocf(self.root / leader / "2026/10/25" / f"{a}_{b}.avro", {}, rows)
        whole = short | dict(end_ns=b, feeds=short["feeds"] | {NAME: dict(primary=leader)})
        both = q.stage(whole, self.root / "both", binary=BIN)
        self.assertTrue(both["approved"], both)
        self.assertEqual(both["sources"], {name: "fallback", NAME: "primary"})
        mixed = Path(q.verify(whole, self.root / "both")["MARKET_DATA_ROOT"])
        self.assertTrue((mixed / leader).is_dir())
        self.assertFalse((mixed / primary).exists())
        self.assertTrue((mixed / alternate).is_dir())
        self.assertEqual(both["feeds"][name]["packets"], 500)
        (span,) = both["feeds"][name]["spans"]
        self.assertEqual((span["source"], span["start_ns"], span["end_ns"]), ("tardis_fallback", a, b))

        # The two archives together cover this range, but neither is complete.
        path.unlink()
        tail = path.with_name(f"{cut}_{b}.avro")
        with patch.object(avro, "_encode_canonical_event", snapshot):
            avro._write_avro_ocf(tail, {"avro.schema": schema}, list(range(450, 500)))
        rejected = q.stage(whole, self.root / "both", binary=BIN)
        self.assertFalse(rejected["approved"], rejected)
        self.assertEqual(rejected["status"], "needs_fallback")
        self.assertEqual(rejected["requests"][0]["missing"], [dict(start_ns=a, end_ns=cut)])
        self.assertFalse((self.root / "both/approved.json").exists())
        tail.unlink()

        lag = S
        with patch.object(avro, "_encode_canonical_event", snapshot):
            avro._write_avro_ocf(path, {"avro.schema": schema}, list(range(500)))
        report = self.stage()
        self.assertFalse(report["approved"])
        self.assertEqual(report["status"], "rejected")
        self.assertFalse(report["requests"])
        self.assertIn("stale_book_packet", [x["kind"] for x in report["feeds"][name]["issues"]])

    def _check_tardis_consumers(self, env, start, end, name):
        from monte.signal_sampling import BookSampler, SignalSampling, SignalSamplingSpec
        from monte.signals import Microprice
        from monte.strategy.simulation import run_strategy_simulation_binary

        fixture = ROOT.parent / "simulations/binance_btcusdt_2026-10-25_222220_222320"
        config = json.loads((fixture / "simulation.json").read_text())
        config.update(
            market_data_root=env["MARKET_DATA_ROOT"],
            init_ns=start,
            start_ns=start + S,
            end_ns=end,
            strategy_path=str((fixture / "strategy.json").resolve()),
        )
        config["output"] = {key: str(self.root / Path(value).name) for key, value in config["output"].items()}
        path = self.root / "run.json"
        path.write_text(json.dumps(config))
        result = run_strategy_simulation_binary(path, Path.cwd(), env=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        mark = Microprice(name, exclude_own_orders=True)
        csv = self.root / "marks.csv"
        sampling = SignalSamplingSpec(
            signals=[mark],
            output_signals=[mark],
            samplers=[BookSampler(instrument=name, intra_packet=False)],
            init_ts=start,
            start_ts=start + S,
            end_ts=end,
            output_path=str(csv),
            output_format="csv",
        )
        SignalSampling.run(sampling, env=env)
        marks = [float(line.split(",")[-1]) for line in csv.read_text().splitlines()[1:]]
        self.assertTrue(marks)
        self.assertTrue(all(99 < m < 101 for m in marks))

    def test_simulation_and_mark_share_approved_view(self):
        from monte.signal_sampling import BookSampler, SignalSampling, SignalSamplingSpec
        from monte.signals import Microprice
        from monte.strategy.simulation import run_strategy_simulation_binary

        fixture = ROOT.parent / "simulations/binance_btcusdt_2026-10-25_222220_222320"
        config = json.loads((fixture / "simulation.json").read_text())
        (name,) = config["instruments"]
        self.spec = dict(
            primary=str(ROOT),
            colo="tok",
            start_ns=config["start_ns"] - 10 * S,
            end_ns=config["end_ns"],
            feeds={name: dict(primary="binance/spot/events/BTCUSDT")},
        )
        self.assertTrue(self.stage()["approved"])
        env = q.verify(self.spec, self.out)
        config["market_data_root"] = env["MARKET_DATA_ROOT"]
        config["output"] = {key: str(self.root / Path(path).name) for key, path in config["output"].items()}
        shutil.copy(fixture / "strategy.json", self.root)
        path = self.root / "simulation.json"
        path.write_text(json.dumps(config))
        result = run_strategy_simulation_binary(path, Path.cwd(), env=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        for output in config["output"].values():
            self.assertEqual(Path(output).read_bytes(), (fixture / Path(output).name).read_bytes())

        mark = Microprice(name, exclude_own_orders=True)
        outputs = []
        for i, root in enumerate([str(ROOT.resolve()), env["MARKET_DATA_ROOT"]]):
            csv = self.root / f"marks{i}.csv"
            sampling = SignalSamplingSpec(
                signals=[mark],
                output_signals=[mark],
                samplers=[BookSampler(instrument=name, intra_packet=False)],
                start_ts=config["start_ns"],
                end_ts=config["end_ns"],
                output_path=str(csv),
                output_format="csv",
            )
            SignalSampling.run(sampling, env=env | {"MARKET_DATA_ROOT": root})
            outputs.append(csv.read_bytes())
        self.assertEqual(*outputs)
