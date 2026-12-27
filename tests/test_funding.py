from __future__ import annotations

import csv
import json
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
import unittest

from monte.deployment.services import DeploymentConfig, generate_deployment
from monte.market_data.catalog import build_catalog
from monte.strategy.simulation import run_strategy_simulation_binary
from tests.test_market_data_catalog import _avro_header, _zigzag

REPO = Path(__file__).resolve().parents[1]
FIXTURE = REPO / "tests/fixtures/simulations/binance_btcusdtp_2026-10-22_133500_133600"
ID = "BINANCE.BTCUSDTP"
DAY = 86_400_000_000_000


class FundingTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.config = json.loads((FIXTURE / "simulation.json").read_text())
        strategy = json.loads((FIXTURE / "strategy.json").read_text())
        # Some tests hold a hedge without a feed, which the default PnL mark
        # needs, so mark every position to the traded midpoint.
        strategy["pnl_mark_signal"] = strategy["actors"][0]["valuation"]
        strategy_path = self.root / "strategy.json"
        strategy_path.write_text(json.dumps(strategy))
        self.config.update(
            strategy_path=str(strategy_path),
            include_funding=True,
            funding_root=str(self.root / "univ"),
            output={"states_csv": str(self.root / "states.csv")},
            starting_positions={ID: 1.0},
        )
        self.start = self.config["start_ns"]
        self.time = self.start + 1_000_000
        self.config["end_ns"] = self.start + 100_000_000

    def segment(self, rows, *, count=None, through=None, instrument=ID):
        day = self.start // DAY * DAY
        stream, native = {
            ID: ("binance/usdm", "BTCUSDT"),
            "BYBIT.BTCUSDTP": ("bybit/linear", "BTCUSDT"),
            "HELLOTRADE.BTCUSDCP": ("hellotrade", "BTC"),
        }[instrument]
        path = self.root / f"univ/{stream}/funding/{native}/2026/10/22/{day}_{day + DAY}.avro"
        path.parent.mkdir(parents=True, exist_ok=True)
        header = _avro_header(
            {
                "avro.schema": (REPO / "crates/market_data/schemas/funding.avsc").read_bytes(),
                "market_definition": json.dumps({"instrument": instrument}).encode(),
                "funding_coverage": json.dumps(
                    [day, through or day + DAY, len(rows) if count is None else count]
                ).encode(),
            }
        )
        body = b""
        for ts, rate, price in rows:
            body += _zigzag(ts) + struct.pack("<d", rate)
            body += b"\0" if price is None else b"\2" + struct.pack("<d", price)
        if body:
            header += _zigzag(len(rows)) + _zigzag(len(body)) + body + bytes(16)
        path.write_bytes(header)

    def simulate(self, error=None):
        path = self.root / "simulation.json"
        path.write_text(json.dumps(self.config))
        result = run_strategy_simulation_binary(path, REPO)
        if error:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(error, result.stderr)
            return
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def test_payment_runs_drawdown_between_packets(self):
        self.segment([(self.time, 0.002, 100000.0)])
        result = self.simulate()
        self.assertEqual(result["funding_quote"], -200.0)
        with (self.root / "states.csv").open() as f:
            states = list(csv.DictReader(f))
        self.assertEqual(states[-1]["timestamp"], str(self.time))
        self.assertEqual(states[-1]["state"], "stopped")
        self.assertLess(float(states[-1]["pnl"]), -190.0)
        self.assertEqual(
            build_catalog(market_data_root=self.root / "univ", catalog_root=self.root / "catalog").cataloged_segments, 1
        )

    def test_batch_signed_positions_and_mark_fallback(self):
        self.segment([(self.time, 0.0001, None)])
        self.config.pop("output")
        strategy = self.config.pop("strategy_path")
        self.config["strategy_cases"] = [
            {"name": name, "strategy_path": strategy, "starting_positions": {ID: position}}
            for name, position in [("long", 1.0), ("short", -1.0), ("flat", 0.0)]
        ]
        cases = self.simulate()["strategies"]
        self.assertAlmostEqual(cases["long"]["funding_quote"], -8.202, places=2)
        self.assertEqual(cases["short"]["funding_quote"], -cases["long"]["funding_quote"])
        self.assertEqual(cases["flat"]["funding_quote"], 0.0)

    def test_static_hedge_funding_and_effective_case_overrides(self):
        from monte.market_data.funding import funding_instruments

        hedge = "BYBIT.BTCUSDTP"
        self.config["starting_positions"] = {hedge: -1.0, "HELLOTRADE.BTCUSDCP": 0.0}
        self.segment([])
        self.simulate(f"missing or invalid funding coverage for {hedge}")
        self.segment([(self.time, 0.0001, 100000.0)], instrument=hedge)
        self.assertAlmostEqual(self.simulate()["funding_quote"], 10.0)
        self.config.pop("output")
        strategy = self.config.pop("strategy_path")
        self.config["strategy_cases"] = [
            dict(name="inherited", strategy_path=strategy),
            dict(name="flat", strategy_path=strategy, starting_positions={}),
            dict(name="long", strategy_path=strategy, starting_positions={hedge: 2.0}),
        ]
        self.assertEqual(funding_instruments(self.config), [ID, hedge])
        cases = self.simulate()["strategies"]
        self.assertEqual(
            {k: v["funding_quote"] for k, v in cases.items()}, {"inherited": 10.0, "flat": 0.0, "long": -20.0}
        )
        self.config["starting_positions"] = {"HELLOTRADE.BTCUSDCP": 1.0}
        self.config["strategy_cases"].pop(0)
        self.assertEqual(funding_instruments(self.config), [ID, hedge])
        self.assertEqual(self.simulate()["strategies"]["long"]["funding_quote"], -20.0)

    def test_hellotrade_uses_settlement_mark_without_a_book(self):
        instrument = "HELLOTRADE.BTCUSDCP"
        self.config["starting_positions"] = {instrument: 2.0}
        self.segment([])
        self.segment([(self.time, -0.0000125, 46000.5)], instrument=instrument)
        self.assertAlmostEqual(self.simulate()["funding_quote"], 2 * 0.0000125 * 46000.5)

    def test_unsupported_perpetual_fails_before_replay(self):
        from monte.market_data.funding import funding_instruments

        self.segment([])
        self.config["starting_positions"] = {"UNKNOWN.BTCUSDCP": 1}
        error = "unsupported funding instrument UNKNOWN.BTCUSDCP"
        with self.assertRaisesRegex(ValueError, error):
            funding_instruments(self.config)
        self.simulate(error)
        self.config["include_funding"] = False
        self.assertEqual(funding_instruments(self.config), [])
        self.assertNotIn("funding_quote", self.simulate())

    def test_remote_funding_prefetch_without_books(self):
        from monte.signal_sampling.historical_research import (
            RemoteHistoricalResearchClient,
            RemoteHistoricalResearchConfig,
        )

        client = RemoteHistoricalResearchClient(RemoteHistoricalResearchConfig(host="example", colo="tok"))
        self.config["init_ns"] = self.start - DAY
        self.config["starting_positions"] = {"BYBIT.BTCUSDTP": -1}
        calls = []
        client.prefetch_funding(self.config, runner=calls.append)
        self.assertEqual(len(calls), 1)
        command = calls[0][-1]
        self.assertIn("--funding", command)
        self.assertIn("--instrument BYBIT.BTCUSDTP", command)
        self.assertIn(f"--start {self.start}", command)
        self.assertNotIn("--colo tok", command)
        self.assertIn("funding_sync --check", command)

        # Exercise both public entry points through dispatch, stopping at
        # replay so this test never needs a remote machine.
        def dispatch(argv):
            if "strategy_simulation --config" in argv[-1]:
                raise RuntimeError("replay started")
            if "--funding" in argv[-1]:
                calls.append(argv)

        batch = self.config.copy()
        batch["strategy_cases"] = [
            dict(name="one", strategy_path=batch.pop("strategy_path"), output=batch.pop("output"))
        ]
        for run, spec in [(client.run_simulation, self.config), (client.run_simulation_batch, batch)]:
            calls.clear()
            with self.assertRaisesRegex(RuntimeError, "replay started"):
                run(spec, prefetch=False, runner=dispatch)
            self.assertEqual(len(calls), 1)
            self.assertNotIn("--colo tok", calls[0][-1])
            calls.clear()
            with self.assertRaisesRegex(RuntimeError, "replay started"):
                run(spec, prefetch=False, prefetch_funding=False, runner=dispatch)
            self.assertFalse(calls)

    def test_coverage_and_opt_out(self):
        self.simulate("funding_sync --instrument")
        self.segment([], count=1)
        self.simulate("incomplete funding segment")
        self.segment([(self.start - 1, 1.0, 1.0), (self.config["end_ns"], 1.0, 1.0)])
        self.assertEqual(self.simulate()["funding_quote"], 0.0)
        self.config["include_funding"] = False
        self.assertNotIn("funding_quote", self.simulate())

    def test_universal_collector(self):
        import os
        import shlex
        import subprocess
        import sys

        # Use the actual generated commands with a local object store.
        rclone = self.root / "rclone"
        rclone.write_text(f"""#!{sys.executable}
from pathlib import Path
import sys, shutil
command, path, *args = sys.argv[1:]
path = Path(path)
if command == "rcat":
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(sys.stdin.read())
else:
    assert command == "copy"
    for file in path.glob("*.json"):
        shutil.copy(file, args[0])
""")
        rclone.chmod(0o755)
        settings = dict(
            repo_path=str(REPO),
            python_bin=sys.executable,
            rclone_bin=str(rclone),
            rclone_remote=str(self.root / "archive"),
        )
        out = self.root / "collector"
        generate_deployment(DeploymentConfig.from_dict(dict(settings, colo="univ", funding_sync=True)), out)
        timer = out / "systemd/monte-funding-sync.timer"
        self.assertIn("*:20:00 UTC", timer.read_text())
        self.assertIn("*:35:00 UTC", (timer.parent / "monte-funding-health.timer").read_text())
        self.assertIn("monte.deployment.funding check", (timer.parent / "monte-funding-health.service").read_text())
        unit = (out / "systemd/monte-funding-sync.service").read_text()
        self.assertLess(unit.index("ExecStartPre="), unit.index("ExecStart="))
        self.assertIn("monte.deployment.funding collect", unit)
        refresh = shlex.split(unit.split("ExecStartPre=")[1].splitlines()[0])
        markets = self.root / "funding-sync.json"
        env = dict(os.environ, PYTHONPATH=str(REPO / "src"), MARKET_DATA_RECORDED_INSTRUMENTS=str(markets))

        def sync():
            subprocess.run(refresh, env=env, check=True)
            return json.loads(markets.read_text())["instruments"]

        def publish(colo, ids):
            bundle = self.root / colo
            folder = bundle / "etc/recorded-instruments"
            if not folder.exists():
                config = DeploymentConfig.from_dict(
                    dict(
                        settings,
                        colo=colo,
                        recorded_instruments_dir=str(folder),
                        recorders=[
                            dict(
                                name="swaps",
                                binary="okx_recorder",
                                instruments=[dict(inst_id="BTC-USDT-SWAP")],
                                extra_env={"OKX_CATEGORY": "perp"},
                            )
                        ],
                    )
                )
                generate_deployment(config, bundle)
            (folder / "swaps.json").write_text(json.dumps({"instruments": [dict(inst_id=i) for i in ids]}))
            script = (bundle / "bin/monte-catalog-upload.sh").read_text()
            line = next(line for line in script.splitlines() if "funding publish" in line)
            subprocess.run(["bash", "-ec", line], check=True, env=dict(env, REMOTE=settings["rclone_remote"]))

        btc = dict(venue="OKX", native="BTC-USDT-SWAP")
        eth = dict(venue="OKX", native="ETH-USDT-SWAP")
        publish("fal", [btc["native"]])
        self.assertEqual(sync(), [btc])
        publish("tok", [btc["native"]])
        publish("fal", [btc["native"], eth["native"]])
        self.assertEqual(sync(), [btc, eth])
        publish("fal", ["BTC-USDT"])
        self.assertEqual(sync(), [btc])
        publish("tok", ["BTC-USDT"])
        self.assertEqual(sync(), [])

        saved = markets.read_bytes()
        next((self.root / "archive").rglob("*.json")).write_text("invalid")
        result = subprocess.run(refresh, env=env, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(markets.read_bytes(), saved)

    def test_registered_perpetuals_match_prefetch(self):
        from monte.deployment.funding import registered_markets
        from monte.market_data.funding import FUNDING_VENUES, funding_instruments

        examples = {
            "AFPERPS": ({"clearing_house_id": "0x" + "a" * 64}, "0x" + "a" * 64, "BTCUSDCP"),
            "ATLAS": ({"market_id": 4294967297}, "4294967297", "BTCUSDTP"),
            "BASED": ({"category": "perp", "symbol": "BTCUSDT"}, "BTCUSDT", "BTCUSDTP"),
            "BITGET": ({"category": "perp", "symbol": "BTCUSDT"}, "BTCUSDT", "BTCUSDTP"),
            "CDC": ({"instrument_name": "BTCUSD-PERP"}, "BTCUSD-PERP", "BTCUSDP"),
            "EXTENDED": ({"market": "BTC-USD"}, "BTC-USD", "BTCUSDCP"),
            "GATE": ({"category": "perp", "symbol": "BTC_USDT"}, "BTC_USDT", "BTCUSDTP"),
            "HELLOTRADE": ({"native_id": "BTC"}, "BTC", "BTCUSDCP"),
            "KALSHI": ({"category": "perp", "ticker": "KXBTCPERP"}, "KXBTCPERP", "PERP.BTCUSDP"),
            "KUCOIN": ({"category": "perp", "symbol": "XBTUSDTM"}, "XBTUSDTM", "BTCUSDTP"),
            "LIGHTER": ({"market_index": 4097}, "4097", "PRLUSDCP"),
            "OKX": ({"inst_id": "BTC-USDT-SWAP"}, "BTC-USDT-SWAP", "BTCUSDTP"),
            "QFEX": ({"symbol": "AAPL-USD"}, "AAPL-USD", "AAPLUSDP"),
            "TRAVIX": ({"symbol": "BTC-USDC"}, "BTC-USDC", "BTCUSDCP"),
        }
        self.assertEqual(set(examples) | {"BINANCE", "BYBIT", "HYPERLIQUID"}, FUNDING_VENUES)
        recorders = [
            dict(
                binary="aftermath_perps_recorder" if venue == "AFPERPS" else f"{venue.lower()}_recorder",
                instruments=[item],
            )
            for venue, (item, _, _) in examples.items()
        ]
        for venue, spot in [
            ("atlas", {"market_id": 1}),
            ("okx", {"inst_id": "BTC-USDT"}),
            ("kalshi", {"category": "event", "ticker": "KXTESTP"}),
            ("cdc", {"instrument_name": "BTC_USD"}),
            ("extended", {"market": "BTCSPOT-USD"}),
            ("gate", {"category": "spot", "symbol": "BTC_USDT"}),
        ]:
            recorders.append(dict(binary=f"{venue}_recorder", instruments=[spot]))
        sources = []
        for index, recorder in enumerate(recorders):
            path = self.root / f"{index}.json"
            path.write_text(json.dumps({"instruments": recorder["instruments"]}))
            sources.append((recorder["binary"], path))
        self.assertEqual(
            json.loads(registered_markets(sources))["instruments"],
            [dict(venue=v, native=native) for v, (_, native, _) in examples.items()],
        )
        ids = [f"{v}.{symbol}" for v, (_, _, symbol) in examples.items()]
        payload = dict(
            include_funding=True,
            simulators=[dict(instrument=name) for name in ids + ["KALSHI.KXTESTP", "LIGHTER.ETHUSDC", "OKX.BTCUSDT"]],
        )
        self.assertEqual(funding_instruments(payload), ids)

    def test_new_funding_streams_are_cataloged(self):
        from monte.market_data.catalog import segment_from_path

        day = self.start // DAY * DAY
        for prefix, native, instrument in [
            ("atlas/perp", "4294967297", "ATLAS.BTCUSDTP"),
            ("lighter/perp", "1", "LIGHTER.BTCUSDCP"),
            ("okx/swap", "BTC-USDT-SWAP", "OKX.BTCUSDTP"),
            ("qfex", "AAPL-USD", "QFEX.AAPLUSDP"),
            ("kalshi/perp", "KXBTCPERP", "KALSHI.PERP.BTCUSDP"),
            ("hellotrade", "BTC", "HELLOTRADE.BTCUSDCP"),
            ("travix", "BTC-USDC", "TRAVIX.BTCUSDCP"),
        ]:
            path = self.root / f"{prefix}/funding/{native}/2026/10/22/{day}_{day + DAY}.avro"
            path.parent.mkdir(parents=True)
            path.write_bytes(_avro_header({"market_definition": json.dumps({"instrument": instrument}).encode()}))
            segment = segment_from_path(self.root, path, closed_only=True)
            self.assertEqual(segment.partition.instrument_id, instrument)
            self.assertEqual(segment.source_stream, "funding")

    def test_local_prefetch_only_on_missing_coverage(self):
        from unittest.mock import patch

        with patch("monte.market_data.funding.prefetch_funding") as fetch:

            def populate(payload, _env, _repo):
                self.assertEqual(payload["simulator"]["instrument"], ID)
                self.segment([])
                return True

            fetch.side_effect = populate
            self.assertEqual(self.simulate()["funding_quote"], 0.0)
            self.assertEqual(self.simulate()["funding_quote"], 0.0)
            fetch.assert_called_once()

    def test_prefetch_only_simulated_perps_from_univ(self):
        from monte.signal_sampling.historical_research import (
            RemoteHistoricalResearchClient,
            RemoteHistoricalResearchConfig,
        )

        client = RemoteHistoricalResearchClient(
            RemoteHistoricalResearchConfig(host="example", colo="tok", fallback_colos=("trds",))
        )
        self.config.pop("funding_root")
        self.config.pop("simulator")
        self.config["simulators"] = [
            {"instrument": name} for name in [ID, "BINANCE.BTCUSDT", "BYBIT.ETHGBP", "HYPERLIQUID.OUTCOME.1P"]
        ]
        (command,) = client._funding_prefetch_commands(self.config, True)
        self.assertIn("--funding", command)
        self.assertIn("--colo univ", command)
        self.assertIn("/data/market_data/univ", command)
        self.assertIn("--instrument " + ID, command)
        self.assertEqual(command.count("--instrument "), 1)
        self.assertNotIn("trds", command)
        self.config["include_funding"] = False
        self.assertEqual(client._funding_prefetch_commands(self.config, True), [])

    def match_on_venue_time(self, response_ms):
        model = self.config["simulator"]["latency_model"]
        model.pop("fill_delta_vs_md_ms", None)
        model.update(type="constant_venue", response_ms=response_ms)

    def test_funding_includes_executed_fill_before_delivery(self):
        # The first buy executes 266 ms into this recording.
        self.config.update(starting_positions={}, end_ns=self.start + 500_000_000)
        fills = self.root / "fills.csv"
        self.config["output"]["fills_csv"] = str(fills)
        self.segment([(self.start + ms * 1_000_000, 0.001, 100000.0) for ms in (265, 267, 280)])
        for delay in (0, 5):
            with self.subTest(delay=delay):
                self.match_on_venue_time(response_ms=delay)
                self.assertAlmostEqual(self.simulate()["funding_quote"], -0.2)
                with fills.open() as f:
                    fill = next(csv.DictReader(f))
                self.assertEqual(int(fill["timestamp"]), self.start + (266 + delay) * 1_000_000)

        self.config.pop("output")
        strategy = self.config.pop("strategy_path")
        self.config["strategy_cases"] = [
            {"name": name, "strategy_path": strategy, "starting_positions": {ID: position}}
            for name, position in [("flat", 0.0), ("long", 0.001)]
        ]
        cases = self.simulate()["strategies"]
        self.assertAlmostEqual(cases["flat"]["funding_quote"], -0.2)
        self.assertAlmostEqual(cases["long"]["funding_quote"], -0.5)

    def test_snapshot_upload_prefetch_and_finalization(self):
        from unittest.mock import patch
        from monte.deployment.funding import collect
        from monte.market_data.funding import OPEN_PREFIX, prefetch_range
        from monte.market_data.sync import ObjectStore
        import sys

        day = self.start // DAY * DAY
        self.segment([(self.time, 0.001, 100000.0)], through=self.config["end_ns"])
        source = next((self.root / "univ").rglob("*.avro")).rename(self.root / "open.avro")
        report = dict(
            instrument=ID, snapshot=str(source), checked_from=day, through=self.config["end_ns"], withheld=[]
        )
        binary = self.root / "collector"
        binary.write_text(f"#!{sys.executable}\nprint({json.dumps(report)!r})\n")
        binary.chmod(0o755)
        rclone = self.root / "rclone"
        rclone.write_text(f"""#!{sys.executable}
import sys, shutil
from pathlib import Path
cmd, src, dest, *args = sys.argv[1:]
assert cmd == "copy"
if "--files-from-raw" in args:
    names = Path(args[args.index("--files-from-raw")+1]).read_text().splitlines()
    assert names == ["{ID}.avro"]
    for name in names:
        shutil.copy(Path(src) / name, dest)
else:
    assert "--ignore-times" in args
    shutil.copytree(src, dest, dirs_exist_ok=True)
""")
        rclone.chmod(0o755)
        remote = str(self.root / "archive")
        status = self.root / "status.json"
        with patch("monte.deployment.funding.time.time_ns", return_value=self.config["end_ns"]):
            collect(str(binary), str(rclone), remote, status)
        self.assertTrue((Path(remote) / OPEN_PREFIX / f"{ID}.avro").exists())
        self.assertFalse(json.loads(status.read_text())["failed"])
        with patch("monte.market_data.funding.time.time_ns", return_value=self.start):
            prefetch_range(
                instruments=[ID],
                start=self.start,
                end=self.config["end_ns"],
                market_data_root=self.root / "univ",
                catalog_root=self.root / "catalog",
                store=ObjectStore.for_colo(remote, "univ"),
                rclone_bin=str(rclone),
            )
        cached = self.root / "univ/.funding-open" / f"{ID}.avro"
        self.assertEqual(cached.read_bytes(), source.read_bytes())
        # The fixture day has ended. A previously sufficient rolling copy
        # must force a retry for the finalized day, even for a short window.
        self.simulate("missing finalized funding")

        def finalize(*_):
            self.segment([(self.time, 0.0001, 100000.0)])
            return True

        with patch("monte.market_data.funding.prefetch_funding", side_effect=finalize) as fetch:
            self.assertEqual(self.simulate()["funding_quote"], -10.0)
            fetch.assert_called_once()

    def test_failed_sync_and_missing_status_fail_health_check(self):
        import subprocess
        from unittest.mock import patch
        from monte.deployment import funding_health
        from monte.deployment.funding import collect

        path = self.root / "status.json"
        with patch.object(funding_health, "STATUS", path):
            with self.assertRaisesRegex(SystemExit, "no funding sync report"):
                funding_health.check()
            with self.assertRaises(subprocess.CalledProcessError), patch("sys.stderr"):
                collect("/bin/false", "rclone", str(self.root / "archive"), path)
            with self.assertRaisesRegex(SystemExit, "collection or upload failed"):
                funding_health.check()

    def test_health_tracks_gaps_across_incremental_runs(self):
        from monte.deployment.funding_health import issues, update_status, HOUR

        path = self.root / "status.json"
        report = dict(instrument=ID, snapshot=None, through=DAY, checked_from=0, withheld=[DAY])
        status = update_status(path, [report], False, DAY)
        self.assertIn("overdue", issues(status, DAY)[0])
        report.update(snapshot="open", through=2 * DAY, checked_from=2 * DAY, withheld=[])
        status = update_status(path, [report], False, 2 * DAY)
        self.assertIn("persistent", issues(status, 2 * DAY)[0])
        status = update_status(path, [], True, 2 * DAY)
        self.assertEqual(len(issues(status, 2 * DAY)), 2)
        report.update(checked_from=DAY)
        status = update_status(path, [report], False, 2 * DAY)
        self.assertFalse(issues(status, 2 * DAY))
        self.assertIn("two hours", issues(status, 2 * DAY + 2 * HOUR)[0])

    def test_health_check_stops_failing_on_old_gaps(self):
        from monte.deployment.funding_health import issues, older_gaps, update_status

        path = self.root / "status.json"
        first = 20_000 * DAY
        second = first + 4 * DAY
        report = dict(instrument=ID, snapshot="open", through=first + 8 * DAY, checked_from=0)
        reports = [report | dict(withheld=[first, second])]
        status = update_status(path, reports, False, first + 5 * DAY)
        self.assertIn(f"['{first}', '{second}']", issues(status, first + 6 * DAY)[0])
        self.assertIsNone(older_gaps(status, first + 6 * DAY))
        # The first gap is now a week old. The second still needs attention.
        self.assertIn(f"['{second}']", issues(status, first + 8 * DAY)[0])
        self.assertIn("1 older funding days remain", older_gaps(status, first + 8 * DAY))
        # A new failure is still reported once every gap is old.
        status["updated_ns"] = now = second + 8 * DAY
        self.assertEqual(issues(status, now), [])
        status["failed"] = True
        self.assertEqual(issues(status, now), ["funding collection or upload failed"])

    def test_settlement_at_start_with_venue_clock(self):
        self.match_on_venue_time(response_ms=5)
        self.segment([(self.start, -0.0001, 100000.0)])
        self.assertEqual(self.simulate()["funding_quote"], 10.0)

    def test_recorded_funding_for_a_window_between_settlements(self):
        root = REPO / "tests/fixtures/funding/univ"
        summary = build_catalog(market_data_root=root, catalog_root=self.root / "catalog")
        self.assertEqual(summary.cataloged_segments, 3)
        self.config["funding_root"] = str(root)
        self.assertEqual(self.simulate()["funding_quote"], 0.0)
