from __future__ import annotations

from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
import csv
import os
import json
import math
import shutil
from pathlib import Path
from dataclasses import replace
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest import mock
from typing import Any

from monte.fitting import load_signal
from monte.signal_sampling import (
    BookSampler,
    SignalSampling,
    SignalSamplingSpec,
    TradeSampler,
)
from monte.signals import Constant, Microprice, Midpoint, Now, Signal, TimeLag
from monte.strategy import (
    Aggressor,
    ConstantReceive,
    ConstantVenue,
    LevelQueueModel,
    LinearProjector,
    PendleFrontQueue,
    PowerQueue,
    Quoter,
    RecordedVenue,
    RiskAverseQueue,
    SimulationCase,
    SIMULATION_CSVS,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulation,
    StrategySimulationBatch,
    TradingHours,
)
from monte.strategy.simulation import run_strategy_simulation_binary
from tests.fixtures.market_data.external.generate_synthetic import (
    _book_snapshot,
    _canonical_row,
    _write_avro_ocf,
)
from tests.simulator_latency import receive_latency, venue_latency


class StrategySimulationTests(unittest.TestCase):
    FIXTURES = Path(__file__).parent / "fixtures"
    REPO_ROOT = Path(__file__).resolve().parents[1]
    START_NS = 1_796_396_400_000_000_000
    END_NS = 1_796_397_299_000_000_000
    KURU_COINBASE_PAUSE_START_NS = 1_782_694_800_000_000_000

    @staticmethod
    def regenerating() -> bool:
        """Overwrite simulation fixtures instead of comparing against them.

        Inline assertions on fill counts, positions and PnL still run against
        the regenerated numbers, so a behavior change still has to be read and
        explained rather than silently absorbed.
        """
        return os.environ.get("REGENERATE_SIMULATION_FIXTURES") == "1"

    def assert_matches_fixture(self, tmp_path: Path, expected_dir: Path, name: str) -> None:
        self.assert_matches_path(tmp_path / name, expected_dir / name)

    def assert_matches_path(self, produced_path: Path, expected_path: Path) -> None:
        produced = produced_path.read_text()
        if self.regenerating():
            expected_path.write_text(produced)
            return
        self.assertEqual(
            produced,
            expected_path.read_text(),
            f"{expected_path.parent.name}/{expected_path.name}",
        )

    @staticmethod
    def read_responses_and_fills(directory: Path) -> list[dict[str, str]]:
        """A run's responses and fills, which it writes to separate files, in
        timestamp order; at one timestamp, responses come before fills."""
        rows: list[dict[str, str]] = []
        for name in ("responses.csv", "fills.csv"):
            with (directory / name).open() as handle:
                rows.extend(csv.DictReader(handle))
        return sorted(rows, key=lambda row: int(row["timestamp"]))

    @staticmethod
    def write_json_fixture(path: Path, produced: dict) -> None:
        """Rewrite only when the content moved, so reformatting never shows up
        in a diff as if it were a behavior change.

        Keys are sorted, which is the order the committed fixtures are in: the
        binary emits them in struct order, and regenerating in that order would
        reshuffle every fixture it touches and bury the values that moved.
        """
        if path.exists() and json.loads(path.read_text()) == produced:
            return
        path.write_text(json.dumps(produced, indent=2, sort_keys=True) + "\n")

    PNL_REGRESSION_FLOOR = -1000.0

    def assert_pnl_above_regression_floor(self, produced: dict, label: str) -> None:
        pnl = produced.get("pnl")
        if isinstance(pnl, (int, float)) and not isinstance(pnl, bool):
            self.assertGreater(
                pnl,
                self.PNL_REGRESSION_FLOOR,
                f"{label} PnL regressed to {pnl} (<= {self.PNL_REGRESSION_FLOOR}); "
                "inspect actions/responses/fills/states and call this out explicitly",
            )

    def assert_matches_json(self, produced_stdout: str, expected_path: Path) -> None:
        produced = json.loads(produced_stdout)
        self.assert_pnl_above_regression_floor(
            produced, f"{expected_path.parent.name}/{expected_path.name}"
        )
        if self.regenerating():
            self.write_json_fixture(expected_path, produced)
            return
        self.assertEqual(produced, json.loads(expected_path.read_text()))

    @contextmanager
    def run_simulation_fixture(
        self, expected_dir: Path, expected_config: dict[str, Any], cargo: str
    ) -> Iterator[tuple[Path, dict[str, Any]]]:
        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config = dict(expected_config)
            config["market_data_root"] = str(self.FIXTURES / "market_data")
            config["output"] = {
                "actions_csv": str(tmp_path / "actions.csv"),
                "responses_csv": str(tmp_path / "responses.csv"),
                "states_csv": str(tmp_path / "states.csv"),
                "fills_csv": str(tmp_path / "fills.csv"),
            }
            config_path = tmp_path / "simulation.json"
            config_path.write_text(
                json.dumps(config, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            shutil.copyfile(expected_dir / "strategy.json", tmp_path / "strategy.json")

            completed = run_strategy_simulation_binary(
                config_path, self.REPO_ROOT, cargo=cargo
            )
            self.assertEqual(
                completed.returncode,
                0,
                "strategy simulation failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}",
            )

            expected_result = self.load_result_fixture(expected_dir, completed.stdout)
            self.assert_summary_pnl_identity(expected_result)
            yield tmp_path, expected_result

    def assert_simulation_csvs(self, tmp_path: Path, expected_dir: Path) -> None:
        for name in SIMULATION_CSVS:
            self.assert_matches_fixture(tmp_path, expected_dir, f"{name}.csv")

    def load_result_fixture(
        self, expected_dir: Path, produced_stdout: str, name: str = "result.json"
    ) -> dict:
        produced = json.loads(produced_stdout)
        path = expected_dir / name
        self.assert_pnl_above_regression_floor(produced, f"{expected_dir.name}/{name}")
        if self.regenerating():
            self.write_json_fixture(path, produced)
            return produced
        expected = json.loads(path.read_text())
        self.assertEqual(produced, expected)
        return expected

    def assert_summary_pnl_identity(self, summary: dict[str, object]) -> None:
        self.assertEqual(
            set(summary), {"num_actions", "pnl", "max_drawdown", "closed_usd", "instr_stats"}
        )
        self.assertIsInstance(summary["max_drawdown"], (int, float))
        self.assertGreaterEqual(summary["max_drawdown"], 0.0)
        instr_stats = summary["instr_stats"]
        self.assertIsInstance(instr_stats, dict)
        expected_stat_fields = {
            "ending_position",
            "num_fills",
            "volume",
            "pass_volume",
            "aggr_volume",
            "fills_by_category",
            "num_submit_attempts",
            "num_submit_rejects",
            "num_submit_successes",
            "num_cancel_attempts",
            "num_cancel_rejects",
            "num_cancel_successes",
            "min_position",
            "max_position",
            "ending_mark_price",
        }
        mark_value = sum(
            stats["ending_position"] * stats["ending_mark_price"]
            for stats in instr_stats.values()
        )
        for stats in instr_stats.values():
            # Both on a level venue, neither elsewhere.
            book_cross_fields = {"num_book_cross_fills", "book_cross_volume"}
            self.assertIn(book_cross_fields & set(stats), (set(), book_cross_fields))
            self.assertEqual(set(stats) - book_cross_fields, expected_stat_fields)
            self.assertGreaterEqual(
                stats["num_submit_attempts"],
                stats["num_submit_successes"] + stats["num_submit_rejects"],
            )
            self.assertGreaterEqual(
                stats["num_cancel_attempts"],
                stats["num_cancel_successes"] + stats["num_cancel_rejects"],
            )
            self.assertAlmostEqual(
                stats["pass_volume"] + stats["aggr_volume"],
                stats["volume"],
            )
            categories = stats["fills_by_category"]
            self.assertEqual(
                sum(fills["num_fills"] for fills in categories.values()), stats["num_fills"]
            )
            for total, names in (
                ("pass_volume", ("passive_not_canceling", "passive_canceling")),
                ("aggr_volume", ("aggressive_gtc", "aggressive_ioc")),
            ):
                self.assertAlmostEqual(
                    sum(categories[name]["volume"] for name in names), stats[total]
                )
        self.assertAlmostEqual(summary["closed_usd"] + mark_value, summary["pnl"])

    def test_lighter_order_entry_mode(self) -> None:
        config = SimulatorConfig("LIGHTER.BTCUSDCP", receive_latency(15))
        self.assertNotIn("order_entry_mode", config.to_dict())
        split = replace(config, order_entry_mode="split_maker_taker")
        self.assertEqual(split.to_dict()["order_entry_mode"], "split_maker_taker")

    def test_latency_models_serialize_with_their_clock(self) -> None:
        request = dict(alo_submit_ms=0, non_alo_submit_ms=500, cancel_ms=4)
        for model, expected in (
            (
                ConstantReceive(**request),
                {"type": "constant_receive", **request, "fill_delta_vs_md_ms": 0},
            ),
            (
                ConstantVenue(**request, response_ms=0),
                {"type": "constant_venue", **request, "response_ms": 0},
            ),
        ):
            self.assertEqual(
                SimulatorConfig("QFEX.AAPLUSDP", model).to_dict(),
                {
                    "instrument": "QFEX.AAPLUSDP",
                    "latency_model": expected,
                },
            )

    def test_latency_models_need_every_latency_even_when_zero(self) -> None:
        request = dict(alo_submit_ms=0, non_alo_submit_ms=0, cancel_ms=0)
        for model, fields in (
            (ConstantReceive, request),
            (ConstantVenue, {**request, "response_ms": 0}),
        ):
            for name in fields:
                with self.subTest(model=model, name=name), self.assertRaisesRegex(TypeError, name):
                    model(**{key: value for key, value in fields.items() if key != name})
        with self.assertRaisesRegex(TypeError, "response_ms"):
            ConstantReceive(**request, response_ms=0)  # type: ignore[call-arg]

    def test_simulator_needs_a_latency_model(self) -> None:
        with self.assertRaisesRegex(TypeError, "latency_model"):
            SimulatorConfig("KURU2.MONUSDC")  # type: ignore[call-arg]
        with self.assertRaisesRegex(TypeError, "must be a ConstantReceive, ConstantVenue or RecordedVenue"):
            SimulatorConfig("KURU2.MONUSDC", 400)  # type: ignore[arg-type]
        for name in ("submit_latency_ms", "cancel_latency_to_md_ms", "clock", "modify_latency_ms"):
            with self.assertRaisesRegex(TypeError, name):
                SimulatorConfig("KURU2.MONUSDC", receive_latency(0), **{name: 0})

    def test_recorded_latency_reads_csv_and_serializes(self) -> None:
        fallbacks = {"fallback_alo_submit_ms": 0, "fallback_non_alo_submit_ms": 45}
        with TemporaryDirectory() as directory:
            path = Path(directory) / "latency.csv"
            path.write_text(
                "leg,departure_ns,latency_ns\n"
                "cancel,20,7\nresponse,10,3\ncancel,10,5\n"
            )
            model = RecordedVenue.from_csv(path, **fallbacks)
            with self.assertRaisesRegex(ValueError, "no alo_submit samples, so set fallback_alo"):
                RecordedVenue.from_csv(path)
            path.write_text("leg,departure_ns,latency_ns\nmodify,20,7\n")
            with self.assertRaisesRegex(ValueError, "2: leg must be one of .*'modify'"):
                RecordedVenue.from_csv(path)
            path.write_text("leg,latency_ns,departure_ns\ncancel,20,7\n")
            with self.assertRaisesRegex(ValueError, "columns must be leg,departure_ns,latency_ns"):
                RecordedVenue.from_csv(path)
        self.assertEqual(
            SimulatorConfig("BYBIT.BTCUSDTP", model).to_dict()["latency_model"],
            {
                "type": "recorded_venue",
                "cancel": [[10, 5], [20, 7]],
                "response": [[10, 3]],
                **fallbacks,
            },
        )
        with self.assertRaisesRegex(ValueError, "no samples; use ConstantVenue"):
            RecordedVenue(**fallbacks, fallback_cancel_ms=0, fallback_response_ms=0)

    def test_raw_simulation_rejects_missing_cancel_latency(self) -> None:
        if shutil.which("cargo") is None and not os.environ.get("MONTE_STRATEGY_SIMULATION_BINARY"):
            self.skipTest("cargo is required to run the Rust simulation backend")
        with TemporaryDirectory() as directory:
            root = Path(directory)
            simulation = self._simulation(SimulationOutput(root))
            simulation.strategy_json_path.write_text(simulation.strategy.to_json())
            payload = simulation.to_dict()
            del payload["simulator"]["latency_model"]["cancel_ms"]
            config = root / "simulation.json"
            config.write_text(json.dumps(payload))
            result = run_strategy_simulation_binary(config, self.REPO_ROOT)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("cancel_ms", result.stderr)

    def test_strategy_simulation_serializes_runtime_spec(self) -> None:
        simulation = self._simulation(SimulationOutput(Path("/tmp"), {"fills", "states"}))

        payload = simulation.to_dict()

        self.assertEqual(payload["market_data_root"], str(self.FIXTURES / "market_data"))
        self.assertEqual(payload["strategy_path"], "/tmp/strategy.json")
        self.assertNotIn("strategy", payload)
        self.assertNotIn("prod_strategy_id", simulation.strategy.to_dict())
        self.assertEqual(
            payload["output"],
            {
                "fills_csv": "/tmp/fills.csv",
                "states_csv": "/tmp/states.csv",
                "summary_json": "/tmp/summary.json",
            },
        )
        self.assertEqual(payload["instruments"], ["KURU2.MONUSDC", "COINBASE.MONUSD"])
        self.assertEqual(
            payload["simulator"],
            {
                "instrument": "KURU2.MONUSDC",
                "latency_model": receive_latency(0).to_dict(),
            },
        )
        self.assertEqual(payload["tick_sizes"], {"KURU2.MONUSDC": 0.000001})
        self.assertNotIn("pnl_mark_signal", payload)
        self.assertEqual(
            simulation.strategy.to_dict()["pnl_mark_signal"],
            "Midpoint:28a51140ae0ab274",
        )
        self.assertEqual(
            SimulatorConfig("LIGHTER.BTCUSDCP", receive_latency(0), account_type="standard").to_dict()[
                "account_type"
            ],
            "standard",
        )
        self.assertNotIn("account_type", SimulatorConfig("LIGHTER.BTCUSDCP", receive_latency(0)).to_dict())

    def test_level_queue_model_is_written_with_its_own_parameters(self) -> None:
        def payload(model: LevelQueueModel | None) -> dict:
            return SimulatorConfig(
                "BYBIT.BTCUSDTP", receive_latency(0), level_queue_model=model
            ).to_dict()

        self.assertNotIn("level_queue_model", payload(None))
        for model, expected in (
            (PowerQueue(), {"type": "power", "cancel_ahead_exponent": 2.0}),
            (
                PowerQueue(cancel_ahead_exponent=3.0),
                {"type": "power", "cancel_ahead_exponent": 3.0},
            ),
            (RiskAverseQueue(), {"type": "risk_averse"}),
            (PendleFrontQueue(), {"type": "pendle_front"}),
        ):
            self.assertEqual(payload(model)["level_queue_model"], expected)
        with self.assertRaisesRegex(TypeError, "RiskAverseQueue or PendleFrontQueue"):
            payload("risk_averse")  # type: ignore[arg-type]
        for exponent in (0.0, -1.0, float("nan"), float("inf"), True):
            with self.assertRaisesRegex(ValueError, "cancel_ahead_exponent"):
                PowerQueue(cancel_ahead_exponent=exponent)

    def test_book_cross_fills_can_be_turned_off(self) -> None:
        """Fills from the book moving through our quotes, with no trade, are
        counted in the summary, and gone with the setting off, alone and in a
        batch."""
        traded = "BYBIT.BTCUSDTP"
        on = SimulatorConfig(traded, receive_latency(50))
        off = replace(on, fill_on_book_cross=False)
        self.assertNotIn("fill_on_book_cross", on.to_dict())
        self.assertIs(off.to_dict()["fill_on_book_cross"], False)
        with self.assertRaisesRegex(TypeError, "fill_on_book_cross must be a bool"):
            replace(on, fill_on_book_cross=0)  # type: ignore[arg-type]

        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")
        fixture = self.FIXTURES / "simulations/bybit_btcusdtp_2026-10-26_023020_023120"
        window = json.loads((fixture / "simulation.json").read_text())
        midpoint = Midpoint(traded)
        strategy = Strategy(
            actors=[
                Quoter(
                    valuation=midpoint,
                    instrument=traded,
                    quantity=0.01,
                    iterations_widen=5,
                    iterations_max=10,
                    baseline_edge_bps=0,
                    prop_skew_entry=0,
                    prop_skew_exit=0,
                    prop_maintain=0,
                )
            ],
            pnl_mark_signal=midpoint,
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1000},
        )
        with TemporaryDirectory() as tmp:
            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase(
                        name, strategy, SimulationOutput(Path(tmp, name)), simulator=simulator
                    )
                    for name, simulator in (("on", on), ("off", off))
                ],
                market_data_root=self.FIXTURES / "market_data",
                start_ns=window["start_ns"],
                end_ns=window["end_ns"],
                simulator=on,
                instruments=[traded],
                tick_sizes=window["tick_sizes"],
                config_json=Path(tmp, "simulation.json"),
            )
            strategies = batch.run(self.REPO_ROOT, cargo=cargo).summary["strategies"]
            alone = replace(
                batch, cases=batch.cases[1:], config_json=Path(tmp, "alone.json")
            ).run(self.REPO_ROOT, cargo=cargo)
        self.assertEqual(alone.summary, strategies["off"])
        crossed, traded_only = (
            strategies[name]["instr_stats"][traded] for name in ("on", "off")
        )
        self.assertGreater(crossed["num_book_cross_fills"], 0)
        self.assertLess(crossed["num_book_cross_fills"], crossed["num_fills"])
        self.assertLess(crossed["book_cross_volume"], crossed["volume"])
        self.assertGreater(traded_only["num_fills"], 0)
        self.assertEqual(traded_only["num_book_cross_fills"], 0)
        self.assertEqual(traded_only["book_cross_volume"], 0)

    def test_level_queue_models_change_when_a_quote_fills(self) -> None:
        """The more cancels a model takes from ahead of our quotes, the sooner
        trades at their price reach them."""
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        fixture = self.FIXTURES / "simulations/bybit_btcusdtp_2026-10-26_023020_023120"
        window = json.loads((fixture / "simulation.json").read_text())
        traded = "BYBIT.BTCUSDTP"
        midpoint = Midpoint(traded)
        strategy = Strategy(
            actors=[
                Quoter(
                    valuation=midpoint,
                    instrument=traded,
                    quantity=0.01,
                    iterations_widen=5,
                    iterations_max=10,
                    # Quotes that follow the touch, so many fills wait on the
                    # quantity ahead instead of a trade through their price.
                    baseline_edge_bps=0,
                    prop_skew_entry=0,
                    prop_skew_exit=0,
                    prop_maintain=0,
                )
            ],
            pnl_mark_signal=midpoint,
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1000},
        )

        def num_fills(model: LevelQueueModel | None) -> int:
            with TemporaryDirectory() as tmp:
                result = StrategySimulation(
                    strategy=strategy,
                    market_data_root=self.FIXTURES / "market_data",
                    start_ns=window["start_ns"],
                    end_ns=window["end_ns"],
                    output=SimulationOutput(Path(tmp)),
                    simulator=SimulatorConfig(
                        traded, receive_latency(5), level_queue_model=model
                    ),
                    instruments=[traded],
                    tick_sizes=window["tick_sizes"],
                ).run(self.REPO_ROOT, cargo=cargo)
            return result.summary["instr_stats"][traded]["num_fills"]

        default = num_fills(None)
        self.assertEqual(num_fills(PowerQueue()), default)
        self.assertGreater(num_fills(PowerQueue(cancel_ahead_exponent=0.5)), default)
        self.assertLess(num_fills(RiskAverseQueue()), default)

    def test_a_relative_output_directory_starts_at_the_callers(self) -> None:
        """The binary runs in the repository, where the same relative path can
        hold an earlier run."""
        new = self._simulation(SimulationOutput(Path("runs/a")), baseline_edge_bps=5)
        shared = ("market_data_root", "start_ns", "end_ns", "simulator", "tick_sizes")
        batch = StrategySimulationBatch(
            cases=[SimulationCase("only", new.strategy, new.output)],
            **{name: getattr(new, name) for name in shared},
        )

        def binary(command: list[str], *, cwd: Path, **_: Any) -> subprocess.CompletedProcess[str]:
            """Answers with the strategy its config names."""
            config_path = Path(cwd, command[-1])
            config = json.loads(config_path.read_text())
            case = config.get("strategy_cases", [config])[0]
            strategy = (config_path.parent / case["strategy_path"]).read_text()
            Path(cwd, case["output"]["summary_json"]).write_text(strategy)
            return subprocess.CompletedProcess(command, 0, strategy, "")

        self.addCleanup(os.chdir, os.getcwd())
        for run in (new, batch):
            with (
                self.subTest(type(run).__name__),
                TemporaryDirectory() as tmp,
                mock.patch("subprocess.run", binary),
            ):
                caller, repo = Path(tmp, "caller"), Path(tmp, "repo")
                caller.mkdir()
                self._simulation(SimulationOutput(repo / "runs/a")).run(repo)
                os.chdir(caller)
                self.assertEqual(run.run(repo).summary, new.strategy.to_dict())
                summary = json.loads((caller / "runs/a/summary.json").read_text())
                self.assertEqual(summary, new.strategy.to_dict())
                os.chdir(self.REPO_ROOT)

    def test_simulation_fee_overrides_belong_to_the_spec(self) -> None:
        simulation = self._simulation(SimulationOutput(Path("/tmp")))
        self.assertNotIn("fees_bps", simulation.to_dict())
        # The archive's `KURU` names the instrument KURU1 names now.
        priced = replace(simulation, fees_bps={"KURU.MONUSDC": {"taker": 0.5}})
        self.assertEqual(priced.to_dict()["fees_bps"], {"KURU1.MONUSDC": {"taker": 0.5}})

    def test_simulation_gas_belongs_to_the_spec(self) -> None:
        simulation = self._simulation(SimulationOutput(Path("/tmp")))
        self.assertNotIn("gas", simulation.to_dict())
        gassed = replace(simulation, gas={"KURU2.MONUSDC": {"priority_fee_gwei": 2}})
        self.assertEqual(
            gassed.to_dict()["gas"], {"KURU2.MONUSDC": {"priority_fee_gwei": 2}}
        )

    def test_simulation_order_quota_belongs_to_the_spec(self) -> None:
        simulation = self._simulation(SimulationOutput(Path("/tmp")))
        self.assertNotIn("order_quota", simulation.to_dict())
        quota = {"KURU2": {"earned_per_quote": 1, "price_quote": 0.0005}}
        self.assertEqual(replace(simulation, order_quota=quota).to_dict()["order_quota"], quota)
        for name in ("KURU.MONUSDC", "KURU1.MONUSDC"):
            quota = {
                "KURU1": {
                    "earned_per_quote": 1,
                    "earned_per_quote_by_instrument": {name: 0.5},
                    "price_quote": 0.0005,
                }
            }
            payload = replace(simulation, order_quota=quota).to_dict()["order_quota"]
            self.assertEqual(
                payload["KURU1"]["earned_per_quote_by_instrument"], {"KURU1.MONUSDC": 0.5}
            )

    def test_fee_overrides_replace_an_instrument_s_default_fees(self) -> None:
        """At zero fees the aggressor fixture pays nothing, and makes what it
        made before fills paid fees: what its 2 bps taker fee costs is all
        that moved its PnL."""
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)
            simulation = replace(
                self._aggressor_simulation(output),
                fees_bps={"KURU2.MONUSDC": {"maker": 0, "taker": 0}},
            )
            result = simulation.run(self.REPO_ROOT, cargo=cargo)
            self.assertEqual(result.summary["instr_stats"]["KURU2.MONUSDC"]["num_fills"], 76)
            self.assertAlmostEqual(
                result.summary["pnl"], -0.8448772071999713 + 0.2466088522
            )
            with output.fills_csv.open() as handle:
                fees = {row["fee_quote"] for row in csv.DictReader(handle)}
            self.assertEqual(fees, {"0"})

    def test_simulation_starting_positions_belong_to_the_spec(self) -> None:
        output = SimulationOutput(Path("/tmp"))
        simulation = self._simulation(output)
        self.assertNotIn("starting_positions", simulation.to_dict())
        self.assertNotIn("size_steps", simulation.to_dict())
        self.assertNotIn("min_order_notionals", simulation.to_dict())
        ruled = replace(
            simulation,
            size_steps={"KURU1.MONUSDC": 1},
            min_order_notionals={"KURU1.MONUSDC": 10},
        ).to_dict()
        self.assertEqual(ruled["size_steps"], {"KURU1.MONUSDC": 1})
        self.assertEqual(ruled["min_order_notionals"], {"KURU1.MONUSDC": 10})

        started = replace(simulation, starting_positions={"KURU1.MONUSDC": 3000})
        self.assertEqual(started.to_dict()["starting_positions"], {"KURU1.MONUSDC": 3000})
        self.assertNotIn("starting_positions", started.strategy.to_dict())
        self.assertNotIn("starting_position", started.strategy.to_dict())
        self.assertEqual(
            SimulationCase(
                "long", started.strategy, output, starting_positions={"KURU1.MONUSDC": 1}
            ).to_dict()["starting_positions"],
            {"KURU1.MONUSDC": 1},
        )
        self.assertNotIn(
            "starting_positions",
            SimulationCase("flat", started.strategy, output).to_dict(),
        )

    def test_a_case_starting_at_its_long_limit_only_quotes_asks(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        with TemporaryDirectory() as tmp:
            root = Path(tmp)

            def output(name: str) -> SimulationOutput:
                return SimulationOutput(root / name, SIMULATION_CSVS)

            flat = self._simulation(output("flat"))
            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase("flat", flat.strategy, output("flat")),
                    # iterations_max 3 of 2000: the Quoter is at its long limit.
                    SimulationCase(
                        "long",
                        flat.strategy,
                        output("long"),
                        starting_positions={"KURU2.MONUSDC": 6000},
                    ),
                ],
                market_data_root=self.FIXTURES / "market_data",
                start_ns=self.START_NS,
                end_ns=self.END_NS,
                simulator=SimulatorConfig("KURU2.MONUSDC", receive_latency(0)),
                instruments=["KURU2.MONUSDC", "COINBASE.MONUSD"],
                tick_sizes={"KURU2.MONUSDC": 0.000001},
                config_json=root / "simulation.json",
            )

            result = batch.run(self.REPO_ROOT, cargo=cargo)

            def submits(name: str) -> list[tuple[str, float]]:
                with (root / name / "actions.csv").open(newline="") as handle:
                    return [
                        (row["side"], float(row["position_instr"]))
                        for row in csv.DictReader(handle)
                        if row["action_type"] == "submit"
                    ]

            flat_submits = submits("flat")
            long_submits = submits("long")
            self.assertEqual(flat_submits[0][1], 0)
            self.assertIn("buy", {side for side, _ in flat_submits})
            # It starts at the limit and bids only once a sell fill takes it
            # below.
            self.assertEqual(long_submits[0], ("sell", 6000))
            self.assertNotIn(
                "buy", {side for side, position in long_submits if position >= 6000}
            )
            self.assertLess(min(position for _, position in long_submits), 6000)
            stats = result.summary["strategies"]["long"]["instr_stats"]["KURU2.MONUSDC"]
            self.assertLess(stats["min_position"], 6000)
            # Each case writes its own summary beside its CSVs.
            for name in ("flat", "long"):
                self.assertEqual(
                    json.loads((root / name / "summary.json").read_text(encoding="utf-8")),
                    result.summary["strategies"][name],
                )

    def test_kuru_crystal_global_position_simulation_serializes(self) -> None:
        valuation = Midpoint("COINBASE.MONUSD")
        projector = LinearProjector(["KURU1.MONUSDC", "CRYSTAL.MONUSDC"], [1, 1])
        common_params = {
            "valuation": valuation,
            "quantity": 1000,
            "iterations_widen": 100,
            "iterations_max": 100,
            "global_iterations_widen": 10,
            "global_iterations_max": 10,
            "prop_skew_global_entry": 0.2,
            "prop_skew_global_exit": 0.1,
            "global_position_projector": projector,
            "prop_skew_entry": 0.1,
            "prop_skew_exit": 0,
            "prop_maintain": 0.1,
            "price_change_mode": "cancel_and_submit",
        }
        strategy = Strategy(
            actors=[
                Quoter(
                    instrument="KURU1.MONUSDC",
                    baseline_edge_bps=3,
                    **common_params,
                ),
                Quoter(
                    instrument="CRYSTAL.MONUSDC",
                    baseline_edge_bps=5,
                    **common_params,
                ),
            ],
            pnl_mark_signal=valuation,
            pnl_monitor_params={
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1000,
                "pnl_mark_resume_delay_seconds": 0,
            },
        )
        simulation = StrategySimulation(
            strategy=strategy,
            market_data_root=self.FIXTURES / "market_data",
            start_ns=self.START_NS,
            end_ns=self.END_NS,
            output=SimulationOutput(Path("/tmp")),
            simulator=[
                SimulatorConfig("KURU1.MONUSDC", receive_latency(0)),
                SimulatorConfig("CRYSTAL.MONUSDC", receive_latency(0)),
            ],
            instruments=["COINBASE.MONUSD", "KURU1.MONUSDC", "CRYSTAL.MONUSDC"],
            tick_sizes={"KURU1.MONUSDC": 0.000001, "CRYSTAL.MONUSDC": 0.000001},
        )

        payload = simulation.to_dict()
        strategy_payload = strategy.to_dict()

        self.assertNotIn("simulator", payload)
        self.assertEqual(
            payload["simulators"],
            [
                {
                    "instrument": "KURU1.MONUSDC",
                    "latency_model": receive_latency(0).to_dict(),
                },
                {
                    "instrument": "CRYSTAL.MONUSDC",
                    "latency_model": receive_latency(0).to_dict(),
                },
            ],
        )
        self.assertEqual(
            strategy_payload["global_position_projectors"],
            [
                {
                    "id": projector.id,
                    "type": "LinearProjector",
                    "instruments": ["KURU1.MONUSDC", "CRYSTAL.MONUSDC"],
                    "weights": [1, 1],
                }
            ],
        )
        self.assertEqual(strategy_payload["actors"][0]["baseline_edge_bps"], 3)
        self.assertEqual(strategy_payload["actors"][1]["baseline_edge_bps"], 5)
        self.assertEqual(
            [
                actor["global_position_projector_output_index"]
                for actor in strategy_payload["actors"]
            ],
            [0, 1],
        )

    def test_kuru2_coinbase_global_position_simulation_runs_end_to_end(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        valuation = Midpoint("COINBASE.MONUSD")
        projector = LinearProjector(["KURU2.MONUSDC", "COINBASE.MONUSD"], [1, 1])
        common_params = {
            "valuation": valuation,
            "quantity": 10000,
            "iterations_widen": 100,
            "iterations_max": 100,
            "global_iterations_widen": 10,
            "global_iterations_max": 10,
            "prop_skew_global_entry": 0.2,
            "prop_skew_global_exit": 0.1,
            "global_position_projector": projector,
            "prop_skew_entry": 0.1,
            "prop_skew_exit": 0,
            "prop_maintain": 0.1,
            "post_only": True,
            "price_change_mode": "cancel_and_submit",
        }
        strategy = Strategy(
            actors=[
                Quoter(
                    instrument="KURU2.MONUSDC",
                    baseline_edge_bps=3,
                    **common_params,
                ),
                Quoter(
                    instrument="COINBASE.MONUSD",
                    baseline_edge_bps=5,
                    **common_params,
                ),
            ],
            pnl_mark_signal=valuation,
            pnl_monitor_params={
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1000,
                "pnl_mark_resume_delay_seconds": 0,
            },
        )
        start_ns = 1_796_396_400_000_000_000
        end_ns = 1_796_396_460_000_000_000
        with TemporaryDirectory() as tmpdir:
            simulation = StrategySimulation(
                strategy=strategy,
                market_data_root=self.FIXTURES / "market_data",
                start_ns=start_ns,
                end_ns=end_ns,
                output=SimulationOutput(Path(tmpdir)),
                simulator=[
                    SimulatorConfig("KURU2.MONUSDC", receive_latency(0)),
                    SimulatorConfig("COINBASE.MONUSD", receive_latency(0)),
                ],
                instruments=["KURU2.MONUSDC", "COINBASE.MONUSD"],
                tick_sizes={"KURU2.MONUSDC": 0.000001, "COINBASE.MONUSD": 0.0001},
                fees_bps={
                    "KURU2.MONUSDC": {"maker": 0, "taker": 0},
                    "COINBASE.MONUSD": {"maker": 0, "taker": 0},
                },
            )
            result = simulation.run(self.REPO_ROOT, cargo=cargo)
            self.assert_summary_pnl_identity(result.summary)
            instr_stats = result.summary["instr_stats"]
            self.assertEqual(set(instr_stats), {"KURU2.MONUSDC", "COINBASE.MONUSD"})
            for instrument in ("KURU2.MONUSDC", "COINBASE.MONUSD"):
                self.assertGreater(instr_stats[instrument]["num_submit_attempts"], 0)
                self.assertGreater(instr_stats[instrument]["num_fills"], 0)
                self.assertGreater(instr_stats[instrument]["pass_volume"], 0)
                self.assertNotEqual(instr_stats[instrument]["ending_position"], 0)
                self.assertEqual(instr_stats[instrument]["aggr_volume"], 0)

    def test_global_reduce_only_aggressor_hedges_a_quoter_on_another_venue(self) -> None:
        """A Quoter fills on KURU2 while an Aggressor on Bybit perps, which only
        reduces the global position, hedges those fills."""
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        quoted, hedge = "KURU2.MONUSDC", "BYBIT.MONUSDTP"
        valuation = Midpoint("COINBASE.MONUSD")
        strategy = Strategy(
            actors=[
                Quoter(
                    valuation=valuation,
                    instrument=quoted,
                    quantity=10_000,
                    iterations_widen=10,
                    iterations_max=10,
                    baseline_edge_bps=2,
                    prop_skew_entry=0,
                    prop_skew_exit=0,
                    prop_maintain=0.2,
                ),
                Aggressor(
                    valuation=Midpoint(hedge),
                    instrument=hedge,
                    quantity=100_000,
                    iterations_max=10,
                    baseline_edge_bps=1,
                    prop_skew_entry=0,
                    prop_skew_exit=0,
                    global_iterations_max=0.1,
                    prop_skew_global_entry=0,
                    prop_skew_global_exit=21,
                    global_position_projector=LinearProjector([quoted, hedge], [1, 1]),
                    global_reduce_only=True,
                ),
            ],
            pnl_mark_signal={quoted: Midpoint(quoted), hedge: Midpoint(hedge)},
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1000},
        )
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), ("fills",))
            StrategySimulation(
                strategy=strategy,
                market_data_root=self.FIXTURES / "market_data",
                start_ns=self.START_NS,
                end_ns=self.END_NS,
                output=output,
                simulator=[
                    SimulatorConfig(quoted, receive_latency(400)),
                    SimulatorConfig(hedge, receive_latency(50)),
                ],
                instruments=[quoted, hedge, "COINBASE.MONUSD"],
                tick_sizes={quoted: 0.000001, hedge: 0.00001},
            ).run(self.REPO_ROOT, cargo=cargo)
            with output.fills_csv.open() as handle:
                fills = list(csv.DictReader(handle))

        net = 0.0
        hedged = Counter()
        for row in fills:
            signed = float(row["quantity"]) * (1 if row["side"] == "buy" else -1)
            if row["instrument"] == hedge:
                # Every hedge fill shrinks the net position without passing flat.
                self.assertLess(signed * net, 0, row)
                self.assertLessEqual(abs(signed), abs(net) + 1e-6, row)
            hedged[row["instrument"]] += 1
            net += signed
        self.assertGreater(hedged[quoted], 5)
        self.assertGreater(hedged[hedge], 5)
        # Bybit trades whole MON, so less than one is left.
        self.assertLess(abs(net), 1)

    def test_hyperliquid_lighter_monusdcp_global_position_simulation_matches_fixtures(
        self,
    ) -> None:
        """Multi-instrument model trading HYPERLIQUID.MONUSDCP (post-only
        `modify` Quoter) and LIGHTER.MONUSDCP (IOC Aggressor) with a simple
        Midpoint("HYPERLIQUID.MONUSDCP") valuation and a shared 1:1
        LinearProjector over live 2026-12-15 20:42:45-20:43:55 UTC recordings.

        The Aggressor buys Lighter up to the 20,000 global position limit;
        a 2,000 passive sell fill on Hyperliquid opens room for one more
        2,000 buy on Lighter, ending at -2,000 Hyperliquid / +22,000 Lighter
        (net +20,000).
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = (
            self.FIXTURES
            / "simulations/hyperliquid_lighter_monusdcp_2026-12-15_204245_204355"
        )
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy = json.loads((expected_dir / "strategy.json").read_text())
        self.assertEqual(expected_config["start_ns"], 1_797_367_365_000_000_000)
        self.assertEqual(expected_config["end_ns"], 1_797_367_435_000_000_000)
        self.assertEqual(
            [simulator["instrument"] for simulator in expected_config["simulators"]],
            ["HYPERLIQUID.MONUSDCP", "LIGHTER.MONUSDCP"],
        )
        self.assertEqual(
            expected_strategy["global_position_projectors"][0]["instruments"],
            ["HYPERLIQUID.MONUSDCP", "LIGHTER.MONUSDCP"],
        )
        self.assertEqual(
            expected_strategy["global_position_projectors"][0]["weights"],
            [1, 1],
        )
        self.assertEqual(
            [actor["type"] for actor in expected_strategy["actors"]],
            ["Quoter", "Aggressor"],
        )

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config = json.loads(json.dumps(expected_config))
            config["market_data_root"] = str(self.FIXTURES / "market_data")
            config["strategy_path"] = str(expected_dir / "strategy.json")
            config["output"] = {
                "actions_csv": str(tmp_path / "actions.csv"),
                "responses_csv": str(tmp_path / "responses.csv"),
                "states_csv": str(tmp_path / "states.csv"),
                "fills_csv": str(tmp_path / "fills.csv"),
            }
            config_path = tmp_path / "simulation.json"
            config_path.write_text(
                json.dumps(config, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )

            completed = run_strategy_simulation_binary(
                config_path, self.REPO_ROOT, cargo=cargo
            )
            self.assertEqual(
                completed.returncode,
                0,
                "strategy simulation failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}",
            )

            expected_result = self.load_result_fixture(expected_dir, completed.stdout)
            self.assert_summary_pnl_identity(expected_result)
            instr_stats = expected_result["instr_stats"]
            self.assertEqual(
                set(instr_stats),
                {"HYPERLIQUID.MONUSDCP", "LIGHTER.MONUSDCP"},
            )
            self.assertEqual(
                {
                    instrument: stats["num_fills"]
                    for instrument, stats in instr_stats.items()
                },
                {"HYPERLIQUID.MONUSDCP": 1, "LIGHTER.MONUSDCP": 11},
            )
            self.assertEqual(instr_stats["HYPERLIQUID.MONUSDCP"]["pass_volume"], 2000.0)
            self.assertEqual(instr_stats["HYPERLIQUID.MONUSDCP"]["aggr_volume"], 0.0)
            self.assertEqual(instr_stats["LIGHTER.MONUSDCP"]["pass_volume"], 0.0)
            self.assertEqual(instr_stats["LIGHTER.MONUSDCP"]["aggr_volume"], 22000.0)
            self.assertEqual(
                {
                    instrument: stats["ending_position"]
                    for instrument, stats in instr_stats.items()
                },
                {"HYPERLIQUID.MONUSDCP": -2000.0, "LIGHTER.MONUSDCP": 22000.0},
            )
            self.assertAlmostEqual(expected_result["pnl"], -0.06612730000000511)
            self.assert_matches_fixture(tmp_path, expected_dir, "actions.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "responses.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "fills.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "states.csv")

            with (tmp_path / "actions.csv").open() as handle:
                action_rows = list(csv.DictReader(handle))
            self.assertEqual(
                {row["instrument"] for row in action_rows},
                {"HYPERLIQUID.MONUSDCP", "LIGHTER.MONUSDCP"},
            )
            self.assertEqual(
                {row["actor_type"] for row in action_rows},
                {"Quoter", "Aggressor"},
            )
            self.assertEqual(
                {(row["actor_type"], row["post_only"]) for row in action_rows},
                {("Quoter", "true"), ("Aggressor", "false")},
            )
            self.assertIn(
                "modify",
                {
                    row["action_type"]
                    for row in action_rows
                    if row["instrument"] == "HYPERLIQUID.MONUSDCP"
                },
            )
            response_rows = self.read_responses_and_fills(tmp_path)
            fill_instruments = {
                row["instrument"]
                for row in response_rows
                if row["response_type"] == "fill"
            }
            self.assertEqual(
                fill_instruments,
                {"HYPERLIQUID.MONUSDCP", "LIGHTER.MONUSDCP"},
            )

    def test_a_simulation_output_names_only_known_csvs(self) -> None:
        output = SimulationOutput(Path("/runs/a"), ["fills", "states"])
        self.assertEqual(output.fills_csv, Path("/runs/a/fills.csv"))
        self.assertIsNone(output.actions_csv)
        self.assertEqual(SimulationOutput.from_dict(output.to_dict()), output)
        self.assertEqual(
            SimulationOutput(Path("/runs/a")).to_dict(),
            {"summary_json": "/runs/a/summary.json"},
        )
        self.assertEqual(
            SimulationOutput.from_dict({"summary_json": "/runs/a/summary.json"}),
            SimulationOutput(Path("/runs/a")),
        )
        with self.assertRaisesRegex(ValueError, "fill"):
            SimulationOutput(Path("/runs/a"), ["fill"])
        with self.assertRaisesRegex(ValueError, "one directory"):
            SimulationOutput.from_dict(
                {"fills_csv": "/runs/a/fills.csv", "states_csv": "/runs/b/states.csv"}
            )
        with self.assertRaisesRegex(ValueError, "one directory"):
            SimulationOutput.from_dict(
                {"fills_csv": "/runs/a/fills.csv", "summary_json": "/runs/a/result.json"}
            )

    def test_preparing_an_output_deletes_an_earlier_runs_csvs(self) -> None:
        """A rerun into a directory leaves only the CSVs it asks for, and no
        summary until it succeeds, so nothing from an earlier run looks like
        its own; other files stay."""
        with TemporaryDirectory() as tmp:
            directory = Path(tmp) / "run"
            directory.mkdir()
            kept = ["strategy.json", "simulation.json", "notes.csv"]
            for name in [*(f"{csv}.csv" for csv in SIMULATION_CSVS), "summary.json", *kept]:
                (directory / name).write_text("earlier\n", encoding="utf-8")
            SimulationOutput(directory, {"fills"}).prepare()
            self.assertEqual(sorted(path.name for path in directory.iterdir()), sorted(kept))
            # A directory that does not exist yet is created.
            SimulationOutput(Path(tmp) / "new" / "run").prepare()
            self.assertTrue((Path(tmp) / "new" / "run").is_dir())

    def test_csvs_are_written_only_when_asked_for(self) -> None:
        """A run writes exactly the CSVs it names, each the same whatever else
        it writes, and its summary does not depend on them."""
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        summaries = []
        written: dict[str, list[str]] = {}
        for csvs in [(), ("fills", "states"), SIMULATION_CSVS]:
            with TemporaryDirectory() as tmp:
                output = SimulationOutput(Path(tmp), csvs)
                result = self._simulation(output).run(self.REPO_ROOT, cargo=cargo)
                self.assertEqual(
                    sorted(path.name for path in Path(tmp).glob("*.csv")),
                    sorted(f"{name}.csv" for name in csvs),
                )
                summaries.append(result.summary)
                if "actions" in csvs:
                    with output.actions_csv.open(newline="") as handle:
                        self.assertEqual(
                            result.summary["num_actions"],
                            sum(1 for _ in csv.DictReader(handle)),
                        )
                # Every run writes its summary, whatever CSVs it asks for.
                self.assertEqual(
                    json.loads(result.summary_json.read_text(encoding="utf-8")),
                    result.summary,
                )
                for name in csvs:
                    written.setdefault(name, []).append(
                        output.csv_path(name).read_text()
                    )
        self.assertEqual(summaries[0], summaries[1])
        self.assertEqual(summaries[0], summaries[2])
        for name in ("fills", "states"):
            self.assertEqual(written[name][0], written[name][1], name)
        fills = written["fills"][0].splitlines()
        self.assertGreater(len(fills), 1)
        self.assertTrue(all(",fill," in row for row in fills[1:]))
        self.assertNotIn(",fill,", written["responses"][0])

    def test_constant_edge_reproduces_fixed_fills(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        level = self.FIXTURES / "simulations/binance_btcusdt_2026-10-25_222220_222320"
        for case in ("level", "order_by_order", "aggressor"):
            with self.subTest(case=case), TemporaryDirectory() as tmp:
                root = Path(tmp)
                if case == "level":
                    config = json.loads((level / "simulation.json").read_text())
                    strategy = json.loads((level / "strategy.json").read_text())
                else:
                    output = SimulationOutput(root, {"fills"})
                    simulation = (
                        self._aggressor_simulation(output)
                        if case == "aggressor"
                        else self._simulation(output, latency_model=receive_latency(400))
                    )
                    config = simulation.to_dict()
                    strategy = json.loads(simulation.strategy.to_json())

                # Keep the actor ID fixed because it is included in every fill.
                (actor,) = strategy["actors"]
                edge = 0.25 if case == "aggressor" else actor["baseline_edge_bps"]
                actor["baseline_edge_bps"] = edge
                config["market_data_root"] = str(self.FIXTURES / "market_data")
                config["strategy_path"] = "strategy.json"
                path = root / "simulation.json"

                def fills(name: str, root: Path, config: dict, path: Path, strategy: dict) -> bytes:
                    target = root / name
                    config["output"] = {"fills_csv": str(target)}
                    path.write_text(json.dumps(config))
                    (root / "strategy.json").write_text(json.dumps(strategy))
                    result = run_strategy_simulation_binary(path, self.REPO_ROOT, cargo=cargo)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    return target.read_bytes()

                fixed = fills("fixed.csv", root, config, path, strategy)
                self.assertGreater(len(fixed.splitlines()), 1)
                signal = Constant(edge)
                strategy["signals"].append(signal.to_json())
                actor["baseline_edge_bps"] = signal.id
                self.assertEqual(fills("signal.csv", root, config, path, strategy), fixed)

    def test_kuru2_coinbase_quoter_simulation_matches_fixtures(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = self.FIXTURES / "simulations/kuru2_coinbase_2026-12-04_150000_151459"
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)

            result = self._simulation(
                output,
                latency_model=receive_latency(400),
            ).run(self.REPO_ROOT, cargo=cargo)
            simulation_json = json.loads((Path(tmp) / "simulation.json").read_text())
            strategy_json = json.loads((Path(tmp) / "strategy.json").read_text())
            self.assertEqual(
                simulation_json["strategy_path"],
                str(Path(tmp) / "strategy.json"),
            )
            self.assertNotIn("strategy", simulation_json)
            self.assertEqual(strategy_json["actors"][0]["type"], "Quoter")
            self.load_result_fixture(
                expected_dir, json.dumps(result.summary)
            )
            self.assert_summary_pnl_identity(result.summary)
            stats = result.summary["instr_stats"]["KURU2.MONUSDC"]
            self.assertEqual(stats["num_submit_attempts"], 2578)
            self.assertEqual(stats["num_cancel_successes"], 2524)
            self.assertEqual(stats["num_fills"], 62)
            self.assertEqual(stats["ending_position"], 1_784.4718707161992)
            self.assertEqual(stats["ending_mark_price"], 0.0082245)
            self.assertAlmostEqual(result.summary["pnl"], 0.12233075129130988)
            self.assert_matches_path(output.actions_csv, expected_dir / "actions.csv")
            self.assert_matches_path(output.responses_csv, expected_dir / "responses.csv")
            self.assert_matches_path(output.fills_csv, expected_dir / "fills.csv")
            self.assert_matches_path(output.states_csv, expected_dir / "states.csv")
            with output.actions_csv.open() as handle:
                action_rows = list(csv.DictReader(handle))
            triggers = {
                row["trigger_instrument"] for row in action_rows
                if row["trigger_type"] == "market_data"
            }
            self.assertIn("COINBASE.MONUSD", triggers)
            for row in action_rows:
                if row["trigger_type"] != "market_data":
                    self.assertEqual(row["trigger_instrument"], "")
                self.assertEqual(row["trigger_publisher_sequence"], "")
                self.assertEqual(row["trigger_source_sequence"], "")
            # KURU2 cancels by venue order ID, so an order waiting for its ack
            # is left alone and the Quoter reconsiders when the ack arrives.
            self.assertEqual(
                {row["trigger_type"] for row in action_rows},
                {"market_data", "fill", "accepted"},
            )
            submit_ids = [
                row["internal_order_id"]
                for row in action_rows
                if row["action_type"] == "submit"
            ]
            self.assertEqual(
                submit_ids,
                [str(index) for index in range(1, len(submit_ids) + 1)],
            )
            cancel = next(row for row in action_rows if row["action_type"] == "cancel")
            self.assertTrue(cancel["price"])
            self.assertTrue(cancel["quantity"])
            self.assertEqual(cancel["order_type"], "limit")
            self.assertEqual(cancel["time_in_force"], "gtc")

            response_rows = self.read_responses_and_fills(output.directory)
            response_types = [row["response_type"] for row in response_rows]
            self.assertEqual(response_types.count("accepted"), 2576)
            self.assertEqual(response_types.count("cancel_accepted"), 2524)
            self.assertEqual(response_types.count("fill"), 62)
            accepted = next(
                row for row in response_rows if row["response_type"] == "accepted"
            )
            self.assertEqual(accepted["internal_order_id"], "1")
            self.assertEqual(accepted["actor_type"], "Quoter")
            self.assertEqual(accepted["instrument"], "KURU2.MONUSDC")
            self.assertEqual(accepted["side"], "buy")
            self.assertTrue(accepted["price"])
            self.assertTrue(accepted["quantity"])
            self.assertTrue(accepted["remaining_quantity"])
            with output.states_csv.open() as handle:
                state_rows = list(csv.DictReader(handle))
            self.assertEqual(
                [row["state"] for row in state_rows],
                ["normal"],
            )

    def test_batch_deadlines_follow_staggered_trading_hours(self) -> None:
        if not shutil.which("cargo"):
            self.skipTest("cargo is required to run the Rust simulation backend")
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            cases = []
            for name, start, end in [
                ("early", "10:03", "10:08"),
                ("late", "10:05", "10:10"),
            ]:
                output = SimulationOutput(root / name, SIMULATION_CSVS)
                sim = self._simulation(
                    output, trading_hours=TradingHours("America/New_York", start, end)
                )
                cases.append(SimulationCase(name, sim.strategy, output))
            StrategySimulationBatch(
                cases=cases,
                market_data_root=self.FIXTURES / "market_data",
                start_ns=self.START_NS,
                end_ns=self.END_NS,
                simulator=sim.simulator,
                instruments=sim.instruments,
                tick_sizes=sim.tick_sizes,
                config_json=root / "simulation.json",
            ).run(self.REPO_ROOT)
            for case, minutes in zip(cases, [(3, 8), (5, 10)]):
                with case.output.states_csv.open() as handle:
                    states = list(csv.DictReader(handle))
                self.assertEqual(
                    [int(row["timestamp"]) for row in states[1:]],
                    [self.START_NS + minute * 60_000_000_000 for minute in minutes],
                )

    def test_silent_feed_holds_the_strategy(self) -> None:
        """Coinbase's MON book goes quiet for up to 1.1 s here. Under a 0.5 s
        limit the Quoter cancels its orders 0.5 s into each longer gap, between
        packets, and sends nothing until Coinbase's next update. A batch case
        does the same as it does alone, and a peer that does not read Coinbase
        is never held. The default 30 s limit changes nothing.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")
        limit_ns = 500_000_000
        feed = "COINBASE.MONUSD"
        latency = {"latency_model": receive_latency(400)}

        def rows(path: Path) -> list[dict[str, str]]:
            with path.open() as handle:
                return list(csv.DictReader(handle))

        with TemporaryDirectory() as tmp:
            root = Path(tmp)

            def simulation(name: str, **kwargs: Any) -> StrategySimulation:
                output = SimulationOutput(root / name, SIMULATION_CSVS)
                return self._simulation(output, **latency, **kwargs)

            default = simulation("default")
            default_summary = default.run(self.REPO_ROOT, cargo=cargo).summary
            self.assertNotIn("silent_feeds", default_summary)
            explicit = simulation("explicit", silence={feed: 30})
            explicit_summary = explicit.run(self.REPO_ROOT, cargo=cargo).summary
            self.assertEqual(explicit_summary, default_summary)

            held = simulation("held", silence={feed: 0.5})
            summary = held.run(self.REPO_ROOT, cargo=cargo).summary
            silent = summary["silent_feeds"]
            self.assertEqual(set(silent), {feed})

            packets = self.recorded_packet_times(feed)
            gaps = [
                (before + limit_ns + 1, after)
                for before, after in zip(packets, packets[1:])
                if after - before > limit_ns and after > self.START_NS
            ]
            self.assertGreater(len(gaps), 2)
            self.assertEqual(silent[feed]["holds"], len(gaps))
            self.assertAlmostEqual(
                silent[feed]["held_seconds"],
                sum(after - start for start, after in gaps) / 1e9,
                places=6,
            )
            actions = rows(held.output.actions_csv)
            cancels = {
                int(row["timestamp"]) for row in actions if row["trigger_type"] == "stale_feed"
            }
            self.assertTrue(cancels)
            self.assertLessEqual(cancels, {start for start, _ in gaps})
            for start, after in gaps:
                sent = [
                    row["action_type"]
                    for row in actions
                    if start <= int(row["timestamp"]) < after
                ]
                self.assertEqual(set(sent) - {"cancel"}, set())

            # The second case reads only its own venue's book, so it runs the
            # same whether or not Coinbase's silence holds its peer.
            own_book = simulation("own_book", valuation=Midpoint("KURU2.MONUSDC"))
            batches = {}
            for label, quoter in {"unheld": default, "held": held}.items():
                cases = [
                    SimulationCase(
                        name, sim.strategy, SimulationOutput(root / label / name, SIMULATION_CSVS)
                    )
                    for name, sim in {"quoter": quoter, "own_book": own_book}.items()
                ]
                batch = StrategySimulationBatch(
                    cases=cases,
                    market_data_root=held.market_data_root,
                    start_ns=held.start_ns,
                    end_ns=held.end_ns,
                    simulator=held.simulator,
                    instruments=held.instruments,
                    tick_sizes=held.tick_sizes,
                    config_json=root / label / "simulation.json",
                ).run(self.REPO_ROOT, cargo=cargo)
                batches[label] = {
                    case.name: [
                        batch.summary["strategies"][case.name],
                        *(case.output.csv_path(name).read_text() for name in SIMULATION_CSVS),
                    ]
                    for case in cases
                }
            alone = [
                summary,
                *(held.output.csv_path(name).read_text() for name in SIMULATION_CSVS),
            ]
            self.assertEqual(batches["held"]["quoter"], alone)
            self.assertEqual(batches["held"]["own_book"], batches["unheld"]["own_book"])
            self.assertNotEqual(batches["held"]["quoter"], batches["unheld"]["quoter"])

    def test_a_run_can_end_while_a_feed_is_held(self) -> None:
        """The window closes 0.1 s into a hold. The feed seeded long before, so
        the run reports the hold rather than failing as never seeded."""
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")
        feed = "COINBASE.MONUSD"
        packets = self.recorded_packet_times(feed)
        last = next(
            before
            for before, after in zip(packets, packets[1:])
            if before > self.START_NS + 1_000_000_000 and after - before > 700_000_000
        )
        end_ns = last + 600_000_000
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            single = replace(
                self._simulation(
                    SimulationOutput(root / "single", SIMULATION_CSVS), silence={feed: 0.5}
                ),
                end_ns=end_ns,
            )
            silent = single.run(self.REPO_ROOT, cargo=cargo).summary["silent_feeds"]
            held = [
                min(after, end_ns) - before - 500_000_001
                for before, after in zip(packets, packets[1:])
                if after - before > 500_000_000 and self.START_NS < after and before < end_ns
            ]
            self.assertEqual(silent[feed]["holds"], len(held))
            self.assertAlmostEqual(silent[feed]["held_seconds"], sum(held) / 1e9, places=6)

            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase(
                        name, single.strategy, SimulationOutput(root / name, SIMULATION_CSVS)
                    )
                    for name in ("first", "second")
                ],
                market_data_root=single.market_data_root,
                start_ns=single.start_ns,
                end_ns=end_ns,
                simulator=single.simulator,
                instruments=single.instruments,
                tick_sizes=single.tick_sizes,
                config_json=root / "simulation.json",
            ).run(self.REPO_ROOT, cargo=cargo)
            for case in batch.summary["strategies"].values():
                self.assertEqual(case["silent_feeds"], silent)

    def test_a_run_can_end_in_a_recording_gap(self) -> None:
        """The recording loses its book, an empty snapshot, 20 s into a 30 s
        window and never recovers. The strategy quoted until then and cancels at
        the gap, alone and in a batch, and the summary says when it lost the
        book. One that recovers is not listed. A book that is empty throughout still
        fails as never seeded."""
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")
        feed = "BYBIT.BTCUSDTP"
        second = 1_000_000_000
        start_ns = 1_792_981_820 * second
        init_ns, end_ns = start_ns - 10 * second, start_ns + 30 * second
        gap_ns = start_ns + 20 * second
        valuation = Midpoint(feed)
        strategy = Strategy(
            actors=[
                Quoter(
                    valuation=valuation,
                    instrument=feed,
                    quantity=0.001,
                    iterations_widen=1,
                    iterations_max=1,
                    baseline_edge_bps=0.5,
                    prop_skew_entry=0,
                    prop_skew_exit=0,
                    prop_maintain=0,
                )
            ],
            pnl_mark_signal=valuation,
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1000},
            feed_settings={feed: {"archive_source": "external"}},
        )

        def run(
            root: Path, lost_from_ns: int, names: tuple[str, ...], lost_until_ns: int = end_ns
        ) -> list[tuple[SimulationOutput, dict[str, Any]]]:
            rows = []
            for seq, timestamp in enumerate(range(init_ns, end_ns, second // 2)):
                bid = 79_999 - seq % 2
                book = _book_snapshot([(bid, 1)], [(bid + 2, 1)])
                lost = lost_from_ns <= timestamp < lost_until_ns
                rows.append((timestamp, _book_snapshot([], []) if lost else book))
            archive = root / "market_data"
            _write_avro_ocf(
                archive / "external/bybit/btcusdtp/default/2026/10/26" / f"{init_ns}_{end_ns + second}.avro",
                {},
                [
                    _canonical_row(timestamp, "BYBIT", feed, "default", seq, [book])
                    for seq, (timestamp, book) in enumerate(rows)
                ],
            )
            outputs = [SimulationOutput(root / name, SIMULATION_CSVS) for name in names]
            settings: dict[str, Any] = dict(
                market_data_root=archive,
                start_ns=start_ns,
                end_ns=end_ns,
                init_ns=init_ns,
                simulator=SimulatorConfig(feed, latency_model=receive_latency(50)),
                instruments=[feed],
                tick_sizes={feed: 0.1},
            )
            if len(names) == 1:
                simulation: StrategySimulation | StrategySimulationBatch = StrategySimulation(
                    strategy=strategy, output=outputs[0], **settings
                )
            else:
                simulation = StrategySimulationBatch(
                    cases=[SimulationCase(name, strategy, output) for name, output in zip(names, outputs)],
                    config_json=root / "simulation.json",
                    **settings,
                )
            summary = simulation.run(self.REPO_ROOT, cargo=cargo).summary
            summaries = [summary] if len(names) == 1 else [summary["strategies"][name] for name in names]
            return list(zip(outputs, summaries))

        for names in (("single",), ("first", "second")):
            with self.subTest(cases=len(names)), TemporaryDirectory() as tmp:
                for output, summary in run(Path(tmp), gap_ns, names):
                    self.assertEqual(summary["missing_books"], {feed: {"open_since_ns": gap_ns}})
                    with output.actions_csv.open() as handle:
                        actions = list(csv.DictReader(handle))
                    times = [int(row["timestamp"]) for row in actions]
                    self.assertGreater(len([time for time in times if time < gap_ns]), 10)
                    self.assertEqual(max(times), gap_ns)
                    self.assertEqual(
                        {row["action_type"] for row in actions if int(row["timestamp"]) == gap_ns},
                        {"cancel"},
                    )
            with self.subTest(cases=len(names), recovers=True), TemporaryDirectory() as tmp:
                for _, summary in run(Path(tmp), gap_ns, names, lost_until_ns=gap_ns + 5 * second):
                    self.assertNotIn("missing_books", summary)
            with self.subTest(cases=len(names), seeded=False), TemporaryDirectory() as tmp:
                with self.assertRaisesRegex(RuntimeError, f"never seeded {feed}"):
                    run(Path(tmp), init_ns, names)

    def test_onchain_snapshots_reset_the_silence_timer(self) -> None:
        """Live, an on-chain recorder's snapshot at each UTC minute resets its
        feed's timer and ends a hold, and the strategy requotes at once. A
        simulation does the same, alone and in a batch."""
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")
        feed = "KURU2.MONUSDC"
        minute_ns = 60_000_000_000
        packets = self.recorded_packet_times(feed)
        minutes = range(self.START_NS, self.END_NS, minute_ns)
        self.assertEqual(self.START_NS % minute_ns, 0)
        heard = sorted({*packets, *minutes})
        # Just under the longest wait for a minute, so a snapshot ends a hold.
        longest = max(
            after - before
            for before, after in zip(heard, heard[1:])
            if after in minutes and after not in packets and before > self.START_NS
        )
        limit_ns = longest // 1_000_000 * 1_000_000 - 100_000_000
        gaps = [
            (before + limit_ns + 1, after)
            for before, after in zip(heard, heard[1:])
            if after - before > limit_ns and after > self.START_NS
        ]
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            single = self._simulation(
                SimulationOutput(root / "single", SIMULATION_CSVS),
                silence={feed: limit_ns / 1e9},
            )
            summary = single.run(self.REPO_ROOT, cargo=cargo).summary
            silent = summary["silent_feeds"][feed]
            self.assertEqual(silent["holds"], len(gaps))
            self.assertAlmostEqual(
                silent["held_seconds"],
                sum(after - start for start, after in gaps) / 1e9,
                places=6,
            )
            with single.output.actions_csv.open() as handle:
                requotes = {
                    int(row["timestamp"])
                    for row in csv.DictReader(handle)
                    if row["trigger_type"] == "feed_hold_released"
                }
            self.assertTrue(requotes)
            # A hold from before the window can end as it opens, on the minute.
            self.assertLessEqual(
                requotes, ({after for _, after in gaps} | {self.START_NS}) & set(minutes)
            )

            cases = [
                SimulationCase(
                    name, single.strategy, SimulationOutput(root / name, SIMULATION_CSVS)
                )
                for name in ("first", "second")
            ]
            batch = StrategySimulationBatch(
                cases=cases,
                market_data_root=single.market_data_root,
                start_ns=single.start_ns,
                end_ns=single.end_ns,
                simulator=single.simulator,
                instruments=single.instruments,
                tick_sizes=single.tick_sizes,
                config_json=root / "simulation.json",
            ).run(self.REPO_ROOT, cargo=cargo)
            for case in cases:
                self.assertEqual(batch.summary["strategies"][case.name], summary)
                for name in SIMULATION_CSVS:
                    self.assertEqual(
                        case.output.csv_path(name).read_text(),
                        single.output.csv_path(name).read_text(),
                    )

    def recorded_packet_times(self, instrument: str) -> list[int]:
        """When each of a feed's packets arrives, read with signal sampling
        rather than the simulation, from 10 s before its window."""
        start_ns = self.START_NS - 10_000_000_000
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            SignalSampling.run(
                SignalSamplingSpec(
                    signals=[Now()],
                    output_signals=[Now()],
                    samplers=[BookSampler(instrument), TradeSampler(instrument)],
                    init_ts=start_ns,
                    start_ts=start_ns,
                    end_ts=self.END_NS,
                    output_path=str(output),
                    output_format="csv",
                ),
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={"MARKET_DATA_ROOT": self.FIXTURES / "market_data"},
            )
            with output.open() as handle:
                return sorted({int(row["timestamp"]) for row in csv.DictReader(handle)})

    def test_a_case_sees_a_signal_change_at_another_cases_deadline(self) -> None:
        """A lagged midpoint changes between packets, just before the other
        case's trading hours start."""
        if not shutil.which("cargo"):
            self.skipTest("cargo is required to run the Rust simulation backend")
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            hours = TradingHours("America/New_York", "10:01:10", "16:00")
            gated = self._simulation(SimulationOutput(root / "gated"), trading_hours=hours)
            lagged = self._simulation(
                SimulationOutput(root / "lagged", SIMULATION_CSVS),
                valuation=TimeLag(Midpoint("COINBASE.MONUSD"), 7),
            )
            # Both lagged cases defer the same change. Neither should consume
            # the other's notification when the next packet arrives.
            peer = SimulationOutput(root / "peer", SIMULATION_CSVS)
            actions = []
            for others in ([], [
                SimulationCase("gated", gated.strategy, gated.output),
                SimulationCase("peer", lagged.strategy, peer),
            ]):
                StrategySimulationBatch(
                    cases=[SimulationCase("lagged", lagged.strategy, lagged.output), *others],
                    market_data_root=self.FIXTURES / "market_data",
                    start_ns=self.START_NS + 60_000_000_000,
                    end_ns=self.START_NS + 75_000_000_000,
                    simulator=lagged.simulator,
                    instruments=lagged.instruments,
                    tick_sizes=lagged.tick_sizes,
                    config_json=root / "simulation.json",
                ).run(self.REPO_ROOT)
                actions.append(lagged.output.actions_csv.read_text())
            self.assertEqual(*actions)
            self.assertEqual(peer.actions_csv.read_text(), actions[0])

    def test_trading_hours_confine_orders_to_their_window(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        # The fixture runs 15:00-15:15 UTC on 2026-12-04: 10:00-10:15 in
        # New York, on standard time (UTC-5).
        open_ns = self.START_NS + 3 * 60 * 1_000_000_000
        close_ns = self.START_NS + 8 * 60 * 1_000_000_000
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)
            self._simulation(
                output,
                trading_hours=TradingHours("America/New_York", "10:03", "10:08"),
            ).run(self.REPO_ROOT, cargo=cargo)

            strategy_json = json.loads((Path(tmp) / "strategy.json").read_text())
            self.assertEqual(
                strategy_json["trading_hours"],
                {"time_zone": "America/New_York", "start": "10:03", "end": "10:08"},
            )
            with output.actions_csv.open() as handle:
                action_rows = list(csv.DictReader(handle))
            with output.states_csv.open() as handle:
                state_rows = list(csv.DictReader(handle))

        submits = [row for row in action_rows if row["action_type"] == "submit"]
        self.assertTrue(submits)
        self.assertEqual(int(submits[0]["timestamp"]), open_ns, "quotes as they open")
        self.assertTrue(
            all(int(row["timestamp"]) < close_ns for row in submits),
            "every submit is inside trading hours",
        )
        # A clock tick at a boundary runs before its deadline cycle and applies
        # it, so the boundary's actions can carry the tick's trigger.
        closing = [row for row in action_rows if int(row["timestamp"]) == close_ns]
        self.assertTrue(closing, "closing cancels the resting orders")
        self.assertTrue(all(row["action_type"] == "cancel" for row in closing))
        self.assertEqual(
            [row["state"] for row in state_rows],
            [
                "normal_outside_trading_hours",
                "normal",
                "normal_outside_trading_hours",
            ],
        )
        self.assertLess(int(state_rows[0]["timestamp"]), open_ns)
        self.assertEqual(int(state_rows[1]["timestamp"]), open_ns)
        self.assertEqual(int(state_rows[2]["timestamp"]), close_ns)

    def test_kuru2_coinbase_levels_quoter_simulation_matches_fixtures(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = (
            self.FIXTURES / "simulations/kuru2_coinbase_levels_2026-12-04_150000_151459"
        )
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)

            simulation = self._levels_simulation(output)
            depth_id = simulation.strategy.actors[1].id
            result = simulation.run(self.REPO_ROOT, cargo=cargo)

            strategy_json = json.loads((Path(tmp) / "strategy.json").read_text())
            self.assertNotIn("num_levels", strategy_json["actors"][0])
            self.assertEqual(strategy_json["actors"][1]["num_levels"], 3)
            self.assertEqual(strategy_json["actors"][1]["level_spacing"], 0.00001)
            self.load_result_fixture(expected_dir, json.dumps(result.summary))
            self.assert_summary_pnl_identity(result.summary)
            self.assert_matches_path(output.actions_csv, expected_dir / "actions.csv")
            self.assert_matches_path(output.responses_csv, expected_dir / "responses.csv")
            self.assert_matches_path(output.fills_csv, expected_dir / "fills.csv")
            self.assert_matches_path(output.states_csv, expected_dir / "states.csv")
            with output.actions_csv.open() as handle:
                action_rows = list(csv.DictReader(handle))
            response_rows = self.read_responses_and_fills(output.directory)

        depth_actions = [row for row in action_rows if row["actor_id"] == depth_id]
        depth_submits = [row for row in depth_actions if row["action_type"] == "submit"]
        self.assertEqual(
            {row["action_type"] for row in depth_actions}, {"submit", "cancel"}
        )
        # Every depth order sits on the 10-tick grid.
        for row in depth_submits:
            levels = float(row["price"]) / 0.00001
            self.assertAlmostEqual(levels, round(levels), places=6, msg=row)

        # Replay the depth quoter's orders. An order counts toward its side
        # from its submit until its cancel is sent or it leaves the book;
        # neither side ever holds more than three.
        closed_responses = {"cancel_accepted", "rejected", "expired"}
        events = [
            (int(row["timestamp"]), 1, row["action_type"], row)
            for row in depth_actions
        ] + [
            (int(row["timestamp"]), 0, row["response_type"], row)
            for row in response_rows
            if row["actor_id"] == depth_id
        ]
        live: dict[str, set[str]] = {"buy": set(), "sell": set()}
        cycle_counts: dict[tuple[int, str], dict[str, int]] = {}
        for timestamp, _, kind, row in sorted(events, key=lambda e: e[:2]):
            orders = live[row["side"]]
            order_id = row["internal_order_id"]
            if kind == "submit":
                orders.add(order_id)
            elif kind == "cancel" or kind in closed_responses:
                orders.discard(order_id)
            elif kind == "fill" and float(row["remaining_quantity"]) == 0:
                orders.discard(order_id)
            if kind in ("submit", "cancel"):
                counts = cycle_counts.setdefault((timestamp, row["side"]), {})
                counts[kind] = counts.get(kind, 0) + 1
            self.assertLessEqual(len(orders), 3, (timestamp, row))

        # (cancels, submits) per side per decision. Moving out by one level
        # cancels the innermost order and leaves num_levels - 1, which
        # moving back in tops up with one submit and no cancel; moving in
        # from a full ladder cancels the order left outside it. Only a ladder
        # short of num_levels - 1 is refilled outward, and only an emptied
        # one is rebuilt to num_levels. Near the 20,000 short limit, a sell
        # moved in by one cannot take the room of the sell it cancels until
        # that cancel is confirmed, so the cancel goes out alone and the
        # submit follows in a later decision, if there is still room.
        moves = Counter(
            (counts.get("cancel", 0), counts.get("submit", 0))
            for counts in cycle_counts.values()
        )
        self.assertEqual(
            moves,
            {
                (0, 3): 2,  # the opening ladders
                (1, 0): 189,  # out by one, a sell pulled at a limit, or a cancel
                # whose submit waits for it to be confirmed
                (0, 1): 197,  # back in from num_levels - 1, a refill, or that submit
                (1, 1): 152,  # in by one from a full ladder
            },
        )
        # The depth quoter only moves when its grid level changes, so it
        # sends far fewer messages than the tight single-level quoter.
        cancels = Counter(
            row["actor_id"] for row in action_rows if row["action_type"] == "cancel"
        )
        self.assertEqual(cancels[depth_id], 341)
        self.assertEqual(sum(cancels.values()) - cancels[depth_id], 2728)

    def test_a_paused_strategy_resumes_at_its_pnl_mark_resume_deadline(self) -> None:
        """The run starts paused until Coinbase's midpoint is valid, then waits
        out a 2 s resume delay. It resumes at exactly that deadline, in a cycle
        of its own, not at whichever packet follows it; and a batch case with
        the delay does the same as the run alone, beside a case without it.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        def outputs(directory: Path) -> SimulationOutput:
            return SimulationOutput(directory, SIMULATION_CSVS)

        # Use the 2026-06-29 KURU1 + Coinbase window starting 10 s before
        # Coinbase's 01:00 segment: KURU1 packets arrive while Coinbase's
        # midpoint is still invalid, putting the strategy into normal_paused
        # before Coinbase seeds and the 2 s resume delay runs.
        pause_start_ns = self.KURU_COINBASE_PAUSE_START_NS - 10 * 1_000_000_000
        pause_end_ns = self.KURU_COINBASE_PAUSE_START_NS + 120 * 1_000_000_000

        def first_normal_ns(output: SimulationOutput) -> int:
            # States are written as they change, so this is the resume.
            with output.states_csv.open() as handle:
                return next(
                    int(row["timestamp"])
                    for row in csv.DictReader(handle)
                    if row["state"] == "normal"
                )

        with TemporaryDirectory() as tmp:
            root = Path(tmp)

            def simulation(
                output: SimulationOutput, delay_seconds: float
            ) -> StrategySimulation:
                valuation = Midpoint("COINBASE.MONUSD")
                quoter = Quoter(
                    valuation=valuation,
                    instrument="KURU1.MONUSDC",
                    quantity=1000,
                    iterations_widen=3,
                    iterations_max=3,
                    baseline_edge_bps=1,
                    prop_skew_entry=0,
                    prop_skew_exit=0,
                    prop_maintain=0,
                    price_change_mode="cancel_and_submit",
                    post_only=True,
                )
                strategy = Strategy(
                    actors=[quoter],
                    pnl_mark_signal=valuation,
                    pnl_monitor_params={
                        "drawdown_reduce": 500,
                        "drawdown_shutdown": 1000,
                        "pnl_mark_resume_delay_seconds": delay_seconds,
                    },
                    max_short_position=10_000,
                )
                return StrategySimulation(
                    strategy=strategy,
                    market_data_root=self.FIXTURES / "market_data",
                    start_ns=pause_start_ns,
                    end_ns=pause_end_ns,
                    output=output,
                    simulator=SimulatorConfig(
                        "KURU1.MONUSDC",
                        latency_model=receive_latency(400),
                    ),
                    instruments=["KURU1.MONUSDC", "COINBASE.MONUSD"],
                    tick_sizes={"KURU1.MONUSDC": 0.000001},
                )

            alone = outputs(root / "alone")
            simulation(alone, 2).run(self.REPO_ROOT, cargo=cargo)
            delayed = simulation(outputs(root / "delayed"), 2)
            immediate = simulation(outputs(root / "immediate"), 0)
            StrategySimulationBatch(
                cases=[
                    SimulationCase("delayed", delayed.strategy, delayed.output),
                    SimulationCase("immediate", immediate.strategy, immediate.output),
                ],
                market_data_root=self.FIXTURES / "market_data",
                start_ns=pause_start_ns,
                end_ns=pause_end_ns,
                simulator=delayed.simulator,
                instruments=delayed.instruments,
                tick_sizes=delayed.tick_sizes,
                config_json=root / "simulation.json",
            ).run(self.REPO_ROOT, cargo=cargo)

            # With no delay the strategy resumes as soon as the mark is valid.
            deadline = first_normal_ns(immediate.output) + 2_000_000_000
            self.assertEqual(first_normal_ns(alone), deadline)
            with alone.actions_csv.open() as handle:
                actions = list(csv.DictReader(handle))
            first_submit = next(row for row in actions if row["action_type"] == "submit")
            self.assertEqual(first_submit["trigger_type"], "pnl_mark_resume")
            self.assertEqual(first_submit["trigger_instrument"], "")
            self.assertEqual(int(first_submit["timestamp"]), deadline)
            for produced, expected in [
                (delayed.output.actions_csv, alone.actions_csv),
                (delayed.output.responses_csv, alone.responses_csv),
                (delayed.output.fills_csv, alone.fills_csv),
                (delayed.output.states_csv, alone.states_csv),
            ]:
                self.assertEqual(produced.read_text(), expected.read_text(), produced.name)

    def test_aggressor_in_flight_limit_out_of_reach_trades_as_before(self) -> None:
        """With iterations_max_with_inflights far above iterations_max, in-flight
        quantity never stops the Aggressor, so it trades as it did before that
        quantity counted.

        The Strategy sets no max_short_position here, which would count those
        IOCs. An IOC in flight keeps the Aggressor from firing again at
        levels that IOC already reaches, so the position stops at the 10,000
        limit rather than passing it."""
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)
            result = self._aggressor_simulation(
                output, max_short_position=None, iterations_max_with_inflights=1e9
            ).run(self.REPO_ROOT, cargo=cargo)
            stats = result.summary["instr_stats"]["KURU2.MONUSDC"]
            self.assertEqual(stats["num_submit_attempts"], 159)
            self.assertEqual(stats["num_fills"], 77)
            self.assertEqual(stats["ending_position"], -21_999.989999999998)
            self.assertAlmostEqual(result.summary["pnl"], -0.8291708071999722)
            with output.actions_csv.open() as handle:
                positions = [float(row["position_instr"]) for row in csv.DictReader(handle)]
            self.assertEqual(min(positions), -21_999.989999999998)

    @staticmethod
    def short_exposure_path(
        output: SimulationOutput,
    ) -> list[tuple[int, float, float, int]]:
        """Replay a run's actions and responses into its short exposure over time.

        Each row is (timestamp, position, short exposure, open sells). A sell
        counts from the action that sends it until the response that ends it:
        a fill of its last unit, an IOC expiry, a confirmed cancel, or a
        reject. A sell whose cancel is pending, or an IOC not answered yet,
        still counts, since either can still fill. Short exposure is
        max(0, open sell quantity - position), as `max_short_position` defines
        it. Responses at a timestamp apply before the actions decided at it.
        """
        with output.actions_csv.open() as handle:
            actions = list(csv.DictReader(handle))
        responses = StrategySimulationTests.read_responses_and_fills(output.directory)
        if any(row["action_type"] == "modify" for row in actions):
            raise ValueError("short_exposure_path does not model modifies")
        events = sorted(
            [(int(row["timestamp"]), 0, index, row) for index, row in enumerate(responses)]
            + [(int(row["timestamp"]), 1, index, row) for index, row in enumerate(actions)],
            key=lambda event: event[:3],
        )
        open_sells: dict[str, float] = {}
        position = 0.0
        path = []
        for timestamp, is_action, _, row in events:
            order_id = row["internal_order_id"]
            if is_action:
                if row["side"] == "sell" and row["action_type"] in ("submit", "ioc_submit"):
                    open_sells[order_id] = float(row["quantity"])
            elif row["response_type"] == "fill":
                position = float(row["position_instr_after_fill"])
                if order_id in open_sells:
                    remaining = float(row["remaining_quantity"])
                    if remaining > 0:
                        open_sells[order_id] = remaining
                    else:
                        del open_sells[order_id]
            elif row["response_type"] in ("expired", "cancel_accepted", "rejected"):
                open_sells.pop(order_id, None)
            exposure = max(0.0, sum(open_sells.values()) - position)
            path.append((timestamp, position, exposure, len(open_sells)))
        return path

    def test_aggressor_short_limit_counts_ioc_sells_still_in_flight(self) -> None:
        """max_short_position counts sell IOCs sent in earlier cycles that the
        venue has not answered yet.

        The Aggressor's own limit (20 iterations of 1,000) is not binding and
        iterations_max_with_inflights is unset, so only the Strategy's 14,000
        short limit stands in the way. With 1 s to each response, the
        Aggressor sells into Kuru's bids one IOC at a time until, at 01:00:26,
        short 12,000, the Coinbase midpoint falls while an IOC is in flight
        and it sends a second: short exposure reaches the limit with both
        counted, and goes no further.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)
            result = self._aggressor_simulation(
                output,
                max_short_position=28_000,
                latency_to_md_ms=1_000,
                iterations_max=20,
            ).run(self.REPO_ROOT, cargo=cargo)
            stats = result.summary["instr_stats"]["KURU2.MONUSDC"]
            path = self.short_exposure_path(output)

            # Short exposure reaches the limit and never passes it.
            self.assertLessEqual(max(exposure for _, _, exposure, _ in path), 28_000.0)
            self.assertGreaterEqual(stats["min_position"], -28_000.0)
            # Sell IOCs from different cycles were in flight at once, so the
            # limit held because they counted, not because none overlapped.
            self.assertGreaterEqual(max(open_sells for *_, open_sells in path), 2)
            self.assertGreater(stats["num_fills"], 0)

    def test_quoter_short_limit_counts_sells_until_their_cancel_is_confirmed(
        self,
    ) -> None:
        """max_short_position counts a sell whose cancel the venue has not
        confirmed, so a Quoter in cancel_and_submit mode near the limit sends
        the replacement ask only once the old one is gone.

        Cancels take 2.5 s to confirm and submits 0.4 s, against a 3,000
        short limit the Quoter's own 10 iterations of 1,000 never reach.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)
            result = self._simulation(
                output,
                latency_model=receive_latency(400, 2_500),
                iterations_max=10,
                max_short_position=6_000,
            ).run(self.REPO_ROOT, cargo=cargo)
            stats = result.summary["instr_stats"]["KURU2.MONUSDC"]
            path = self.short_exposure_path(output)

            self.assertLessEqual(max(exposure for _, _, exposure, _ in path), 6_000.0)
            self.assertGreaterEqual(stats["min_position"], -6_000.0)
            with output.actions_csv.open() as handle:
                sell_cancels = [
                    row
                    for row in csv.DictReader(handle)
                    if row["action_type"] == "cancel" and row["side"] == "sell"
                ]
            # The Quoter repriced its ask through cancels while near the limit.
            self.assertGreater(len(sell_cancels), 0)
            self.assertGreater(stats["num_fills"], 0)

    def test_kuru2_coinbase_aggressor_simulation_matches_fixtures(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = (
            self.FIXTURES
            / "simulations/kuru2_coinbase_aggressor_2026-12-04_150000_151459"
        )
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)

            result = self._aggressor_simulation(output).run(self.REPO_ROOT, cargo=cargo)
            self.load_result_fixture(
                expected_dir, json.dumps(result.summary)
            )
            self.assert_summary_pnl_identity(result.summary)
            stats = result.summary["instr_stats"]["KURU2.MONUSDC"]
            self.assertEqual(stats["num_submit_attempts"], 158)
            self.assertEqual(stats["num_cancel_successes"], 0)
            self.assertEqual(stats["num_fills"], 76)
            self.assertEqual(stats["ending_position"], -19_999.989999999998)
            self.assertEqual(stats["ending_mark_price"], 0.0082245)
            self.assertAlmostEqual(result.summary["pnl"], -0.8448772071999713)
            # Every fill takes, at KURU2's 2 bps taker fee.
            with output.fills_csv.open() as handle:
                fees = sum(float(row["fee_quote"]) for row in csv.DictReader(handle))
            self.assertAlmostEqual(fees, 0.2466088522)
            self.assert_matches_path(output.actions_csv, expected_dir / "actions.csv")
            self.assert_matches_path(output.responses_csv, expected_dir / "responses.csv")
            self.assert_matches_path(output.fills_csv, expected_dir / "fills.csv")
            self.assert_matches_path(output.states_csv, expected_dir / "states.csv")
            with output.actions_csv.open() as handle:
                action_rows = list(csv.DictReader(handle))
            self.assertTrue(action_rows)
            self.assertEqual({row["actor_type"] for row in action_rows}, {"Aggressor"})
            self.assertEqual({row["prod_strategy_id"] for row in action_rows}, {"0"})
            self.assertEqual({row["action_type"] for row in action_rows}, {"ioc_submit"})
            self.assertEqual(
                {row["trigger_type"] for row in action_rows},
                {"market_data", "fill"},
            )
            self.assertEqual({row["time_in_force"] for row in action_rows}, {"ioc"})
            self.assertEqual(
                [row["internal_order_id"] for row in action_rows],
                [str(index) for index in range(1, len(action_rows) + 1)],
            )
            action_timestamps = {
                row["internal_order_id"]: int(row["timestamp"]) for row in action_rows
            }

            response_rows = self.read_responses_and_fills(output.directory)
            response_types = [row["response_type"] for row in response_rows]
            self.assertEqual(response_types.count("accepted"), 158)
            self.assertEqual(response_types.count("fill"), 76)
            self.assertEqual(response_types.count("expired"), 84)
            self.assertEqual({row["prod_strategy_id"] for row in response_rows}, {"0"})
            response_deltas_ns = {
                int(row["timestamp"]) - action_timestamps[row["internal_order_id"]]
                for row in response_rows
            }
            self.assertEqual(response_deltas_ns, {400_000_000})
            with output.states_csv.open() as handle:
                state_rows = list(csv.DictReader(handle))
            self.assertEqual(
                [row["state"] for row in state_rows],
                ["normal"],
            )

    def test_kuru2_monusdc_20261204_simulation_matches_fixtures(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = (
            self.FIXTURES
            / "simulations/kuru2_monusdc_20261204"
        )
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy_path = expected_dir / "strategy.json"
        expected_strategy = json.loads(expected_strategy_path.read_text())
        self.assertEqual(expected_config["start_ns"], 1_796_396_400_000_000_000)
        self.assertEqual(expected_config["end_ns"], 1_796_397_299_000_000_000)
        self.assertEqual(expected_config["strategy_path"], "strategy.json")
        self.assertNotIn("strategy", expected_config)
        self.assertEqual(
            expected_config["simulator"]["latency_model"], receive_latency(400).to_dict()
        )
        self.assertEqual(
            expected_strategy["actors"][0]["valuation"],
            "LinearCombination:839606388d1efa4e",
        )

        with self.run_simulation_fixture(expected_dir, expected_config, cargo) as (
            tmp_path,
            expected_result,
        ):
            stats = expected_result["instr_stats"]["KURU2.MONUSDC"]
            self.assertEqual(stats["num_submit_attempts"], 3603)
            self.assertEqual(stats["num_cancel_successes"], 3590)
            self.assertEqual(stats["num_fills"], 30)
            self.assertEqual(stats["ending_position"], -40_579.1374748854)
            self.assertEqual(stats["ending_mark_price"], 0.008225)
            self.assertAlmostEqual(expected_result["pnl"], -0.5907536624550289)
            self.assert_simulation_csvs(tmp_path, expected_dir)
            with (tmp_path / "states.csv").open() as handle:
                state_rows = list(csv.DictReader(handle))
            self.assertEqual(
                [row["state"] for row in state_rows],
                ["normal"],
            )
            self.assertEqual(
                {row["fair_value_is_valid"] for row in state_rows},
                {"true"},
            )

    def _run_kuru2_gas_simulation(
        self,
        tmp_path: Path,
        *,
        modify: bool,
        gas: dict[str, Any] | None,
        market_data_root: Path | None = None,
        order_quota: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], list[dict[str, str]]]:
        """A Quoter on the KURU2 fixture, quoting the book's own midpoint."""
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")
        quoter: dict[str, Any] = {
            "baseline_edge_bps": 2,
            "id": "Quoter:gas",
            "instrument": "KURU2.MONUSDC",
            "iterations_max": 10,
            "iterations_widen": 10,
            "price_change_mode": "modify" if modify else "cancel_and_submit",
            "prop_maintain": 0.0,
            "prop_skew_entry": 0.0,
            "prop_skew_exit": 0.0,
            "quantity": 1500,
            "type": "Quoter",
            "valuation": "Midpoint:kuru2",
        }
        if modify:
            quoter["post_only"] = True
        strategy = {
            "actors": [quoter],
            "feeds": [{"instrument": "KURU2.MONUSDC"}],
            "pnl_mark_signal": "Midpoint:kuru2",
            "pnl_monitor_params": {"drawdown_reduce": 4000, "drawdown_shutdown": 5000},
            "signals": [
                {"id": "Midpoint:kuru2", "instrument": "KURU2.MONUSDC", "type": "Midpoint"}
            ],
        }
        (tmp_path / "strategy.json").write_text(json.dumps(strategy), encoding="utf-8")
        config: dict[str, Any] = {
            "default_tick_size": 1e-06,
            "init_ns": 1_792_421_100_000_000_000,
            "start_ns": 1_792_421_220_000_000_000,
            "end_ns": 1_792_421_820_000_000_000,
            "instruments": ["KURU2.MONUSDC"],
            "market_data_root": str(market_data_root or (self.FIXTURES / "market_data")),
            "simulator": {
                "instrument": "KURU2.MONUSDC",
                "latency_model": receive_latency(400).to_dict(),
            },
            "strategy_path": "strategy.json",
            "tick_sizes": {"KURU2.MONUSDC": 1e-06},
            "output": {
                "actions_csv": str(tmp_path / "actions.csv"),
                "fills_csv": str(tmp_path / "fills.csv"),
            },
        }
        if gas is not None:
            config["gas"] = gas
        if order_quota is not None:
            config["order_quota"] = order_quota
        config_path = tmp_path / "simulation.json"
        config_path.write_text(json.dumps(config), encoding="utf-8")
        completed = run_strategy_simulation_binary(config_path, self.REPO_ROOT, cargo=cargo)
        self.assertEqual(
            completed.returncode,
            0,
            f"strategy simulation failed\nstdout:\n{completed.stdout}\n"
            f"stderr:\n{completed.stderr}",
        )
        with (tmp_path / "actions.csv").open() as handle:
            actions = list(csv.DictReader(handle))
        return json.loads(completed.stdout), actions

    def test_order_quota_costs_what_trading_did_not_earn(self) -> None:
        """The summary's cost is what replaying the run's own orders and fills
        against the rates gives, and trading itself is unchanged."""
        with TemporaryDirectory() as tmp:
            plain, _ = self._run_kuru2_gas_simulation(Path(tmp), modify=True, gas=None)
        self.assertNotIn("order_quota", plain)
        self.assertNotIn("order_quota_quote", plain)
        for count_cancels in (False, True):
            rates = {
                "earned_per_quote": 0.02,
                "price_quote": 0.0005,
                "starting": 3,
                "free_every_s": 15,
                "count_cancels": count_cancels,
            }
            with self.subTest(count_cancels=count_cancels), TemporaryDirectory() as tmp:
                summary, actions = self._run_kuru2_gas_simulation(
                    Path(tmp),
                    modify=not count_cancels,
                    gas=None,
                    order_quota={"KURU2": rates},
                )
                with (Path(tmp) / "fills.csv").open() as handle:
                    fills = list(csv.DictReader(handle))
            # Orders use quota when they reach the venue, 400 ms after they are sent.
            events = [
                (int(row["timestamp"]), 0, float(row["price"]) * float(row["quantity"]))
                for row in fills
            ] + [
                (int(row["timestamp"]) + 400_000_000, 1, 0.0)
                for row in actions
                if count_cancels or row["action_type"] != "cancel"
            ]
            left, used, free, earned, bought = 3.0, 0, 0, 0.0, 0.0
            last_free = None
            for at, is_request, quote in sorted(events):
                if not is_request:
                    earned += quote * 0.02
                    left += quote * 0.02
                elif last_free is None or at - last_free >= 15 * 10**9:
                    last_free = at
                    free += 1
                else:
                    used += 1
                    bought += max(1 - left, 0)
                    left = max(left - 1, 0)
            quota = summary["order_quota"]["KURU2"]
            self.assertGreater(earned, 0)
            self.assertGreater(bought, 0)
            self.assertLess(bought, used - 3)
            self.assertEqual((quota["used"], quota["free"]), (used, free))
            self.assertAlmostEqual(quota["earned"], earned)
            self.assertAlmostEqual(quota["bought"], bought)
            self.assertAlmostEqual(quota["cost_quote"], bought * 0.0005)
            self.assertEqual(summary["order_quota_quote"], quota["cost_quote"])
            if not count_cancels:
                self.assertEqual({key: summary[key] for key in plain}, plain)

    def test_kuru2_gas_needs_what_prices_mon_without_a_recorded_base(self) -> None:
        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            # Isolate the legacy 2026-10-19 KURU2 recording, which predates
            # naming its base asset in segment headers.
            legacy_root = tmp_path / "legacy_md"
            src_kuru2 = self.FIXTURES / "market_data/kuru2"
            market = "0xc9de998e272d59a19cea3783c8dd44f87a86405d"
            for stream in ("incremental", "snapshot"):
                dst_market = legacy_root / "kuru2" / stream / market
                dst_day = dst_market / "2026/10/19"
                dst_day.mkdir(parents=True)
                shutil.copyfile(
                    src_kuru2 / stream / market / "legacy-market.json",
                    dst_market / "legacy-market.json",
                )
                for avro in (src_kuru2 / stream / market / "2026/10/19").glob("*.avro"):
                    shutil.copyfile(avro, dst_day / avro.name)
            with self.assertRaises(AssertionError) as raised:
                self._run_kuru2_gas_simulation(
                    tmp_path,
                    modify=False,
                    gas={"KURU2.MONUSDC": {}},
                    market_data_root=legacy_root,
                )
        self.assertIn("set mark_instrument or native_price", str(raised.exception))

    def test_kuru2_gas_charges_each_call_its_limit(self) -> None:
        """Each KURU2 call pays its gas limit at base fee plus tip, valued at
        the ending mark, apart from `pnl`. Cancel-and-submit sends every
        request alone (420,000 + 100,000 gas); a post-only modify sends its
        cancel and place as one packed call (420,000 + 2 x 100,000)."""
        gwei = 102e-9  # MON per gas at a 100 gwei base fee and a 2 gwei tip
        # The fixture's recording predates naming its base asset, so what
        # prices MON is given.
        gas = {"KURU2.MONUSDC": {"priority_fee_gwei": 2, "mark_instrument": "KURU2.MONUSDC"}}
        with TemporaryDirectory() as tmp:
            plain, _ = self._run_kuru2_gas_simulation(Path(tmp), modify=False, gas=None)
        self.assertNotIn("gas_quote", plain)
        self.assertNotIn("pnl_after_gas", plain)
        self.assertNotIn("gas", plain["instr_stats"]["KURU2.MONUSDC"])

        for modify in (False, True):
            with self.subTest(modify=modify), TemporaryDirectory() as tmp:
                summary, actions = self._run_kuru2_gas_simulation(
                    Path(tmp), modify=modify, gas=gas
                )
                stats = summary["instr_stats"]["KURU2.MONUSDC"]
                counts = Counter(row["action_type"] for row in actions)
                if modify:
                    self.assertGreater(counts["modify"], 100)
                    # The limits below assume no IOC, which sends its cycle's
                    # requests alone, and no modify sharing its call with
                    # another order on its side of the cycle.
                    self.assertEqual(counts["ioc_submit"], 0)
                    per_call = Counter((row["timestamp"], row["side"]) for row in actions)
                    for row in actions:
                        if row["action_type"] == "modify":
                            self.assertEqual(per_call[(row["timestamp"], row["side"])], 1)
                    calls = counts["modify"] + counts["submit"] + counts["cancel"]
                    limits = (
                        620_000 * counts["modify"]
                        + 520_000 * (counts["submit"] + counts["cancel"])
                    )
                else:
                    self.assertEqual(counts["modify"], 0)
                    calls = counts["submit"] + counts["cancel"]
                    limits = 520_000 * calls
                self.assertEqual(stats["gas"]["calls"], calls)
                self.assertEqual(stats["gas"]["gas"], limits)
                self.assertAlmostEqual(stats["gas"]["gas_mon"], limits * gwei)
                self.assertAlmostEqual(
                    stats["gas"]["gas_quote"],
                    limits * gwei * stats["ending_mark_price"],
                )
                self.assertAlmostEqual(summary["gas_quote"], stats["gas"]["gas_quote"])
                self.assertAlmostEqual(
                    summary["pnl_after_gas"], summary["pnl"] - summary["gas_quote"]
                )
                if not modify:
                    # Gas leaves trading alone: the ungassed run's fills and PnL.
                    self.assertEqual(
                        stats["num_fills"],
                        plain["instr_stats"]["KURU2.MONUSDC"]["num_fills"],
                    )
                    self.assertEqual(summary["pnl"], plain["pnl"])

    def test_kuru2_monusdc_20261204_multi_strategy_simulation_matches_fixtures(
        self,
    ) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = self.FIXTURES / "simulations/kuru2_monusdc_20261204_multi_strategy"
        for strategy_path in sorted(expected_dir.glob("*/strategy.json")):
            # The simulator takes any signal ID, but the signal viewer rejects
            # one that does not match its parameters.
            load_signal(strategy_path)
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        self.assertEqual(expected_config["start_ns"], 1_796_396_400_000_000_000)
        self.assertEqual(expected_config["end_ns"], 1_796_396_700_000_000_000)
        self.assertNotIn("strategy_path", expected_config)
        self.assertNotIn("output", expected_config)
        self.assertEqual(
            [case["name"] for case in expected_config["strategy_cases"]],
            [
                "edge_3",
                "edge_3_clone",
                "edge_3_prop_improve_0_5",
                "edge_3_submit_then_cancel",
                "edge_5",
            ],
        )

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config = json.loads(json.dumps(expected_config))
            config["market_data_root"] = str(self.FIXTURES / "market_data")
            for case in config["strategy_cases"]:
                case_name = case["name"]
                case["strategy_path"] = str(expected_dir / case_name / "strategy.json")
                case["output"] = {
                    "actions_csv": str(tmp_path / case_name / "actions.csv"),
                    "responses_csv": str(tmp_path / case_name / "responses.csv"),
                    "states_csv": str(tmp_path / case_name / "states.csv"),
                    "fills_csv": str(tmp_path / case_name / "fills.csv"),
                }
            config_path = tmp_path / "simulation.json"
            config_path.write_text(
                json.dumps(config, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )

            completed = run_strategy_simulation_binary(
                config_path, self.REPO_ROOT, cargo=cargo
            )
            self.assertEqual(
                completed.returncode,
                0,
                "strategy simulation failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}",
            )

            self.assert_matches_json(completed.stdout, expected_dir / "summary.json")
            expected_summary = json.loads(
                (expected_dir / "summary.json").read_text()
            )
            self.assertEqual(
                expected_summary["strategies"]["edge_3"],
                expected_summary["strategies"]["edge_3_clone"],
            )
            self.assertNotEqual(
                expected_summary["strategies"]["edge_3"],
                expected_summary["strategies"]["edge_5"],
            )
            self.assertNotEqual(
                expected_summary["strategies"]["edge_3"],
                expected_summary["strategies"]["edge_3_prop_improve_0_5"],
            )
            self.assertNotEqual(
                expected_summary["strategies"]["edge_3"],
                expected_summary["strategies"]["edge_3_submit_then_cancel"],
            )
            for strategy_summary in expected_summary["strategies"].values():
                self.assert_summary_pnl_identity(strategy_summary)
            self.assertEqual(
                expected_summary["strategies"]["edge_3"]["instr_stats"]["KURU2.MONUSDC"][
                    "num_submit_attempts"
                ],
                1218,
            )
            self.assertEqual(
                expected_summary["strategies"]["edge_3_prop_improve_0_5"]["instr_stats"][
                    "KURU2.MONUSDC"
                ]["num_submit_attempts"],
                1151,
            )
            self.assertEqual(
                expected_summary["strategies"]["edge_3_submit_then_cancel"]["instr_stats"][
                    "KURU2.MONUSDC"
                ]["num_submit_attempts"],
                1179,
            )
            self.assertEqual(
                expected_summary["strategies"]["edge_5"]["instr_stats"]["KURU2.MONUSDC"][
                    "num_submit_attempts"
                ],
                1191,
            )
            for case_name in [
                "edge_3",
                "edge_3_clone",
                "edge_3_prop_improve_0_5",
                "edge_3_submit_then_cancel",
                "edge_5",
            ]:
                for filename in ["actions.csv", "responses.csv", "fills.csv", "states.csv"]:
                    self.assert_matches_path(
                        tmp_path / case_name / filename,
                        expected_dir / case_name / filename,
                    )
            self.assertEqual(
                (tmp_path / "edge_3" / "actions.csv").read_text(),
                (tmp_path / "edge_3_clone" / "actions.csv").read_text(),
            )
            for filename in ["responses.csv", "fills.csv"]:
                self.assertEqual(
                    (tmp_path / "edge_3" / filename).read_text(),
                    (tmp_path / "edge_3_clone" / filename).read_text(),
                    filename,
                )
            self.assertNotEqual(
                (tmp_path / "edge_3" / "actions.csv").read_text(),
                (tmp_path / "edge_3_prop_improve_0_5" / "actions.csv").read_text(),
            )
            self.assertNotEqual(
                (tmp_path / "edge_3" / "actions.csv").read_text(),
                (tmp_path / "edge_3_submit_then_cancel" / "actions.csv").read_text(),
            )
            self.assertNotEqual(
                (tmp_path / "edge_3" / "actions.csv").read_text(),
                (tmp_path / "edge_5" / "actions.csv").read_text(),
            )

    def test_hellotrade_btcusdcp_simulation_matches_fixtures(self) -> None:
        """A Quoter on HELLOTRADE.BTCUSDCP, a level venue, with a 0.5 bp edge
        so that it meets HelloTrade's own offers.

        The minute is inside a burst of 0.0002 BTC buys. Six print through
        our asks and fill each for the 0.0002 or 0.00021 traded rather than
        its whole size; the first, at 13:56:46.008, prints at 81635.82,
        through our ask at 81634.5. No bid fills, and no post-only order is
        rejected in this minute; the simulator's unit tests cover both
        reasons one can be.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = (
            self.FIXTURES / "simulations/hellotrade_btcusdcp_2026-10-22_135645_135745"
        )
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy_path = expected_dir / "strategy.json"
        self.assertEqual(expected_config["simulator"]["instrument"], "HELLOTRADE.BTCUSDCP")
        expected_strategy = json.loads(expected_strategy_path.read_text())
        self.assertEqual(expected_strategy["actors"][0]["baseline_edge_bps"], 0.5)
        # A quoting grid of its own rather than the venue tick: one step is
        # 0.06 bps against the 0.5 bps edge, so a reprice moves a meaningful
        # fraction of it instead of a single tick.
        self.assertEqual(expected_strategy["actors"][0]["level_spacing"], 0.5)
        self.assertNotIn("level_queue_model", expected_config["simulator"])

        with self.run_simulation_fixture(expected_dir, expected_config, cargo) as (
            tmp_path,
            expected_result,
        ):
            stats = expected_result["instr_stats"]["HELLOTRADE.BTCUSDCP"]
            self.assertEqual(stats["num_submit_rejects"], 0)
            self.assertEqual(stats["num_fills"], 6)
            self.assertAlmostEqual(stats["pass_volume"], 0.00123)
            self.assertEqual(stats["aggr_volume"], 0.0)
            self.assert_simulation_csvs(tmp_path, expected_dir)
            responses = self.read_responses_and_fills(tmp_path)
            rejects = [row for row in responses if row["response_type"] == "rejected"]
            self.assertEqual(rejects, [])
            fills = [row for row in responses if row["response_type"] == "fill"]
            asks = [row for row in fills if row["side"] == "sell"]
            self.assertEqual(len(asks), 6)
            for ask in asks:
                self.assertIn(ask["quantity"], {"0.0002", "0.00021"})
                self.assertGreater(float(ask["remaining_quantity"]), 0)
            # On the 0.5 quoting grid, not the 0.1 venue tick.
            self.assertEqual(asks[0]["price"], "81634.5")
            self.assertEqual([row for row in fills if row["side"] == "buy"], [])

    def test_a_replayed_feed_the_strategy_does_not_read_changes_nothing(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        fixture = self.FIXTURES / "simulations/hellotrade_btcusdcp_2026-10-22_135645_135745"
        window = json.loads((fixture / "simulation.json").read_text())
        traded = "HELLOTRADE.BTCUSDCP"
        self.assertIn("COINBASE.BTCUSD", window["instruments"])
        midpoint = Midpoint(traded)
        strategy = Strategy(
            actors=[
                Quoter(
                    valuation=midpoint,
                    instrument=traded,
                    quantity=0.001,
                    iterations_widen=1,
                    iterations_max=3,
                    baseline_edge_bps=0.5,
                    prop_skew_entry=0,
                    prop_skew_exit=0,
                    prop_maintain=0,
                )
            ],
            pnl_mark_signal=midpoint,
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1000},
        )

        def actions(directory: Path, instruments: list[str]) -> str:
            output = SimulationOutput(directory, {"actions"})
            StrategySimulation(
                strategy=strategy,
                market_data_root=self.FIXTURES / "market_data",
                start_ns=window["start_ns"],
                end_ns=window["end_ns"],
                output=output,
                simulator=SimulatorConfig(
                    traded, latency_model=receive_latency(50)
                ),
                instruments=instruments,
                tick_sizes=window["tick_sizes"],
            ).run(self.REPO_ROOT, cargo=cargo)
            return output.actions_csv.read_text()

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            traded_only = actions(root / "traded_only", [traded])
            self.assertGreater(len(traded_only.splitlines()), 1)
            self.assertEqual(
                actions(root / "with_unread", window["instruments"]), traded_only
            )

    def test_binance_btcusdt_simulation_matches_fixtures(self) -> None:
        """A Quoter on BINANCE.BTCUSDT, a level venue, at 0.25 bp either side of
        Binance's own midpoint, 0.001 BTC a side: close enough that its quotes
        rest on the 20 levels Binance shows.

        20 fills over the minute, all on three bids as the price falls: each
        is for no more than the trade that caused it, 17 from trades printing
        through the bid and 3 from trades at its price. At 22:22:46 eleven
        trades of about 0.00007 BTC, one taker sweeping the levels down to
        and through our bid at 80488.35, fill it.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = self.FIXTURES / "simulations/binance_btcusdt_2026-10-25_222220_222320"
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy_path = expected_dir / "strategy.json"
        expected_strategy = json.loads(expected_strategy_path.read_text())
        self.assertEqual(expected_config["simulator"]["instrument"], "BINANCE.BTCUSDT")
        self.assertEqual(expected_config["instruments"], ["BINANCE.BTCUSDT"])
        (quoter,) = expected_strategy["actors"]
        self.assertEqual(quoter["instrument"], "BINANCE.BTCUSDT")
        self.assertEqual(quoter["quantity"], 0.001)
        self.assertEqual(quoter["baseline_edge_bps"], 0.25)
        (valuation,) = [
            signal for signal in expected_strategy["signals"] if signal["id"] == quoter["valuation"]
        ]
        self.assertEqual(valuation["type"], "Midpoint")
        self.assertEqual(valuation["instrument"], "BINANCE.BTCUSDT")

        with self.run_simulation_fixture(expected_dir, expected_config, cargo) as (
            tmp_path,
            expected_result,
        ):
            stats = expected_result["instr_stats"]["BINANCE.BTCUSDT"]
            self.assertEqual(stats["num_fills"], 20)
            self.assertAlmostEqual(stats["pass_volume"], 0.003)
            self.assertEqual(stats["aggr_volume"], 0.0)
            self.assertEqual(stats["num_submit_rejects"], 0)
            self.assert_simulation_csvs(tmp_path, expected_dir)
            responses = self.read_responses_and_fills(tmp_path)
            accepted = {
                row["internal_order_id"]: row
                for row in responses
                if row["response_type"] == "accepted"
            }
            fills = [row for row in responses if row["response_type"] == "fill"]
            for fill in fills:
                order = accepted[fill["internal_order_id"]]
                self.assertEqual(fill["side"], order["side"])
                self.assertEqual(fill["price"], order["price"])
            self.assertEqual({fill["side"] for fill in fills}, {"buy"})
            filled = Counter()
            for fill in fills:
                filled[fill["internal_order_id"]] += float(fill["quantity"])
            self.assertLessEqual(max(filled.values()), 0.001 + 1e-12)
            swept = [fill for fill in fills if fill["price"] == "80488.35"]
            self.assertEqual(len(swept), 11)
            self.assertEqual(swept[-1]["remaining_quantity"], "0")
            for reject in (row for row in responses if row["response_type"] == "rejected"):
                self.assertEqual(reject["response_detail"], "post_only_would_cross_resting_liquidity")
                if reject["side"] == "buy":
                    self.assertGreaterEqual(float(reject["price"]), float(reject["best_ask_price"]))
                else:
                    self.assertLessEqual(float(reject["price"]), float(reject["best_bid_price"]))

    def test_binance_btcusdtp_simulation_matches_fixtures(self) -> None:
        """The same Quoter on BINANCE.BTCUSDTP, Binance's BTC perpetual: 0.25 bp
        either side of its own midpoint, 0.001 BTC a side.

        23 fills over the minute, all from trades: 18 at an order's own price
        and 5 printing through it. At 13:35:52 an ask at 81867.9 joins behind
        0.001 BTC; a 0.021 trade there takes the quantity ahead of it and
        fills it. The perpetual moves faster than the 50 ms request latency
        often enough that three post-only orders arrive already crossed and
        are rejected.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = self.FIXTURES / "simulations/binance_btcusdtp_2026-10-22_133500_133600"
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy_path = expected_dir / "strategy.json"
        expected_strategy = json.loads(expected_strategy_path.read_text())
        self.assertEqual(expected_config["simulator"]["instrument"], "BINANCE.BTCUSDTP")
        self.assertEqual(expected_config["instruments"], ["BINANCE.BTCUSDTP"])
        (quoter,) = expected_strategy["actors"]
        self.assertEqual(quoter["instrument"], "BINANCE.BTCUSDTP")
        self.assertEqual(quoter["quantity"], 0.001)
        self.assertEqual(quoter["baseline_edge_bps"], 0.25)
        (valuation,) = [
            signal for signal in expected_strategy["signals"] if signal["id"] == quoter["valuation"]
        ]
        self.assertEqual(valuation["type"], "Midpoint")
        self.assertEqual(valuation["instrument"], "BINANCE.BTCUSDTP")

        with self.run_simulation_fixture(expected_dir, expected_config, cargo) as (
            tmp_path,
            expected_result,
        ):
            stats = expected_result["instr_stats"]["BINANCE.BTCUSDTP"]
            self.assertEqual(stats["num_fills"], 23)
            self.assertAlmostEqual(stats["pass_volume"], 0.023)
            self.assertEqual(stats["aggr_volume"], 0.0)
            self.assertEqual(stats["num_submit_rejects"], 3)
            self.assert_simulation_csvs(tmp_path, expected_dir)
            responses = self.read_responses_and_fills(tmp_path)
            accepted = {
                row["internal_order_id"]: row
                for row in responses
                if row["response_type"] == "accepted"
            }
            fills = [row for row in responses if row["response_type"] == "fill"]
            for fill in fills:
                order = accepted[fill["internal_order_id"]]
                self.assertEqual(fill["side"], order["side"])
                self.assertEqual(fill["price"], order["price"])
            self.assertEqual({fill["side"] for fill in fills}, {"buy", "sell"})
            filled = Counter()
            for fill in fills:
                filled[fill["internal_order_id"]] += float(fill["quantity"])
            self.assertLessEqual(max(filled.values()), 0.001 + 1e-12)
            (queued,) = [fill for fill in fills if abs(float(fill["price"]) - 81867.9) < 1e-6]
            self.assertEqual(queued["quantity"], "0.001")
            for reject in (row for row in responses if row["response_type"] == "rejected"):
                self.assertEqual(reject["response_detail"], "post_only_would_cross_resting_liquidity")
                if reject["side"] == "buy":
                    self.assertGreaterEqual(float(reject["price"]), float(reject["best_ask_price"]))
                else:
                    self.assertLessEqual(float(reject["price"]), float(reject["best_bid_price"]))

    def test_binance_ethusdtp_diff_depth_simulation_matches_fixtures(self) -> None:
        """A Quoter on BINANCE.ETHUSDTP fed by Binance's diff-depth
        stream: 0.25 bp either side of its own midpoint, 0.01 ETH a side.

        The recording sends changes every 100 ms and an image of the whole
        book each minute, so the simulator reads it as a feed of changes
        rather than images. Replay seeds from the 13:30:00 image; the
        Quoter's 17 fills are all passive, at its orders' prices.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        instrument = "BINANCE.ETHUSDTP"
        expected_dir = self.FIXTURES / "simulations/binance_ethusdtp_2026-11-19_133005_133055"
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy_path = expected_dir / "strategy.json"
        expected_strategy = json.loads(expected_strategy_path.read_text())
        self.assertEqual(expected_config["simulator"]["instrument"], instrument)
        self.assertEqual(expected_config["instruments"], [instrument])
        (quoter,) = expected_strategy["actors"]
        self.assertEqual(quoter["instrument"], instrument)
        self.assertEqual(quoter["quantity"], 0.01)
        self.assertEqual(quoter["baseline_edge_bps"], 0.25)

        with self.run_simulation_fixture(expected_dir, expected_config, cargo) as (
            tmp_path,
            expected_result,
        ):
            stats = expected_result["instr_stats"][instrument]
            self.assertEqual(stats["num_fills"], 17)
            self.assertAlmostEqual(stats["pass_volume"], 0.15)
            self.assertEqual(stats["aggr_volume"], 0.0)
            self.assert_simulation_csvs(tmp_path, expected_dir)
            responses = self.read_responses_and_fills(tmp_path)

        accepted = {
            row["internal_order_id"]: row for row in responses if row["response_type"] == "accepted"
        }
        fills = [row for row in responses if row["response_type"] == "fill"]
        self.assertEqual({fill["side"] for fill in fills}, {"buy", "sell"})
        filled = Counter()
        for fill in fills:
            order = accepted[fill["internal_order_id"]]
            self.assertEqual(fill["side"], order["side"])
            self.assertEqual(fill["price"], order["price"])
            filled[fill["internal_order_id"]] += float(fill["quantity"])
        self.assertLessEqual(max(filled.values()), 0.01 + 1e-12)
        for reject in (row for row in responses if row["response_type"] == "rejected"):
            self.assertEqual(reject["response_detail"], "post_only_would_cross_resting_liquidity")

    def run_level_venue_quoter(
        self, fixture: str, instrument: str, *, rejects_cross_the_strategys_book: bool = True,
        window: str = "2026-10-26_023020_023120",
    ) -> tuple[dict, list[dict]]:
        """Run a level venue's Quoter fixture: 0.25 bp either side of the
        venue's own midpoint, 0.001 BTC a side, over 02:30:20-02:31:20 UTC on
        2026-10-26 or `window`. Replay starts at the recording's start, so the book is
        seeded from the snapshot the venue sent on subscribe.

        Checks what holds on every level venue, and returns the instrument's
        stats and the responses for the venue's own checks: fills come at the
        order's price and side, for no more than its size, and only post-only
        orders crossing the book are rejected, against the venue's liquidity
        or what our orders already took from it. A `modify` Quoter's new order
        is also rejected when the order it replaces has already left the book.
        Unless `rejects_cross_the_strategys_book` is false, as on venue time,
        each post-only reject crosses the book the strategy had seen.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = self.FIXTURES / "simulations" / f"{fixture}_{window}"
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy_path = expected_dir / "strategy.json"
        expected_strategy = json.loads(expected_strategy_path.read_text())
        self.assertEqual(expected_config["simulator"]["instrument"], instrument)
        self.assertEqual(expected_config["instruments"], [instrument])
        self.assertLess(expected_config["init_ns"], expected_config["start_ns"])
        (quoter,) = expected_strategy["actors"]
        self.assertEqual(quoter["instrument"], instrument)
        self.assertEqual(quoter["quantity"], 0.001)
        self.assertEqual(quoter["baseline_edge_bps"], 0.25)
        (valuation,) = [
            signal for signal in expected_strategy["signals"] if signal["id"] == quoter["valuation"]
        ]
        self.assertEqual(valuation["type"], "Midpoint")
        self.assertEqual(valuation["instrument"], instrument)

        with self.run_simulation_fixture(expected_dir, expected_config, cargo) as (
            tmp_path,
            expected_result,
        ):
            self.assert_simulation_csvs(tmp_path, expected_dir)
            responses = self.read_responses_and_fills(tmp_path)

        stats = expected_result["instr_stats"][instrument]
        self.assertEqual(stats["aggr_volume"], 0.0)
        accepted = {
            row["internal_order_id"]: row for row in responses if row["response_type"] == "accepted"
        }
        fills = [row for row in responses if row["response_type"] == "fill"]
        self.assertEqual(len(fills), stats["num_fills"])
        self.assertEqual({fill["side"] for fill in fills}, {"buy", "sell"})
        filled = Counter()
        for fill in fills:
            order = accepted[fill["internal_order_id"]]
            self.assertEqual(fill["side"], order["side"])
            self.assertEqual(fill["price"], order["price"])
            filled[fill["internal_order_id"]] += float(fill["quantity"])
        self.assertLessEqual(max(filled.values()), 0.001 + 1e-12)
        for reject in (row for row in responses if row["response_type"] == "rejected"):
            if (
                quoter["price_change_mode"] == "modify"
                and reject["response_detail"] == "replaced order already left the book"
            ):
                continue
            self.assertIn(
                reject["response_detail"],
                {
                    "post_only_would_cross_resting_liquidity",
                    "post_only_would_cross_simulated_liquidity",
                },
            )
            if not rejects_cross_the_strategys_book:
                continue
            if reject["side"] == "buy":
                self.assertGreaterEqual(float(reject["price"]), float(reject["best_ask_price"]))
            else:
                self.assertLessEqual(float(reject["price"]), float(reject["best_bid_price"]))
        return stats, responses

    @staticmethod
    def fills_at(responses: list[dict], price: str) -> list[dict]:
        return [row for row in responses if row["response_type"] == "fill" and row["price"] == price]

    def test_bybit_btcusdt_simulation_matches_fixtures(self) -> None:
        """BYBIT.BTCUSDT, a level venue that sends changes to its levels after
        the trades that move them.

        16 fills, 13 orders filled in full (0.013 BTC). Its 16 post-only
        crosses hold sides but never stop the strategy: expected rejects stop
        it only by their own run.
        """
        stats, responses = self.run_level_venue_quoter("bybit_btcusdt", "BYBIT.BTCUSDT")
        self.assertEqual(stats["num_fills"], 16)
        self.assertAlmostEqual(stats["pass_volume"], 0.013)
        self.assertEqual(stats["num_submit_rejects"], 16)
        (first,) = self.fills_at(responses, "79587.6")
        self.assertEqual((first["side"], first["quantity"]), ("sell", "0.001"))

    def test_bybit_btcusdtp_simulation_matches_fixtures(self) -> None:
        """BYBIT.BTCUSDTP, Bybit's BTC perpetual. Its book is dense enough
        that our orders sometimes join behind shown quantity. 16 fills at
        0.25 bp (0.016 BTC) and 9 post-only crosses.
        """
        stats, responses = self.run_level_venue_quoter("bybit_btcusdtp", "BYBIT.BTCUSDTP")
        self.assertEqual(stats["num_fills"], 16)
        self.assertAlmostEqual(stats["pass_volume"], 0.016)
        self.assertEqual(stats["num_submit_rejects"], 9)

    def test_venue_time_stream_matches_public_windows(self) -> None:
        from tests.fixtures.market_data.external.generate_synthetic import (
            _book_snapshot, _canonical_row, _write_avro_ocf,
        )

        if not shutil.which("cargo"):
            self.skipTest("cargo is required to run the Rust simulation backend")
        fixture = self.FIXTURES / "simulations/bybit_btcusdtp_venue_time_2026-10-26_023020_023120"
        config = json.loads((fixture / "simulation.json").read_text())
        strategy = json.loads((fixture / "strategy.json").read_text())
        instrument = "BYBIT.BTCUSDTP"
        strategy["feed_settings"] = {instrument: {"archive_source": "external"}}
        init = config["init_ns"]
        boundary = init + 60_000_000_000
        end = boundary + 500_000_000
        # File order straddles the window boundary backwards. The public
        # replay warms up on 79000 and begins quoting at 80000. A simulator
        # left on 79000 would reject the first post-only bid.
        rows = [
            _canonical_row(
                timestamp, "BYBIT", instrument, "default", seq,
                [_book_snapshot([(mid - 1, 1)], [(mid + 1, 1)])],
            )
            for seq, (timestamp, mid) in enumerate([
                (boundary + 1_000_000, 80000), (boundary - 1_000_000, 79000),
            ])
        ]
        rows[0]["sourceSequence"] = str(2**64 - 1)
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            day = root / "external/bybit/btcusdtp/default/2026/10/26"
            _write_avro_ocf(day / f"{init}_{end}.avro", {}, rows)
            (root / "strategy.json").write_text(json.dumps(strategy))
            config.update(market_data_root=tmp, start_ns=boundary, end_ns=end,
                          output={"actions_csv": str(root / "single.csv")})
            path = root / "simulation.json"
            path.write_text(json.dumps(config))
            result = run_strategy_simulation_binary(path, self.REPO_ROOT)
            self.assertEqual(result.returncode, 0, result.stderr)
            stats = json.loads(result.stdout)["instr_stats"][instrument]
            self.assertGreaterEqual(stats["num_submit_successes"], 2)
            self.assertEqual(stats["num_submit_rejects"], 0)

            # The public packet, not the warmup or private venue stream,
            # must identify the quotes in both replay paths.
            with (root / "single.csv").open() as handle:
                submits = [row for row in csv.DictReader(handle) if row["action_type"] == "submit"]
            self.assertTrue(submits)
            for row in submits:
                self.assertEqual(row["trigger_exchange"], "BYBIT")
                self.assertEqual(row["trigger_instrument"], instrument)
                self.assertEqual(row["trigger_channel"], "default")
                self.assertEqual(row["trigger_publisher_session_id"], "synthetic-session-1")
                self.assertEqual(row["trigger_publisher_sequence"], "0")
                self.assertEqual(row["trigger_source_sequence"], str(2**64 - 1))
            config.pop("output")
            strategy_path = config.pop("strategy_path")
            config["strategy_cases"] = [
                {"name": name, "strategy_path": strategy_path,
                 "output": {"actions_csv": str(root / f"{name}.csv")}}
                for name in ("first", "second")
            ]
            path.write_text(json.dumps(config))
            result = run_strategy_simulation_binary(path, self.REPO_ROOT)
            self.assertEqual(result.returncode, 0, result.stderr)
            for name in ("first", "second"):
                self.assertEqual((root / f"{name}.csv").read_bytes(), (root / "single.csv").read_bytes())

    def test_recorded_latency_replaces_fixed_latency_on_recorded_data(self) -> None:
        """A trace of the fixed latencies reproduces the venue-time fixture
        exactly. The same trace with every leg slowed to 400 ms for five
        seconds in the middle changes nothing before the spike starts, and
        times each request sent during it by the trace.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")
        ms = 1_000_000
        fixture = self.FIXTURES / "simulations/bybit_btcusdtp_venue_time_2026-10-26_023020_023120"
        config = json.loads((fixture / "simulation.json").read_text())
        start, end = config["start_ns"], config["end_ns"]
        spike = start + 30_000 * ms

        def simulator(points: list[tuple[int, int | None]]) -> dict[str, Any]:
            """Fallbacks far from the fixture's latencies, which the samples must
            override. A point without a latency takes the fixture's."""
            def leg(fixed: int) -> list[tuple[int, int]]:
                return [(at, (fixed if value is None else value) * ms) for at, value in points]

            return SimulatorConfig(
                "BYBIT.BTCUSDTP",
                RecordedVenue(
                    alo_submit=leg(45),
                    non_alo_submit=leg(45),
                    cancel=leg(45),
                    response=leg(5),
                    fallback_alo_submit_ms=900,
                    fallback_non_alo_submit_ms=900,
                    fallback_cancel_ms=900,
                    fallback_response_ms=900,
                ),
            ).to_dict()

        constant = {**config, "simulator": simulator([(start, None), (end, None)])}
        with self.run_simulation_fixture(fixture, constant, cargo) as (tmp_path, _):
            self.assert_simulation_csvs(tmp_path, fixture)

        spiked = {**config, "simulator": simulator([
            (start, None), (spike - 1, None), (spike, 400), (spike + 5_000 * ms, 400),
            (spike + 5_000 * ms + 1, None), (end, None),
        ])}
        with TemporaryDirectory() as directory:
            root = Path(directory)
            spiked["market_data_root"] = str(self.FIXTURES / "market_data")
            spiked["output"] = {f"{name}_csv": str(root / f"{name}.csv") for name in SIMULATION_CSVS}
            (root / "simulation.json").write_text(json.dumps(spiked))
            shutil.copyfile(fixture / "strategy.json", root / "strategy.json")
            completed = run_strategy_simulation_binary(
                root / "simulation.json", self.REPO_ROOT, cargo=cargo
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)

            def rows(directory: Path, name: str) -> list[dict[str, str]]:
                with open(directory / f"{name}.csv", newline="") as file:
                    return list(csv.DictReader(file))

            def before_spike(directory: Path, name: str) -> list[dict[str, str]]:
                return [row for row in rows(directory, name) if int(row["timestamp"]) < spike]

            for name in ("actions", "responses", "fills"):
                self.assertEqual(before_spike(root, name), before_spike(fixture, name))
            self.assertGreater(len(before_spike(root, "actions")), 0)

            sent = {
                row["internal_order_id"]: int(row["timestamp"])
                for row in rows(root, "actions")
                if row["action_type"] == "submit"
                and spike <= int(row["timestamp"]) < spike + 4_000 * ms
            }
            round_trips = {
                int(row["timestamp"]) - sent[row["internal_order_id"]]
                for row in rows(root, "responses")
                if row["response_type"] == "accepted" and row["internal_order_id"] in sent
            }
            # 400 ms to the venue and 400 ms back.
            self.assertEqual(round_trips, {800 * ms})

    def test_batch_prices_follow_warmup_before_first_active_clock(self) -> None:
        """A clock at start sees a wide book. The first active packet restores
        the first warmup ask, which is now executable at unchanged fair value.
        """
        from tests.fixtures.market_data.external.generate_synthetic import (
            _book_snapshot, _canonical_row, _write_avro_ocf,
        )

        if not shutil.which("cargo"):
            self.skipTest("cargo is required to run the Rust simulation backend")
        fixture = self.FIXTURES / "simulations/bybit_btcusdtp_venue_time_2026-10-26_023020_023120"
        config = json.loads((fixture / "simulation.json").read_text())
        strategy = json.loads((fixture / "strategy.json").read_text())
        instrument = "BYBIT.BTCUSDTP"
        strategy["feed_settings"] = {instrument: {"archive_source": "external"}}
        strategy["actors"] = [{
            "id": "Aggressor:test", "type": "Aggressor", "instrument": instrument,
            "valuation": "Constant:fair", "quantity": 0.001, "iterations_max": 5,
            "baseline_edge_bps": 0, "prop_skew_entry": 0, "prop_skew_exit": 0,
        }]
        strategy["pnl_mark_signal"] = "Constant:fair"
        strategy["signals"] = [
            {"id": "Constant:fair", "type": "Constant", "value": 80001.5},
            {"id": "TimeClock:tick", "type": "TimeClock", "interval_seconds": 1},
        ]
        start = config["start_ns"]
        init, end = start - 500_000_000, start + 500_000_000
        rows = [
            _canonical_row(
                ts, "BYBIT", instrument, "default", seq,
                [_book_snapshot([(80000 - width, 1)], [(80000 + width, 1)])],
            )
            for seq, (ts, width) in enumerate([
                (init + 1_000_000, 1), (start - 3_000_000, 2), (start + 100_000_000, 1),
            ])
        ]
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            day = root / "external/bybit/btcusdtp/default/2026/10/26"
            _write_avro_ocf(day / f"{init}_{end}.avro", {}, rows)
            (root / "strategy.json").write_text(json.dumps(strategy))
            config.update(market_data_root=tmp, init_ns=init, end_ns=end)
            config.pop("output")
            config.pop("strategy_path")

            def run(**settings: Any) -> dict:
                path = root / "simulation.json"
                path.write_text(json.dumps({**config, **settings}))
                result = run_strategy_simulation_binary(path, self.REPO_ROOT)
                self.assertEqual(result.returncode, 0, result.stderr)
                return json.loads(result.stdout)

            single = run(strategy_path="strategy.json", output={})
            self.assertEqual(single["instr_stats"][instrument]["num_fills"], 5)
            batch = run(strategy_cases=[
                {"name": name, "strategy_path": "strategy.json", "output": {}}
                for name in ("first", "second")
            ])
            self.assertEqual(batch["strategies"], {"first": single, "second": single})

    def test_batch_retains_last_valid_warmup_mark(self) -> None:
        from tests.fixtures.market_data.external.generate_synthetic import (
            _book_snapshot, _canonical_row, _write_avro_ocf,
        )

        if not shutil.which("cargo"):
            self.skipTest("cargo is required to run the Rust simulation backend")
        fixture = self.FIXTURES / "simulations/bybit_btcusdtp_venue_time_2026-10-26_023020_023120"
        config = json.loads((fixture / "simulation.json").read_text())
        strategy = json.loads((fixture / "strategy.json").read_text())
        instrument = "BYBIT.BTCUSDTP"
        strategy["feed_settings"] = {instrument: {"archive_source": "external"}}
        init = config["init_ns"]
        start = config["start_ns"]
        end = start + 500_000_000
        # The second warmup midpoint replaces the first. A one-sided book
        # invalidates it before trading starts and stays invalid through the end.
        rows = [
            _canonical_row(
                timestamp, "BYBIT", instrument, "default", seq,
                [_book_snapshot([(bid, 1)], [(bid + 2, 1)] if two_sided else [])],
            )
            for seq, (timestamp, bid, two_sided) in enumerate([
                (init + 1_000_000, 78999, True),
                (start - 3_000_000, 79999, True),
                (start - 2_000_000, 79999, False),
                (start + 1_000_000, 79999, False),
            ])
        ]
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            day = root / "external/bybit/btcusdtp/default/2026/10/26"
            _write_avro_ocf(day / f"{init}_{end}.avro", {}, rows)
            (root / "strategy.json").write_text(json.dumps(strategy))
            config.pop("output")
            strategy_path = config.pop("strategy_path")
            config.update(market_data_root=tmp, end_ns=end, strategy_cases=[
                {"name": name, "strategy_path": strategy_path, "output": {}}
                for name in ("first", "second")
            ])
            path = root / "simulation.json"
            path.write_text(json.dumps(config))
            result = run_strategy_simulation_binary(path, self.REPO_ROOT)
            self.assertEqual(result.returncode, 0, result.stderr)
            for summary in json.loads(result.stdout)["strategies"].values():
                self.assertEqual(summary["instr_stats"][instrument]["ending_mark_price"], 80000)

    def test_private_fills_are_independent_of_batch_peer_deadlines(self) -> None:
        """Different quote widths give the two cases different order deadlines."""
        if not shutil.which("cargo"):
            self.skipTest("cargo is required to run the Rust simulation backend")
        fixture = self.FIXTURES / "simulations/bybit_btcusdtp_venue_time_2026-10-26_023020_023120"

        def run(root: Path, config: dict[str, Any], **settings: Any) -> None:
            path = root / "simulation.json"
            path.write_text(json.dumps({**config, **settings}))
            result = run_strategy_simulation_binary(path, self.REPO_ROOT)
            self.assertEqual(result.returncode, 0, result.stderr)

        for clock, latency, peer_edge in [("venue", 2, 0.35), ("receive", 10, 0.05)]:
            with self.subTest(clock=clock), TemporaryDirectory() as tmp:
                root = Path(tmp)
                config = json.loads((fixture / "simulation.json").read_text())
                config["market_data_root"] = str(self.FIXTURES / "market_data")
                simulator = config["simulator"]
                model = receive_latency(latency)
                if clock == "venue":
                    model = venue_latency(latency, response_ms=1)
                simulator["latency_model"] = model.to_dict()
                if clock == "receive":
                    simulator["latency_model"]["fill_delta_vs_md_ms"] = -latency
                    config["end_ns"] -= latency * 1_000_000  # Leave data for lookahead.

                strategy = fixture / config.pop("strategy_path")
                peer = json.loads(strategy.read_text())
                peer["actors"][0]["baseline_edge_bps"] = peer_edge
                peer_path = root / "peer.json"
                peer_path.write_text(json.dumps(peer))
                outputs = config.pop("output")

                cases = []
                for name, path in [("original", strategy), ("peer", peer_path)]:
                    output = {key: str(root / name / key) for key in outputs}
                    run(root, config, strategy_path=str(path), output=output)
                    cases.append({
                        "name": name,
                        "strategy_path": str(path),
                        "output": {key: str(root / "batch" / name / key) for key in outputs},
                    })
                run(root, config, strategy_cases=cases)
                for case in cases:
                    for key, actual in case["output"].items():
                        expected = root / case["name"] / key
                        self.assertEqual(Path(actual).read_bytes(), expected.read_bytes(), str(expected))

    def test_batch_venue_deadlines_match_single_case_replay(self) -> None:
        """Delayed acknowledgements and fill-triggered requotes keep their exact timing."""
        self.assert_batch_matches_fixture("bybit_btcusdtp_venue_time_2026-10-26_023020_023120")

    def test_order_events_between_packets_are_answered_in_time_order(self) -> None:
        """The pool can go minutes without a packet while acks and cancels come due."""
        name = "univ3_monusdc_3000_2026-11-29_081510_110000"
        self.assert_batch_matches_fixture(name)
        with (self.FIXTURES / "simulations" / name / "actions.csv").open() as handle:
            times = [int(row["timestamp"]) for row in csv.DictReader(handle)]
        self.assertEqual(times, sorted(times))

    def test_batch_ignores_signals_no_case_reads(self) -> None:
        """Signals that change at the end of most packets and clock ticks, but
        that no Actor or PnL mark reads, leave a batch's outputs alone."""
        name = "kuru2_monusdc_20261204"
        strategy = json.loads((self.FIXTURES / "simulations" / name / "strategy.json").read_text())
        price = next(s["id"] for s in strategy["signals"] if s["type"] == "PriceForNotional")
        unread = [
            {"id": "Aggregate:unread", "type": "Aggregate", "input_signal": price, "mode": "count"},
            {"id": "Aggregate:unread_last", "type": "Aggregate", "input_signal": price, "mode": "last"},
        ]
        self.assert_batch_matches_fixture(name, unread)

    def assert_batch_matches_fixture(
        self, name: str, extra_signals: list[dict[str, Any]] | None = None
    ) -> None:
        if not shutil.which("cargo"):
            self.skipTest("cargo is required to run the Rust simulation backend")
        fixture = self.FIXTURES / "simulations" / name
        config = json.loads((fixture / "simulation.json").read_text())
        config["market_data_root"] = str(self.FIXTURES / "market_data")
        strategy = fixture / config.pop("strategy_path")
        outputs = config.pop("output")
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            if extra_signals:
                extended = json.loads(strategy.read_text())
                extended["signals"] += extra_signals
                strategy = root / "strategy.json"
                strategy.write_text(json.dumps(extended))
            config["strategy_cases"] = [
                {
                    "name": name,
                    "strategy_path": str(strategy),
                    "output": {
                        key: str(root / name / Path(path).name)
                        for key, path in outputs.items()
                    },
                }
                for name in ("first", "second")
            ]
            path = root / "simulation.json"
            path.write_text(json.dumps(config))
            result = run_strategy_simulation_binary(path, self.REPO_ROOT)
            self.assertEqual(result.returncode, 0, result.stderr)
            for case in config["strategy_cases"]:
                for output in case["output"].values():
                    actual = Path(output)
                    self.assertEqual(actual.read_bytes(), (fixture / actual.name).read_bytes())

    def test_bybit_btcusdtp_venue_time_simulation_matches_fixtures(self) -> None:
        """The BYBIT.BTCUSDTP Quoter on venue time: the simulator matches on
        Bybit's matching engine time, requests reach it 45 ms after they are
        sent, and responses reach the strategy 5 ms after Bybit stamps them,
        the same 50 ms round trip as the receive-time fixture.

        Bybit stamped this minute's events about 110 ms before the recorder
        received them, so every fill reaches the strategy before the trade
        that caused it: at Bybit's millisecond plus 5 ms. 20 fills rather
        than the receive-time fixture's 15, as orders matched on Bybit's
        clock meet the trades at different times.

        That lead shows in the rejects. After ten of the fills the Quoter
        requotes at once on a book that does not yet show the trade, and
        Bybit rejects the new post-only order 50 ms later against the price
        the trade left: a reject the strategy's own book cannot explain.
        """
        stats, responses = self.run_level_venue_quoter(
            "bybit_btcusdtp_venue_time",
            "BYBIT.BTCUSDTP",
            rejects_cross_the_strategys_book=False,
        )
        self.assertEqual(stats["num_fills"], 20)
        self.assertAlmostEqual(stats["pass_volume"], 0.02)
        self.assertEqual(stats["num_submit_rejects"], 13)
        fills = [row for row in responses if row["response_type"] == "fill"]
        for fill in fills:
            venue_ns = int(fill["timestamp"]) - 5_000_000
            self.assertEqual(venue_ns % 1_000_000, 0, fill["timestamp"])

        def crosses_the_strategys_book(reject: dict) -> bool:
            if reject["side"] == "buy":
                return float(reject["price"]) >= float(reject["best_ask_price"])
            return float(reject["price"]) <= float(reject["best_bid_price"])

        rejects = [row for row in responses if row["response_type"] == "rejected"]
        unexplained = [row for row in rejects if not crosses_the_strategys_book(row)]
        self.assertEqual(len(unexplained), 10)
        fill_times = {int(fill["timestamp"]) for fill in fills}
        for reject in unexplained:
            self.assertIn(int(reject["timestamp"]) - 50_000_000, fill_times, reject["timestamp"])

    def test_coinbase_btcusd_simulation_matches_fixtures(self) -> None:
        """COINBASE.BTCUSD, a level venue whose changes usually show a trade
        before the trade itself arrives. Cancels wait for the submit ack
        because Coinbase's batch_cancel takes the exchange order_id rather
        than a client order ID.

        14 fills, 0.01331461 BTC, from changes showing the other side at or
        through our quotes: the trades that follow find those orders already
        filled.
        """
        stats, responses = self.run_level_venue_quoter("coinbase_btcusd", "COINBASE.BTCUSD")
        self.assertEqual(stats["num_fills"], 14)
        self.assertAlmostEqual(stats["pass_volume"], 0.01331461)
        self.assertEqual(stats["num_submit_rejects"], 12)
        for price, side in (("79481.72", "sell"), ("79486.53", "sell")):
            (fill,) = self.fills_at(responses, price)
            self.assertEqual((fill["side"], fill["quantity"]), (side, "0.001"))

    def test_hyperliquid_btcusdcp_simulation_matches_fixtures(self) -> None:
        """HYPERLIQUID.BTCUSDCP, a level venue that sends an image of 20
        levels a side, each block's a tenth of a millisecond before that
        block's trades. The Quoter reprices with modifies, which Hyperliquid
        lets it send before the last one is answered.

        13 fills on a $1 tick (0.011 BTC). When the ask at 79551
        disappears, a delayed buy of 0.00205 BTC only reaches the orders
        ahead of us. Our ask fills when the bid moves up to 79551.
        Five submits reach the book after
        the price has moved through them and are rejected as post-only
        crossings. Five modifies name an order that filled before the modify
        arrived, or the new order of such a modify, and are rejected because
        it already left the book; once the fill is known, the chain is not
        extended. The cancel sent on that fill is dropped unanswered when its
        order's modify is rejected, as a cancel is when its order fills. The
        Quoter reaches its -0.005 short limit and quotes only bids while at
        it. No modify crosses in this minute; the simulator's unit tests
        cover one.
        """
        stats, responses = self.run_level_venue_quoter(
            "hyperliquid_btcusdcp", "HYPERLIQUID.BTCUSDCP"
        )
        self.assertEqual(stats["num_fills"], 13)
        self.assertAlmostEqual(stats["pass_volume"], 0.011)
        self.assertEqual(stats["num_submit_rejects"], 10)
        self.assertEqual(stats["num_cancel_rejects"], 0)
        self.assertEqual(stats["min_position"], -0.005)
        details = Counter(
            row["response_detail"] for row in responses if row["response_type"] == "rejected"
        )
        self.assertEqual(
            details,
            {
                "post_only_would_cross_resting_liquidity": 5,
                "replaced order already left the book": 5,
            },
        )


    def test_lighter_btcusdcp_simulation_matches_fixtures(self) -> None:
        """LIGHTER.BTCUSDCP before `ticker`, when it sent changes after its
        trades. Its trades are often 0.0002 BTC, so a taker sweeping levels
        fills our quotes in parts: 22 fills, 0.01077 BTC, including four
        partial fills on a bid at 79565.9. On Lighter a change that crosses
        an order whose cancel is in flight fills nothing.
        """
        stats, responses = self.run_level_venue_quoter("lighter_btcusdcp", "LIGHTER.BTCUSDCP")
        self.assertEqual(stats["num_fills"], 22)
        self.assertAlmostEqual(stats["pass_volume"], 0.01077)
        self.assertEqual(stats["num_submit_rejects"], 8)
        swept = [
            row
            for row in responses
            if row["response_type"] == "fill" and abs(float(row["price"]) - 79565.9) < 1e-6
        ]
        self.assertEqual(len(swept), 4)
        self.assertAlmostEqual(sum(float(row["quantity"]) for row in swept), 0.00084)

    def test_kraken_futures_btcusdp_simulation(self) -> None:
        """A post-only Quoter trades against the recorded Unified level book."""
        fixture = self.FIXTURES / "simulations" / "kraken_futures_btcusdp_2026-12-20"
        spec = json.loads((fixture / "simulation.json").read_text())
        with TemporaryDirectory() as directory:
            tmp = Path(directory)
            spec["strategy_path"] = str(fixture / "strategy.json")
            spec["market_data_root"] = str(self.FIXTURES / "market_data")
            spec["output"] = {
                key: str(tmp / Path(path).name) for key, path in spec["output"].items()
            }
            config = tmp / "simulation.json"
            instrument = "KRAKEN.BTCUSDP"
            spec["tick_sizes"][instrument] = 0.1
            config.write_text(json.dumps(spec))
            invalid = run_strategy_simulation_binary(config, self.REPO_ROOT)
            self.assertNotEqual(invalid.returncode, 0)
            self.assertIn("positive multiple", invalid.stderr)

            # The recorded one-dollar tick takes precedence over the generic
            # fallback when the spec has no override for this instrument.
            spec["default_tick_size"] = 0.000001
            del spec["tick_sizes"][instrument]
            config.write_text(json.dumps(spec))
            result = run_strategy_simulation_binary(config, self.REPO_ROOT)
            self.assertEqual(result.returncode, 0, result.stderr)
            summary = self.load_result_fixture(fixture, result.stdout)
            stats = summary["instr_stats"]["KRAKEN.BTCUSDP"]
            self.assertEqual(stats["aggr_volume"], 0)
            # Six fills from trades and twelve from crossing book updates.
            # One resting order fills in two parts.
            self.assertEqual(stats["num_fills"], 18)
            self.assertAlmostEqual(stats["pass_volume"], 0.017)
            self.assertAlmostEqual(stats["ending_position"], 0.001)
            for name in ("actions.csv", "responses.csv", "fills.csv", "states.csv"):
                self.assert_matches_fixture(tmp, fixture, name)

    def test_arcus_btcusdgp_simulation_matches_fixtures(self) -> None:
        """Nine passive fills over 20 s of live data: one from a ten-trade sell
        sweep, the rest from the book moving through the Quoter's prices.
        """
        stats, responses = self.run_level_venue_quoter(
            "arcus_btcusdgp", "ARCUS.BTCUSDGP", window="2026-12-28"
        )
        self.assertEqual(stats["num_fills"], 9)
        self.assertEqual(stats["num_submit_rejects"], 6)
        self.assertAlmostEqual(stats["pass_volume"], 0.009)
        self.assertAlmostEqual(stats["ending_position"], 0.003)
        fills = [row for row in responses if row["response_type"] == "fill"]
        (swept,) = [row for row in fills if row["timestamp"].startswith("1798421173")]
        self.assertEqual((swept["side"], float(swept["price"])), ("buy", 48976.4))
        for fill in fills:
            self.assertAlmostEqual(float(fill["fee_quote"]), float(fill["price"]) * 0.001 * 1.5e-4)

    def test_edgex_btcusdcp_simulation_matches_fixtures(self) -> None:
        """The book moves through two asks, then three bids. All five fills are passive."""
        stats, responses = self.run_level_venue_quoter(
            "edgex_btcusdcp", "EDGEX.BTCUSDCP", window="2026-12-21"
        )
        self.assertEqual(stats["num_fills"], 5)
        self.assertEqual(stats["num_submit_rejects"], 6)
        self.assertAlmostEqual(stats["pass_volume"], 0.005)
        self.assertEqual(stats["ending_position"], 0.001)
        for fill in (row for row in responses if row["response_type"] == "fill"):
            self.assertAlmostEqual(float(fill["fee_quote"]), float(fill["price"]) * 0.001 * 4e-4)

    def test_extended_btcusdcp_simulation_matches_fixtures(self) -> None:
        """EXTENDED.BTCUSDCP, a level venue merging 100 ms full-depth deltas
        with 10 ms BBO snapshots and a 5 ms book lead. A post-only modify
        Quoter over 65 s of 2026-12-11 live data produces 17 passive fills
        (0.016 BTC at 0 bps maker fee, including a partial fill at 46827).
        """
        fixture = self.FIXTURES / "simulations" / "extended_btcusdcp_2026-12-11"
        spec = json.loads((fixture / "simulation.json").read_text(encoding="utf-8"))
        with TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            (tmp / "strategy.json").write_text(
                (fixture / "strategy.json").read_text(encoding="utf-8"), encoding="utf-8"
            )
            spec["market_data_root"] = str(self.FIXTURES / "market_data")
            spec["output"] = {
                "actions_csv": str(tmp / "actions.csv"),
                "responses_csv": str(tmp / "responses.csv"),
                "fills_csv": str(tmp / "fills.csv"),
                "states_csv": str(tmp / "states.csv"),
            }
            spec_path = tmp / "simulation.json"
            spec_path.write_text(json.dumps(spec), encoding="utf-8")
            result = run_strategy_simulation_binary(spec_path, self.REPO_ROOT)
            self.assertEqual(result.returncode, 0, result.stderr)

            summary = json.loads(result.stdout)
            stats = summary["instr_stats"]["EXTENDED.BTCUSDCP"]
            self.assertEqual(stats["num_fills"], 17)
            self.assertAlmostEqual(stats["pass_volume"], 0.016)
            self.assertEqual(stats["aggr_volume"], 0.0)
            self.assertEqual(stats["num_submit_rejects"], 18)
            for name in ("actions.csv", "responses.csv", "fills.csv", "states.csv"):
                self.assert_matches_fixture(tmp, fixture, name)

    def test_polymarket_btcupdown5m_up_simulation_matches_fixtures(self) -> None:
        """POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172, a level venue with
        incremental `price_change` deltas, post-match `book` snapshots, and a
        50 ms book lead. A post-only cancel-then-submit Quoter over 30 s of
        2026-12-11 live data produces 8 passive fills (33.496244 shares at
        0 bps maker fee). The delayed 1.42857-share buy at 0.70 cannot fill
        the 0.69 ask that joined after the book reduction.
        """
        fixture = self.FIXTURES / "simulations" / "polymarket_btcupdown5m_up_2026-12-11"
        spec = json.loads((fixture / "simulation.json").read_text(encoding="utf-8"))
        with TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            (tmp / "strategy.json").write_text(
                (fixture / "strategy.json").read_text(encoding="utf-8"), encoding="utf-8"
            )
            spec["market_data_root"] = str(self.FIXTURES / "market_data")
            spec["output"] = {
                "actions_csv": str(tmp / "actions.csv"),
                "responses_csv": str(tmp / "responses.csv"),
                "fills_csv": str(tmp / "fills.csv"),
                "states_csv": str(tmp / "states.csv"),
            }
            spec_path = tmp / "simulation.json"
            spec_path.write_text(json.dumps(spec), encoding="utf-8")
            result = run_strategy_simulation_binary(spec_path, self.REPO_ROOT)
            self.assertEqual(result.returncode, 0, result.stderr)

            summary = json.loads(result.stdout)
            stats = summary["instr_stats"][
                "POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172"
            ]
            self.assertEqual(stats["num_fills"], 8)
            self.assertAlmostEqual(stats["pass_volume"], 33.496244, places=6)
            self.assertEqual(stats["aggr_volume"], 0.0)
            self.assertEqual(stats["num_submit_rejects"], 0)
            for name in ("actions.csv", "responses.csv", "fills.csv", "states.csv"):
                self.assert_matches_fixture(tmp, fixture, name)

    def test_ondo_btcusdp_simulation(self) -> None:
        """Ten fills from recorded buys and thirteen from crossing images."""
        stats, responses = self.run_level_venue_quoter(
            "ondo_btcusdp", "ONDO.BTCUSDP", window="2026-12-21"
        )
        self.assertEqual(stats["num_fills"], 23)
        self.assertAlmostEqual(stats["pass_volume"], 0.0188)
        # The first print buys 0.0109 at 45650 through our better offer.
        first = next(row for row in responses if row["response_type"] == "fill")
        self.assertEqual(int(first["timestamp"]), 1797821676674525424)
        self.assertEqual(first["side"], "sell")
        self.assertEqual(float(first["price"]), 45649)
        self.assertEqual(float(first["quantity"]), 0.001)

    def test_qfex_aaplusdp_simulation_matches_fixtures(self) -> None:
        """QFEX.AAPLUSDP, a level venue sending full 20-level snapshots every
        500 ms with real-time trades leading the book. A post-only modify
        Quoter over 59 s of 2026-12-12 live data exercises submits and native
        modifies against recorded size rules and level-image queue dynamics.
        """
        fixture = self.FIXTURES / "simulations" / "qfex_aaplusdp_2026-12-12"
        spec = json.loads((fixture / "simulation.json").read_text(encoding="utf-8"))
        with TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            (tmp / "strategy.json").write_text(
                (fixture / "strategy.json").read_text(encoding="utf-8"), encoding="utf-8"
            )
            spec["market_data_root"] = str(self.FIXTURES / "market_data")
            spec["output"] = {
                "actions_csv": str(tmp / "actions.csv"),
                "responses_csv": str(tmp / "responses.csv"),
                "fills_csv": str(tmp / "fills.csv"),
                "states_csv": str(tmp / "states.csv"),
            }
            spec_path = tmp / "simulation.json"
            spec_path.write_text(json.dumps(spec), encoding="utf-8")
            result = run_strategy_simulation_binary(spec_path, self.REPO_ROOT)
            self.assertEqual(result.returncode, 0, result.stderr)

            summary = json.loads(result.stdout)
            stats = summary["instr_stats"]["QFEX.AAPLUSDP"]
            self.assertEqual(stats["num_fills"], 3)
            self.assertAlmostEqual(stats["pass_volume"], 0.3)
            self.assertEqual(stats["aggr_volume"], 0.0)
            self.assertEqual(stats["num_submit_attempts"], 8)
            self.assertEqual(stats["num_submit_rejects"], 2)
            self.assertEqual(stats["num_submit_successes"], 6)
            self.assertEqual(stats["num_cancel_attempts"], 1)
            self.assertEqual(stats["num_cancel_successes"], 1)
            for name in ("actions.csv", "responses.csv", "fills.csv", "states.csv"):
                self.assert_matches_fixture(tmp, fixture, name)

    def test_phoenix_relisting_during_warmup_is_rejected(self) -> None:
        fixture = self.FIXTURES / "simulations" / "phoenix_solusdcp_2026-12-22"
        spec = json.loads((fixture / "simulation.json").read_text())
        source = next(
            (self.FIXTURES / "market_data" / "phoenix" / "events" / "SOLUSDCP").rglob(
                f"{spec['init_ns']}_{spec['end_ns']}.avro"
            )
        )
        with TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            shutil.copy(fixture / "strategy.json", tmp)
            spec["market_data_root"] = str(tmp)
            spec["output"] = {"actions_csv": str(tmp / "actions.csv"), "responses_csv": str(tmp / "responses.csv")}
            partition = tmp / source.parent.relative_to(self.FIXTURES / "market_data")
            partition.mkdir(parents=True)
            # Only the header is read during validation. Keep its encoded length unchanged.
            data = source.read_bytes()
            prior = data.replace(b'"asset_id":0', b'"asset_id":1', 1)
            self.assertNotEqual(data, prior)
            start, end = spec["start_ns"], spec["end_ns"]
            (partition / f"{spec['init_ns']}_{start}.avro").write_bytes(prior)
            (partition / f"{start}_{end}.avro").write_bytes(data)
            for scenario in ("explicit", "default", "signal_only"):
                if scenario == "default":
                    del spec["init_ns"]
                elif scenario == "signal_only":
                    strategy = json.loads((fixture / "strategy.json").read_text())
                    strategy["actors"] = []
                    (tmp / "strategy.json").write_text(json.dumps(strategy))
                    spec["instruments"].append("KURU1.MONUSDC")
                    spec["simulator"] = {
                        "instrument": "KURU1.MONUSDC",
                        "latency_model": receive_latency(0).to_dict(),
                    }
                    del spec["fees_bps"]
                path = tmp / "simulation.json"
                path.write_text(json.dumps(spec))
                result = run_strategy_simulation_binary(path, self.REPO_ROOT)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("market definition changed during replay", result.stderr)

    def test_phoenix_solusdcp_simulation_matches_fixtures(self) -> None:
        """PHOENIX.SOLUSDCP, a Solana perpetual level venue with l2Book
        snapshots and real-time aggressor trades. A post-only cancel-and-submit
        Quoter over 180 s of 2026-12-22 live data exercises submits, cancels,
        post-only rejects, recorded size rules (0.01 SOL lots), and both
        trade-driven (9) and level-image (19) queue fills.
        """
        fixture = self.FIXTURES / "simulations" / "phoenix_solusdcp_2026-12-22"
        spec = json.loads((fixture / "simulation.json").read_text(encoding="utf-8"))
        with TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            (tmp / "strategy.json").write_text(
                (fixture / "strategy.json").read_text(encoding="utf-8"), encoding="utf-8"
            )
            spec["market_data_root"] = str(self.FIXTURES / "market_data")
            spec["output"] = {
                "actions_csv": str(tmp / "actions.csv"),
                "responses_csv": str(tmp / "responses.csv"),
                "fills_csv": str(tmp / "fills.csv"),
                "states_csv": str(tmp / "states.csv"),
            }
            spec_path = tmp / "simulation.json"
            spec_path.write_text(json.dumps(spec), encoding="utf-8")
            result = run_strategy_simulation_binary(spec_path, self.REPO_ROOT)
            self.assertEqual(result.returncode, 0, result.stderr)

            summary = json.loads(result.stdout)
            stats = summary["instr_stats"]["PHOENIX.SOLUSDCP"]
            self.assertEqual(stats["num_fills"], 28)
            self.assertAlmostEqual(stats["pass_volume"], 0.27)
            self.assertEqual(stats["aggr_volume"], 0.0)
            self.assertEqual(stats["num_submit_attempts"], 69)
            self.assertEqual(stats["num_submit_rejects"], 18)
            self.assertEqual(stats["num_submit_successes"], 51)
            self.assertEqual(stats["num_cancel_attempts"], 23)
            self.assertEqual(stats["num_cancel_successes"], 23)
            for name in ("actions.csv", "responses.csv", "fills.csv", "states.csv"):
                self.assert_matches_fixture(tmp, fixture, name)

    def test_lighter_account_type_standard_applies_zero_fees_and_given_latency(self) -> None:
        fixture = self.FIXTURES / "simulations" / "lighter_btcusdcp_2026-10-26_023020_023120"
        spec = json.loads((fixture / "simulation.json").read_text(encoding="utf-8"))
        with TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            (tmp / "strategy.json").write_text(
                (fixture / "strategy.json").read_text(encoding="utf-8"), encoding="utf-8"
            )
            spec["market_data_root"] = str(self.FIXTURES / "market_data")
            spec["simulator"]["account_type"] = "standard"
            # 50 ms to the venue, plus Standard's 300 ms on cancels and takers.
            spec["simulator"]["latency_model"] = ConstantReceive(
                alo_submit_ms=50, non_alo_submit_ms=350, cancel_ms=350
            ).to_dict()
            spec["output"] = {
                "actions_csv": str(tmp / "actions.csv"),
                "responses_csv": str(tmp / "responses.csv"),
                "fills_csv": str(tmp / "fills.csv"),
            }
            spec_path = tmp / "simulation.json"
            spec_path.write_text(json.dumps(spec), encoding="utf-8")
            result = run_strategy_simulation_binary(spec_path, self.REPO_ROOT)
            self.assertEqual(result.returncode, 0, result.stderr)

            with (tmp / "fills.csv").open(encoding="utf-8") as handle:
                fills = list(csv.DictReader(handle))
            self.assertGreater(len(fills), 0)
            for row in fills:
                self.assertEqual(float(row["fee_quote"]), 0.0)

            with (tmp / "actions.csv").open(encoding="utf-8") as handle:
                cancel_times = {
                    row["internal_order_id"]: int(row["timestamp"])
                    for row in csv.DictReader(handle)
                    if row["action_type"] == "cancel"
                }
            with (tmp / "responses.csv").open(encoding="utf-8") as handle:
                cancel_accepts = [
                    row
                    for row in csv.DictReader(handle)
                    if row["response_type"] == "cancel_accepted"
                ]
            self.assertGreater(len(cancel_accepts), 0)
            for row in cancel_accepts:
                sent_ns = cancel_times[row["internal_order_id"]]
                self.assertGreaterEqual(int(row["timestamp"]) - sent_ns, 350_000_000)

            # Non-Lighter instrument must reject account_type.
            bad = self._simulation(SimulationOutput(tmp / "bad"))
            bad = replace(
                bad,
                simulator=replace(bad.simulator, account_type="standard"),
            )
            bad_path = tmp / "bad_simulation.json"
            bad.output.directory.mkdir(parents=True, exist_ok=True)
            (bad.output.directory / "strategy.json").write_text(
                json.dumps(bad.strategy.to_dict()), encoding="utf-8"
            )
            bad_payload = bad.to_dict()
            bad_payload["strategy_path"] = str(bad.output.directory / "strategy.json")
            bad_path.write_text(json.dumps(bad_payload), encoding="utf-8")
            rejected = run_strategy_simulation_binary(bad_path, self.REPO_ROOT)
            self.assertNotEqual(rejected.returncode, 0)
            self.assertIn("account_type is only supported on Lighter", rejected.stderr)

    def test_bitget_btcusdtp_simulation_matches_fixtures(self) -> None:
        """BITGET.BTCUSDTP over 15:48:10-15:49:10 UTC on 2026-12-07: 30 fills,
        each charged Bitget's 2 bp maker fee, fill 12 orders in full; 12
        post-only crosses hold sides but do not stop the strategy.
        """
        stats, responses = self.run_level_venue_quoter(
            "bitget_btcusdtp", "BITGET.BTCUSDTP", window="2026-12-07_154810_154910"
        )
        self.assertEqual(stats["num_fills"], 30)
        self.assertAlmostEqual(stats["pass_volume"], 0.012)
        self.assertEqual(stats["num_submit_rejects"], 12)
        first = self.fills_at(responses, "47557.4")[0]
        self.assertEqual((first["side"], first["quantity"]), ("sell", "0.0002"))
        self.assertAlmostEqual(float(first["fee_quote"]), 0.0002 * 47557.4 * 2e-4)

    def test_okx_btcusdt_simulation_matches_fixtures(self) -> None:
        """OKX.BTCUSDT, a level venue that sends changes after its trades.
        Its prints are small, so changes showing the other side through our
        quotes as the price moves give most of its 19 fills (0.013 BTC),
        often in several parts as successive levels cross an order. A fill
        usually comes as the price runs through the order, so the Quoter's
        replacement, sent at once on a book that has not caught up, arrives
        crossed 50 ms later: all 11 post-only rejects follow a fill. They hold
        the side but do not stop the strategy, as expected rejects stop it
        only by their own run.
        """
        stats, responses = self.run_level_venue_quoter("okx_btcusdt", "OKX.BTCUSDT")
        self.assertEqual(stats["num_fills"], 19)
        self.assertAlmostEqual(stats["pass_volume"], 0.013)
        self.assertEqual(stats["num_submit_rejects"], 11)
        fill_times = {int(row["timestamp"]) for row in responses if row["response_type"] == "fill"}
        for reject in (row for row in responses if row["response_type"] == "rejected"):
            self.assertIn(int(reject["timestamp"]) - 50_000_000, fill_times, reject["timestamp"])

    def test_okx_btcusdtp_simulation_matches_fixtures(self) -> None:
        """OKX.BTCUSDTP, OKX's BTC swap, quantities in BTC rather than
        contracts. 22 fills (0.009 BTC), often in parts of 0.0001 BTC, plus a
        full 0.001 fill on a bid at 79606.7.
        """
        stats, responses = self.run_level_venue_quoter("okx_btcusdtp", "OKX.BTCUSDTP")
        self.assertEqual(stats["num_fills"], 22)
        self.assertAlmostEqual(stats["pass_volume"], 0.009)
        self.assertEqual(stats["num_submit_rejects"], 4)
        (fill,) = [
            row
            for row in responses
            if row["response_type"] == "fill" and abs(float(row["price"]) - 79606.7) < 1e-6
        ]
        self.assertEqual((fill["side"], fill["quantity"]), ("buy", "0.001"))

    def run_clmm_venue_simulation(
        self, fixture_dir: str, instrument: str
    ) -> tuple[dict, list[dict]]:
        """Run a CLMM venue's combined post-only `modify` Quoter + IOC Aggressor
        fixture on recorded Monad pool data and verify passive rebate and
        aggressive taker-fee invariants.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = self.FIXTURES / "simulations" / fixture_dir
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy_path = expected_dir / "strategy.json"
        expected_strategy = json.loads(expected_strategy_path.read_text())
        self.assertEqual(expected_config["simulator"]["instrument"], instrument)
        self.assertEqual(expected_config["instruments"], [instrument])
        self.assertLess(expected_config["init_ns"], expected_config["start_ns"])
        quoter, aggressor = expected_strategy["actors"]
        self.assertEqual(quoter["type"], "Quoter")
        self.assertEqual(quoter["instrument"], instrument)
        self.assertEqual(quoter["price_change_mode"], "modify")
        self.assertTrue(quoter["post_only"])
        self.assertEqual(aggressor["type"], "Aggressor")
        self.assertEqual(aggressor["instrument"], instrument)
        quantity = float(quoter["quantity"])

        with self.run_simulation_fixture(expected_dir, expected_config, cargo) as (
            tmp_path,
            expected_result,
        ):
            self.assert_simulation_csvs(tmp_path, expected_dir)
            responses = self.read_responses_and_fills(tmp_path)

        stats = expected_result["instr_stats"][instrument]
        self.assertGreater(stats["pass_volume"], 0.0)
        self.assertGreater(stats["aggr_volume"], 0.0)
        accepted = {
            row["internal_order_id"]: row for row in responses if row["response_type"] == "accepted"
        }
        fills = [row for row in responses if row["response_type"] == "fill"]
        self.assertEqual(len(fills), stats["num_fills"])
        self.assertEqual({fill["actor_type"] for fill in fills}, {"Quoter", "Aggressor"})
        # Both recording windows have zero protocol fee. Buys pay
        # quote on top of the pre-fee cost, sells pay from gross base.
        rate = int(instrument.rsplit("_", 1)[1]) / 1_000_000
        filled = Counter()
        for fill in fills:
            order = accepted[fill["internal_order_id"]]
            self.assertEqual(fill["side"], order["side"])
            price, limit = float(fill["price"]), float(order["price"])
            notional = price * float(fill["quantity"])
            if fill["actor_type"] == "Quoter":
                # A range order fills at its snapped edge, at or better than
                # its limit and less than one tick spacing from it.
                spacing = {3000: 60, 500: 10}[round(rate * 1e6)]
                gain = (limit / price if fill["side"] == "buy" else price / limit) - 1
                self.assertGreaterEqual(gain, -1e-9)
                self.assertLess(gain, 1.0001**spacing - 1)
                tick = math.log(price * 1e-12) / math.log(1.0001) / spacing
                self.assertAlmostEqual(tick, round(tick), places=6)
                expected_fee = -notional * rate
            elif fill["side"] == "buy":
                self.assertLessEqual(price, limit)
                expected_fee = notional * rate / (1 - rate)
            else:
                self.assertGreaterEqual(price, limit)
                expected_fee = notional * rate
            self.assertAlmostEqual(float(fill["fee_quote"]), expected_fee, places=12)
            filled[fill["internal_order_id"]] += float(fill["quantity"])
        self.assertLessEqual(max(filled.values()), quantity + 1e-12)
        for reject in (row for row in responses if row["response_type"] == "rejected"):
            self.assertIn(
                reject["response_detail"],
                {
                    "post_only_would_cross_resting_liquidity",
                    "post_only_would_cross_simulated_liquidity",
                    "replaced order already left the book",
                },
            )
        return stats, responses

    def test_univ3_monusdc_3000_simulation_matches_fixtures(self) -> None:
        """UNIV3.143.MONUSDC_3000 (0.3% fee tier), post-only modify Quoter
        plus inventory-flattening IOC Aggressor over 08:15:10-11:00:00 UTC on
        2026-11-29 with 400 ms block latency. Orders rest only on the
        60-tick grid, so maker fills are infrequent and the window is long.
        prop_skew_exit=10 sends an IOC after a single full maker fill, which
        exercises IOC fills on both sides.
        """
        stats, _ = self.run_clmm_venue_simulation(
            "univ3_monusdc_3000_2026-11-29_081510_110000",
            "UNIV3.143.MONUSDC_3000",
        )
        self.assertEqual(stats["num_fills"], 40)
        self.assertAlmostEqual(stats["pass_volume"], 1400.0)
        self.assertAlmostEqual(stats["aggr_volume"], 2400.0)
        self.assertEqual(stats["num_submit_rejects"], 14)

    def test_univ4_monusdc_500_simulation_matches_fixtures(self) -> None:
        """UNIV4.143.MONUSDC_500 (0.05% fee tier), post-only modify Quoter
        plus inventory-flattening IOC Aggressor over 07:45:10-08:00:00 UTC on
        2026-11-29 with 400 ms block latency.
        """
        stats, _ = self.run_clmm_venue_simulation(
            "univ4_monusdc_500_2026-11-29_074510_080000",
            "UNIV4.143.MONUSDC_500",
        )
        self.assertEqual(stats["num_fills"], 32)
        self.assertAlmostEqual(stats["pass_volume"], 2200.0)
        self.assertAlmostEqual(stats["aggr_volume"], 1000.0)
        self.assertEqual(stats["num_submit_rejects"], 16)

    def test_uniswap_gas_pays_for_each_request_and_filled_order(self) -> None:
        """On Uniswap every request is a transaction, and one more withdraws
        each resting order that filled. Gas leaves trading alone."""
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")
        instrument = "UNIV4.143.MONUSDC_500"
        fixture = self.FIXTURES / "simulations" / "univ4_monusdc_500_2026-11-29_074510_080000"
        config = json.loads((fixture / "simulation.json").read_text())
        quantity = float(json.loads((fixture / "strategy.json").read_text())["actors"][0]["quantity"])
        config["gas"] = {instrument: {"mark_instrument": instrument}}
        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config["market_data_root"] = str(self.FIXTURES / "market_data")
            config["output"] = {
                f"{name}_csv": str(tmp_path / f"{name}.csv") for name in ("actions", "fills")
            }
            shutil.copyfile(fixture / "strategy.json", tmp_path / "strategy.json")
            config_path = tmp_path / "simulation.json"
            config_path.write_text(json.dumps(config))
            completed = run_strategy_simulation_binary(config_path, self.REPO_ROOT, cargo=cargo)
            self.assertEqual(completed.returncode, 0, completed.stderr)
            actions, fills = (
                list(csv.DictReader((tmp_path / f"{name}.csv").read_text().splitlines()))
                for name in ("actions", "fills")
            )
        summary = json.loads(completed.stdout)
        gas = summary["instr_stats"][instrument].pop("gas")
        plain = json.loads((fixture / "result.json").read_text())
        self.assertEqual({key: summary[key] for key in plain}, plain)

        resting = Counter()
        for fill in fills:
            if fill["actor_type"] == "Quoter":
                resting[fill["internal_order_id"]] += float(fill["quantity"])
        withdrawn = sum(filled >= quantity - 1e-6 for filled in resting.values())
        self.assertGreater(withdrawn, 0)
        counts = Counter(row["action_type"] for row in actions)
        self.assertGreater(counts["modify"], 0)
        self.assertGreater(counts["ioc_submit"], 0)
        self.assertEqual(gas["calls"], len(actions) + withdrawn)
        self.assertEqual(
            gas["gas"],
            650_000 * (counts["submit"] + counts["modify"])
            + 400_000 * (counts["cancel"] + withdrawn)
            + 600_000 * counts["ioc_submit"],
        )
        self.assertAlmostEqual(gas["gas_mon"], gas["gas"] * 100e-9)
        mark = summary["instr_stats"][instrument]["ending_mark_price"]
        self.assertAlmostEqual(summary["gas_quote"], gas["gas_mon"] * mark)

    def test_pendle_lob_gas_pays_for_cancels_and_takes(self) -> None:
        """On PENDLELOB cancels and IOCs pay gas and posting is free. The cost
        follows `prices`, leaves trading alone, and equals what the run's own
        actions add up to."""
        cargo = shutil.which("cargo")
        if cargo is None and not os.environ.get("MONTE_STRATEGY_SIMULATION_BINARY"):
            self.skipTest("cargo is required to run the Rust simulation backend")

        instrument = "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C"
        start_ns = 1_797_428_031_000_000_000
        change_ns = start_ns + 120_000_000_000
        val = Midpoint(instrument)
        common = {"valuation": val, "instrument": instrument, "quantity": 100.0}
        simulation = StrategySimulation(
            strategy=Strategy(
                actors=[
                    Quoter(
                        **common,
                        iterations_widen=5,
                        iterations_max=5,
                        baseline_edge_bps=60.0,
                        prop_skew_entry=0,
                        prop_skew_exit=0,
                        prop_maintain=0.5,
                        price_change_mode="cancel_and_submit",
                        post_only=True,
                    ),
                    Aggressor(
                        **common,
                        iterations_max=5,
                        baseline_edge_bps=1.0,
                        prop_skew_entry=0,
                        prop_skew_exit=1500.0,
                    ),
                ],
                pnl_mark_signal=val,
                pnl_monitor_params={
                    "drawdown_reduce": 500,
                    "drawdown_shutdown": 1000,
                    "pnl_mark_resume_delay_seconds": 0,
                },
                max_short_position=1000.0,
            ),
            market_data_root=self.FIXTURES / "market_data",
            init_ns=1_797_428_020_000_000_000,
            start_ns=start_ns,
            end_ns=1_797_428_313_000_000_000,
            output=SimulationOutput(Path("unused"), ()),
            simulator=SimulatorConfig(instrument, receive_latency(10)),
            instruments=[instrument],
            tick_sizes={instrument: 1e-6},
            fees_bps={instrument: {"taker_per_year": 14.414}},
            starting_positions={instrument: 500.0},
        )
        prices = [
            {"start_ns": start_ns, "base_fee_gwei": 100, "native_price": 0.02},
            {"start_ns": change_ns, "base_fee_gwei": 150, "native_price": 0.01},
        ]
        with TemporaryDirectory() as tmp:
            runs = {}
            for name, gas in {
                "plain": {},
                "fixed": {"native_price": 0.02, "priority_fee_gwei": 2},
                "changing": {"prices": prices},
            }.items():
                root = Path(tmp) / name
                root.mkdir()
                runs[name] = replace(
                    simulation,
                    output=SimulationOutput(root, SIMULATION_CSVS),
                    gas={instrument: gas} if gas else {},
                ).run(self.REPO_ROOT, cargo=cargo or "cargo").summary
            with (Path(tmp) / "changing" / "actions.csv").open() as handle:
                actions = list(csv.DictReader(handle))

        cancels = Counter(
            int(row["timestamp"]) for row in actions if row["action_type"] == "cancel"
        )
        takes = [int(row["timestamp"]) for row in actions if row["action_type"] == "ioc_submit"]
        calls = [(at, 122_000 + 50_000 * (n - 1)) for at, n in cancels.items()]
        calls += [(at, 1_500_000) for at in takes]
        self.assertTrue(takes)
        self.assertTrue(cancels)
        self.assertTrue(any(row["action_type"] == "submit" for row in actions))
        self.assertTrue(min(calls)[0] < change_ns < max(calls)[0])
        gas_used = sum(gas for _, gas in calls)
        mon = [(gas * (100e-9 if at < change_ns else 150e-9), at) for at, gas in calls]
        quote = sum(cost * (0.02 if at < change_ns else 0.01) for cost, at in mon)

        plain = runs["plain"]
        self.assertNotIn("gas_quote", plain)
        for name in ("fixed", "changing"):
            summary = runs[name]
            gas = summary["instr_stats"][instrument].pop("gas")
            self.assertEqual((gas["calls"], gas["gas"]), (len(calls), gas_used))
            self.assertNotIn("gas_native", gas)
            expected = (
                (gas_used * 102e-9, gas_used * 102e-9 * 0.02)
                if name == "fixed"
                else (sum(cost for cost, _ in mon), quote)
            )
            self.assertAlmostEqual(gas["gas_mon"], expected[0], places=9)
            self.assertAlmostEqual(gas["gas_quote"], expected[1], places=9)
            self.assertEqual(summary.pop("gas_quote"), gas["gas_quote"])
            self.assertAlmostEqual(
                summary.pop("pnl_after_gas"), plain["pnl"] - gas["gas_quote"]
            )
            # Gas leaves everything else alone.
            self.assertEqual({key: summary[key] for key in plain}, plain)

    def test_pendle_lob_monad_pt_and_yt_simulation(self) -> None:
        """PENDLELOB PT (6 decimals, USDat) and YT (18 decimals, sUSDe) over
        live 2026-12-16 Monad Socket.IO snapshots: requires explicit fees_bps,
        refuses venue time, and simulates APY-keyed queues across Pendle's
        3-minute clock refresh with real accountingAsset fill prices and fees,
        at a flat taker rate on PT and at the market's annual rate on YT.
        """
        cargo = shutil.which("cargo")
        if cargo is None and not os.environ.get("MONTE_STRATEGY_SIMULATION_BINARY"):
            self.skipTest("cargo is required to run the Rust simulation backend")

        usdat_pt = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8"
        susde_yt = "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C"
        init_ns = 1_797_428_020_000_000_000
        start_ns = 1_797_428_031_000_000_000
        end_ns = 1_797_428_313_000_000_000

        def make_sim(
            root: Path,
            instrument: str,
            *,
            fees_bps: dict[str, dict[str, float]] | None,
            clock: str = "receive",
            skew_exit: float = 100.0,
            starting_pos: float = 500.0,
        ) -> StrategySimulation:
            val = Midpoint(instrument)
            quoter = Quoter(
                valuation=val,
                instrument=instrument,
                quantity=100.0,
                iterations_widen=5,
                iterations_max=5,
                baseline_edge_bps=2.0,
                prop_skew_entry=0,
                prop_skew_exit=0,
                prop_maintain=0.5,
                price_change_mode="cancel_and_submit",
                post_only=True,
            )
            aggressor = Aggressor(
                valuation=val,
                instrument=instrument,
                quantity=100.0,
                iterations_max=5,
                baseline_edge_bps=1.0,
                prop_skew_entry=0,
                prop_skew_exit=skew_exit,
            )
            strategy = Strategy(
                actors=[quoter, aggressor],
                pnl_mark_signal=val,
                pnl_monitor_params={
                    "drawdown_reduce": 500,
                    "drawdown_shutdown": 1000,
                    "pnl_mark_resume_delay_seconds": 0,
                },
                max_short_position=1000.0,
            )
            model = receive_latency(10)
            if clock == "venue":
                model = venue_latency(10, response_ms=5)
            return StrategySimulation(
                strategy=strategy,
                market_data_root=self.FIXTURES / "market_data",
                init_ns=init_ns,
                start_ns=start_ns,
                end_ns=end_ns,
                output=SimulationOutput(root, SIMULATION_CSVS),
                simulator=SimulatorConfig(instrument, model),
                instruments=[instrument],
                tick_sizes={instrument: 1e-6},
                fees_bps=fees_bps or {},
                starting_positions={instrument: starting_pos},
            )

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)

            # 1. Missing fees_bps must be refused before replay.
            no_fees_dir = tmp_path / "no_fees"
            no_fees_dir.mkdir()
            sim_no_fees = make_sim(no_fees_dir, usdat_pt, fees_bps=None)
            with self.assertRaisesRegex(RuntimeError, "has no default maker fee"):
                sim_no_fees.run(self.REPO_ROOT, cargo=cargo or "cargo")

            # 2. Venue time must be refused even when fees_bps is set.
            venue_dir = tmp_path / "venue_time"
            venue_dir.mkdir()
            sim_venue = make_sim(
                venue_dir,
                usdat_pt,
                fees_bps={usdat_pt: {"maker": 0.0, "taker": 5.0}},
                clock="venue",
            )
            with self.assertRaisesRegex(
                RuntimeError, f"cannot simulate {usdat_pt} on venue time"
            ):
                sim_venue.run(self.REPO_ROOT, cargo=cargo or "cargo")

            # 3. Real 6-decimal PT simulation across BBO moves and clock refresh.
            pt_dir = tmp_path / "pt"
            pt_dir.mkdir()
            sim_pt = make_sim(
                pt_dir,
                usdat_pt,
                fees_bps={usdat_pt: {"maker": 0.0, "taker": 5.0}},
                skew_exit=100.0,
            )
            pt_run = sim_pt.run(self.REPO_ROOT, cargo=cargo or "cargo")
            self.assert_summary_pnl_identity(pt_run.summary)
            pt_stats = pt_run.summary["instr_stats"][usdat_pt]
            self.assertGreater(pt_stats["aggr_volume"], 0.0)
            self.assertGreater(pt_stats["num_fills"], 0)
            self.assertGreater(pt_stats["num_submit_successes"], 0)
            pt_rows = self.read_responses_and_fills(pt_dir)
            pt_fills = [r for r in pt_rows if r["response_type"] == "fill"]
            self.assertEqual(len(pt_fills), pt_stats["num_fills"])
            for fill in pt_fills:
                price = float(fill["price"])
                qty = float(fill["quantity"])
                fee = float(fill["fee_quote"])
                self.assertTrue(0.95 < price < 1.0, fill)
                if fill["actor_type"] == "Aggressor":
                    self.assertAlmostEqual(fee, price * qty * 5e-4, places=9)
                else:
                    self.assertAlmostEqual(fee, 0.0, places=12)

            # 4. Real 18-decimal YT simulation at small prices (~0.0056 USDe).
            yt_dir = tmp_path / "yt"
            yt_dir.mkdir()
            sim_yt = make_sim(
                yt_dir,
                susde_yt,
                fees_bps={susde_yt: {"taker_per_year": 14.414}},
                skew_exit=1500.0,
            )
            reward_end_ns = start_ns + 200 * 1_000_000_000
            rewards = {susde_yt: [{"apr": 0.03}, {"apr": 0.5, "end_ns": reward_end_ns}]}
            sim_yt = replace(sim_yt, holder_rewards=rewards)
            yt_run = sim_yt.run(self.REPO_ROOT, cargo=cargo or "cargo")
            yt_summary = dict(yt_run.summary)
            holder_rewards_quote = yt_summary.pop("holder_rewards_quote")
            self.assert_summary_pnl_identity(yt_summary)
            yt_stats = yt_run.summary["instr_stats"][susde_yt]
            self.assertGreater(yt_stats["aggr_volume"], 0.0)
            self.assertGreater(yt_stats["num_fills"], 0)
            self.assertGreater(yt_stats["num_submit_successes"], 0)
            yt_rows = self.read_responses_and_fills(yt_dir)
            yt_fills = [r for r in yt_rows if r["response_type"] == "fill"]
            self.assertEqual(len(yt_fills), yt_stats["num_fills"])
            for fill in yt_fills:
                price = float(fill["price"])
                qty = float(fill["quantity"])
                fee = float(fill["fee_quote"])
                self.assertTrue(0.0 < price < 0.05, fill)
                if fill["actor_type"] == "Aggressor":
                    years = (1_801_094_400 - int(fill["timestamp"]) / 1e9) / 31_536_000
                    factor = (1 + 14.414e-4) ** years
                    rate = 1 - 1 / factor if fill["side"] == "buy" else factor - 1
                    self.assertAlmostEqual(fee, (1 - price) * qty * rate, places=9)
                    # Far above any flat rate, because YT costs so little.
                    self.assertGreater(fee / (price * qty), 0.02)
                else:
                    self.assertAlmostEqual(fee, 0.0, places=12)

            # 5. Holding the YT earns the given rewards on each position held.
            position, since, expected = 500.0, start_ns, 0.0
            held = [
                (int(f["timestamp"]), float(f["quantity"]) * (1 if f["side"] == "buy" else -1))
                for f in yt_fills
            ]
            for at, change in [*held, (end_ns, 0.0)]:
                for apr, until in ((0.03, end_ns), (0.5, reward_end_ns)):
                    paid_ns = max(min(at, until) - since, 0)
                    expected += max(position, 0.0) * apr * paid_ns / (365 * 86_400e9)
                position, since = position + change, at
            self.assertGreater(expected, 0.0)
            self.assertAlmostEqual(holder_rewards_quote, expected, places=12)
            self.assertNotIn("holder_rewards_quote", pt_run.summary)
            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase(name, sim_yt.strategy, SimulationOutput(tmp_path / name))
                    for name in ("one", "two")
                ],
                market_data_root=sim_yt.market_data_root,
                init_ns=init_ns,
                start_ns=start_ns,
                end_ns=end_ns,
                simulator=sim_yt.simulator,
                instruments=[susde_yt],
                tick_sizes=sim_yt.tick_sizes,
                fees_bps=sim_yt.fees_bps,
                starting_positions=sim_yt.starting_positions,
                holder_rewards=rewards,
            )
            summaries = batch.run(self.REPO_ROOT, cargo=cargo or "cargo").summary["strategies"]
            for summary in summaries.values():
                self.assertEqual(summary, yt_run.summary)

            # 6. A reward on an instrument the run cannot hold is a mistake.
            wrong = replace(sim_yt, holder_rewards={usdat_pt: [{"apr": 0.03}]})
            with self.assertRaisesRegex(RuntimeError, "neither simulated nor held"):
                wrong.run(self.REPO_ROOT, cargo=cargo or "cargo")

    def test_kuru2_monusdc_20261204_simulation_rejects_cutoff_tail(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = self.FIXTURES / "simulations/kuru2_monusdc_20261204"
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy_path = expected_dir / "strategy.json"

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config = dict(expected_config)
            config["market_data_root"] = str(self.FIXTURES / "market_data")
            config["end_ns"] = 1_796_400_000_000_000_000
            config["output"] = {
                "actions_csv": str(tmp_path / "actions.csv"),
                "responses_csv": str(tmp_path / "responses.csv"),
                "states_csv": str(tmp_path / "states.csv"),
                "fills_csv": str(tmp_path / "fills.csv"),
            }
            config_path = tmp_path / "simulation.json"
            config_path.write_text(
                json.dumps(config, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            shutil.copyfile(expected_strategy_path, tmp_path / "strategy.json")

            completed = run_strategy_simulation_binary(
                config_path, self.REPO_ROOT, cargo=cargo
            )

            self.assertNotEqual(completed.returncode, 0)
            self.assertIn(
                "data for BINANCE.MONUSDTP cuts off before replay end "
                "1796400000000000000",
                completed.stderr,
            )
            self.assertIn(
                "latest discovered segment ends at 1796397300000000000",
                completed.stderr,
            )

    def _simulation(
        self,
        output: SimulationOutput,
        *,
        latency_model: ConstantReceive | ConstantVenue | None = None,
        baseline_edge_bps: float = 0.5,
        pnl_mark_resume_delay_seconds: float = 0,
        iterations_max: int = 3,
        max_short_position: float = 20_000,
        trading_hours: TradingHours | None = None,
        valuation: Signal | None = None,
        silence: dict[str, float] | None = None,
    ) -> StrategySimulation:
        if valuation is None:
            valuation = Midpoint("COINBASE.MONUSD")
        quoter = Quoter(
            valuation=valuation,
            instrument="KURU2.MONUSDC",
            quantity=2000,
            iterations_widen=iterations_max,
            iterations_max=iterations_max,
            baseline_edge_bps=baseline_edge_bps,
            prop_skew_entry=0,
            prop_skew_exit=0,
            prop_maintain=0,
            price_change_mode="cancel_and_submit",
        )
        strategy = Strategy(
            actors=[quoter],
            pnl_mark_signal=valuation,
            pnl_monitor_params={
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1000,
                "pnl_mark_resume_delay_seconds": pnl_mark_resume_delay_seconds,
            },
            max_short_position=max_short_position,
            trading_hours=trading_hours,
            feed_settings={
                instrument: {"max_feed_silence_seconds": seconds}
                for instrument, seconds in (silence or {}).items()
            },
        )
        return StrategySimulation(
            strategy=strategy,
            market_data_root=self.FIXTURES / "market_data",
            start_ns=self.START_NS,
            end_ns=self.END_NS,
            output=output,
            simulator=SimulatorConfig(
                "KURU2.MONUSDC",
                latency_model=latency_model or receive_latency(0),
            ),
            instruments=["KURU2.MONUSDC", "COINBASE.MONUSD"],
            tick_sizes={"KURU2.MONUSDC": 0.000001},
        )

    def _levels_simulation(self, output: SimulationOutput) -> StrategySimulation:
        """A tight single-level Quoter beside a three-level depth Quoter.

        The depth Quoter quotes wider, on a 10-tick level spacing, with a
        maintain and improve band wide enough that the Coinbase midpoint
        flickering by one of its ticks does not move the ladder.
        """
        valuation = Midpoint("COINBASE.MONUSD")
        common_params = {
            "valuation": valuation,
            "instrument": "KURU2.MONUSDC",
            "quantity": 2000,
            "iterations_widen": 20,
            "iterations_max": 20,
            "prop_skew_entry": 0,
            "prop_skew_exit": 0,
            "price_change_mode": "cancel_and_submit",
        }
        tight = Quoter(baseline_edge_bps=1, prop_maintain=0, **common_params)
        depth = Quoter(
            baseline_edge_bps=4,
            prop_maintain=0.5,
            prop_improve=1,
            num_levels=3,
            level_spacing=0.00001,
            **common_params,
        )
        strategy = Strategy(
            actors=[tight, depth],
            pnl_mark_signal=valuation,
            pnl_monitor_params={
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1000,
                "pnl_mark_resume_delay_seconds": 0,
            },
            max_short_position=40_000,
        )
        return StrategySimulation(
            strategy=strategy,
            market_data_root=self.FIXTURES / "market_data",
            start_ns=self.START_NS,
            end_ns=self.END_NS,
            output=output,
            simulator=SimulatorConfig(
                "KURU2.MONUSDC",
                latency_model=receive_latency(400),
            ),
            instruments=["KURU2.MONUSDC", "COINBASE.MONUSD"],
            tick_sizes={"KURU2.MONUSDC": 0.000001},
        )

    def _aggressor_simulation(
        self,
        output: SimulationOutput,
        *,
        max_short_position: float | None = 20_000,
        latency_to_md_ms: int = 400,
        iterations_max: int = 10,
        **aggressor_params: Any,
    ) -> StrategySimulation:
        valuation = Midpoint("COINBASE.MONUSD")
        aggressor = Aggressor(
            valuation=valuation,
            instrument="KURU2.MONUSDC",
            quantity=2000,
            iterations_max=iterations_max,
            baseline_edge_bps=0,
            prop_skew_entry=0,
            prop_skew_exit=0,
            **aggressor_params,
        )
        strategy = Strategy(
            actors=[aggressor],
            pnl_mark_signal=valuation,
            pnl_monitor_params={
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1000,
                "pnl_mark_resume_delay_seconds": 0,
            },
            max_short_position=max_short_position,
        )
        return StrategySimulation(
            strategy=strategy,
            market_data_root=self.FIXTURES / "market_data",
            start_ns=self.START_NS,
            end_ns=self.END_NS,
            output=output,
            simulator=SimulatorConfig(
                "KURU2.MONUSDC",
                latency_model=receive_latency(latency_to_md_ms),
            ),
            instruments=["KURU2.MONUSDC", "COINBASE.MONUSD"],
            tick_sizes={"KURU2.MONUSDC": 0.000001},
        )

    def test_pendle_amm_aggressor_simulation_runs_end_to_end(self) -> None:
        """IOC Aggressor on real Monad sUSDe PENDLE AMM fixture walks multiple
        marginal levels at zero extra fee; Quoter on PENDLE is refused at config
        validation."""
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")
        instrument = "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"
        start_ns = 1_793_307_600_000_000_000
        end_ns = 1_793_307_900_000_000_000
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)
            aggressor = Aggressor(
                valuation=Constant(0.9905),
                instrument=instrument,
                quantity=25_000,
                iterations_max=3,
                baseline_edge_bps=0,
                prop_skew_entry=0,
                prop_skew_exit=0,
            )
            strategy = Strategy(
                actors=[aggressor],
                pnl_mark_signal=Microprice(instrument, exclude_own_orders=True),
                pnl_monitor_params={
                    "drawdown_reduce": 500,
                    "drawdown_shutdown": 1000,
                    "pnl_mark_resume_delay_seconds": 0,
                },
                max_short_position=100_000,
            )
            simulation = StrategySimulation(
                strategy=strategy,
                market_data_root=self.FIXTURES / "market_data",
                start_ns=start_ns,
                end_ns=end_ns,
                output=output,
                simulator=SimulatorConfig(
                    instrument,
                    latency_model=receive_latency(400),
                ),
                instruments=[instrument],
                tick_sizes={instrument: 0.000001},
            )
            result = simulation.run(self.REPO_ROOT, cargo=cargo)
            stats = result.summary["instr_stats"][instrument]
            self.assertGreaterEqual(stats["num_fills"], 3)
            self.assertGreater(result.summary["pnl"], -1000.0)
            with output.fills_csv.open() as handle:
                fills = list(csv.DictReader(handle))
            self.assertEqual(len(fills), stats["num_fills"])
            self.assertEqual({row["fee_quote"] for row in fills}, {"0"})
            self.assertEqual({row["actor_type"] for row in fills}, {"Aggressor"})
            self.assertEqual({row["side"] for row in fills}, {"buy"})
            prices = [float(row["price"]) for row in fills]
            self.assertGreaterEqual(len(set(prices)), 2)
            for price in prices:
                self.assertTrue(0.989 < price < 0.991, price)

            # Quoter on PENDLE AMM is refused upfront by strategy validation.
            bad_output = SimulationOutput(Path(tmp) / "bad", SIMULATION_CSVS)
            bad_strategy = Strategy(
                actors=[
                    Quoter(
                        valuation=Constant(0.9893),
                        instrument=instrument,
                        quantity=1_000,
                        iterations_widen=5,
                        iterations_max=10,
                        baseline_edge_bps=5,
                        prop_skew_entry=0.2,
                        prop_skew_exit=0.1,
                        prop_maintain=0.1,
                    )
                ],
                pnl_mark_signal=Microprice(instrument, exclude_own_orders=True),
                pnl_monitor_params={
                    "drawdown_reduce": 500,
                    "drawdown_shutdown": 1000,
                    "pnl_mark_resume_delay_seconds": 0,
                },
                max_short_position=10_000,
            )
            bad_sim = StrategySimulation(
                strategy=bad_strategy,
                market_data_root=self.FIXTURES / "market_data",
                start_ns=start_ns,
                end_ns=end_ns,
                output=bad_output,
                simulator=SimulatorConfig(
                    instrument,
                    latency_model=receive_latency(400),
                ),
                instruments=[instrument],
                tick_sizes={instrument: 0.000001},
            )
            with self.assertRaises(Exception) as ctx:
                bad_sim.run(self.REPO_ROOT, cargo=cargo)
            self.assertIn("PENDLE is an AMM pool", str(ctx.exception))

    def test_include_yield_reaches_the_simulator(self) -> None:
        """Both spec types pass the option on, and a YT whose pyIndex history
        is missing fails the run instead of earning nothing."""
        cargo = shutil.which("cargo")
        if cargo is None and not os.environ.get("MONTE_STRATEGY_SIMULATION_BINARY"):
            self.skipTest("cargo is required to run the Rust simulation backend")
        yt = "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C"
        with TemporaryDirectory() as tmp:
            single = replace(
                self._simulation(SimulationOutput(Path(tmp), SIMULATION_CSVS)),
                starting_positions={yt: 1000},
            )
            self.assertNotIn("include_yield", single.to_dict())
            single = replace(single, include_yield=True, yield_fee_rate=0.03)
            batch = StrategySimulationBatch(
                cases=[SimulationCase("one", single.strategy, single.output)],
                market_data_root=single.market_data_root,
                start_ns=self.START_NS,
                end_ns=self.END_NS,
                simulator=single.simulator,
                include_yield=True,
                yield_fee_rate=0.03,
            )
            for spec in (single, batch):
                self.assertIs(spec.to_dict()["include_yield"], True)
                self.assertEqual(spec.to_dict()["yield_fee_rate"], 0.03)
            with self.assertRaisesRegex(Exception, f"no complete pyIndex history for {yt}"):
                single.run(self.REPO_ROOT, cargo=cargo or "cargo")

    def test_bullet_btcusdcp_simulation_receive_and_venue_time(self) -> None:
        """BULLET.BTCUSDCP runs end-to-end on its synthetic recording under
        both receive time (ConstantReceive) and venue time (ConstantVenue)."""
        cargo = shutil.which("cargo")
        if cargo is None and not os.environ.get("MONTE_STRATEGY_SIMULATION_BINARY"):
            self.skipTest("cargo is required to run the Rust simulation backend")
        instrument = "BULLET.BTCUSDCP"
        start_ns = 1_797_768_000_000_000_000
        end_ns = 1_797_768_022_000_000_000
        mid = Midpoint(instrument)
        strategy = Strategy(
            actors=[
                Quoter(
                    instrument=instrument,
                    valuation=mid,
                    quantity=0.01,
                    baseline_edge_bps=0.1,
                    iterations_widen=10,
                    iterations_max=10,
                    prop_skew_entry=0.1,
                    prop_skew_exit=0,
                    prop_maintain=0.1,
                    price_change_mode="cancel_and_submit",
                ),
            ],
            pnl_mark_signal=mid,
            pnl_monitor_params={
                "drawdown_reduce": 1000,
                "drawdown_shutdown": 2000,
                "pnl_mark_resume_delay_seconds": 0,
            },
            max_short_position=1.0,
        )
        for label, latency_model in (
            (
                "receive",
                ConstantReceive(alo_submit_ms=10, non_alo_submit_ms=10, cancel_ms=10),
            ),
            (
                "venue",
                ConstantVenue(
                    alo_submit_ms=10,
                    non_alo_submit_ms=10,
                    cancel_ms=10,
                    response_ms=10,
                ),
            ),
        ):
            with self.subTest(clock=label), TemporaryDirectory() as tmp:
                sim = StrategySimulation(
                    strategy=strategy,
                    market_data_root=self.FIXTURES / "market_data",
                    start_ns=start_ns,
                    end_ns=end_ns,
                    output=SimulationOutput(Path(tmp), SIMULATION_CSVS),
                    simulator=SimulatorConfig(
                        instrument,
                        latency_model=latency_model,
                    ),
                    instruments=[instrument],
                )
                result = sim.run(self.REPO_ROOT, cargo=cargo or "cargo")
                stats = result.summary["instr_stats"][instrument]
                self.assertGreater(stats["num_submit_attempts"], 0, label)
                self.assertGreater(stats["num_submit_successes"], 0, label)
                self.assertGreater(stats["num_fills"], 0, label)

    def test_maker_rewards_are_reported_beside_the_pnl(self) -> None:
        """Both spec types report the same rewards, trading and PnL do not
        change, and a market without its archived pool fails the run."""
        cargo = shutil.which("cargo")
        if cargo is None and not os.environ.get("MONTE_STRATEGY_SIMULATION_BINARY"):
            self.skipTest("cargo is required to run the Rust simulation backend")
        susde_yt = "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C"
        usdat_yt = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8"

        def simulation(root: Path, instrument: str) -> StrategySimulation:
            mid = Midpoint(instrument)
            quoter = Quoter(
                valuation=mid,
                instrument=instrument,
                quantity=100.0,
                iterations_widen=1,
                iterations_max=1,
                baseline_edge_bps=2.0,
                prop_skew_entry=0,
                prop_skew_exit=0,
                prop_maintain=0.5,
                price_change_mode="cancel_and_submit",
                post_only=True,
            )
            return StrategySimulation(
                strategy=Strategy(
                    actors=[quoter],
                    pnl_mark_signal=mid,
                    pnl_monitor_params={
                        "drawdown_reduce": 500,
                        "drawdown_shutdown": 1000,
                        "pnl_mark_resume_delay_seconds": 0,
                    },
                    max_short_position=1000.0,
                ),
                market_data_root=self.FIXTURES / "market_data",
                init_ns=1_797_428_020_000_000_000,
                start_ns=1_797_428_031_000_000_000,
                end_ns=1_797_428_313_000_000_000,
                output=SimulationOutput(root, SIMULATION_CSVS),
                simulator=SimulatorConfig(instrument, receive_latency(10)),
                instruments=[instrument],
                tick_sizes={instrument: 1e-6},
                fees_bps={instrument: {"taker_per_year": 14.414}},
                starting_positions={instrument: 500.0},
            )

        with TemporaryDirectory() as tmp:
            roots = [Path(tmp) / name for name in ("off", "on", "batch", "missing")]
            for root in roots:
                root.mkdir()
            off, on, batch, missing = roots
            plain = simulation(off, susde_yt)
            self.assertNotIn("maker_rewards", plain.to_dict())
            without = plain.run(self.REPO_ROOT, cargo=cargo or "cargo").summary
            self.assertNotIn("maker_rewards_quote", without)

            single = replace(
                simulation(on, susde_yt),
                maker_rewards={susde_yt: {"long_per_day": 10.0, "short_per_day": 10.0}},
            )
            summary = single.run(self.REPO_ROOT, cargo=cargo or "cargo").summary
            rewards = summary["maker_rewards_quote"]
            self.assertGreater(rewards, 0.0)
            self.assertLess(rewards, 20.0 * 282 / 86_400)
            for key in ("pnl", "closed_usd", "max_drawdown", "num_actions", "instr_stats"):
                self.assertEqual(summary[key], without[key], key)
            for name in ("actions.csv", "responses.csv"):
                self.assertEqual((on / name).read_text(), (off / name).read_text())

            case = replace(single, output=SimulationOutput(batch, SIMULATION_CSVS))
            other = SimulationOutput(batch / "two", SIMULATION_CSVS)
            result = StrategySimulationBatch(
                cases=[
                    SimulationCase("one", case.strategy, case.output),
                    SimulationCase("two", case.strategy, other),
                ],
                market_data_root=case.market_data_root,
                init_ns=case.init_ns,
                start_ns=case.start_ns,
                end_ns=case.end_ns,
                simulator=case.simulator,
                instruments=case.instruments,
                tick_sizes=case.tick_sizes,
                fees_bps=case.fees_bps,
                starting_positions=case.starting_positions,
                maker_rewards=case.maker_rewards,
            ).run(self.REPO_ROOT, cargo=cargo or "cargo")
            for name in ("one", "two"):
                batched = result.summary["strategies"][name]
                self.assertEqual(batched["maker_rewards_quote"], rewards)

            unrecorded = replace(
                simulation(missing, usdat_yt), maker_rewards={usdat_yt: {"long_per_day": 1.0}}
            )
            with self.assertRaisesRegex(
                RuntimeError, f"no complete implied APY history for {usdat_yt}"
            ):
                unrecorded.run(self.REPO_ROOT, cargo=cargo or "cargo")


if __name__ == "__main__":
    unittest.main()
