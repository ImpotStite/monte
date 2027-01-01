from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from monte.simulation_research import SimulationResearch
from monte.strategy.latency_model import ConstantReceive
from monte.strategy.simulation import (
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    StrategySimulation,
    StrategySimulationBatch,
)

MARKET = "KURU1.MONUSDC"
LATENCY = ConstantReceive(alo_submit_ms=0, non_alo_submit_ms=0, cancel_ms=0)
CASE = {"pnl": 1, "instr_stats": {MARKET: {
    "volume": 2, "pass_volume": 1, "num_submit_attempts": 2,
    "num_submit_rejects": 0, "num_fills": 2,
}}}
START = 1_767_225_600_000_000_001


class SimulationResearchTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.review = self.root / "review"
        self.spec = dict(start_ns=START, end_ns=START + 10, instruments=[MARKET])

    def test_exact_window_hashes_and_no_strategy_or_paths(self) -> None:
        research = SimulationResearch(
            self.review, "Check volume", "Trial", phase="out_of_sample", training_end_ns=START,
        )
        research.publish(dict(self.spec, strategy_path="private", market_data_root="private",
                              output={"summary_json": "private"}, strategy={"private": True}), CASE)
        notes = json.loads((self.review / "research.json").read_bytes())
        self.assertEqual(notes["training_end_ns"], str(START))
        self.assertEqual(notes["phase"], "out_of_sample")
        self.assertNotIn("findings", notes)
        for key, name in (("spec", "simulation"), ("summary", "summary")):
            data = (self.review / f"{name}.json").read_bytes()
            self.assertEqual(notes[f"{key}_sha256"], sha256(data).hexdigest())
            self.assertNotIn(b"private", data)
        with self.assertRaises(FileExistsError):
            research.publish(self.spec, CASE)
        with self.assertRaises(FileExistsError):
            SimulationResearch(self.review, "Check volume", "Second trial")

    def test_review_keeps_every_setting_that_changes_pnl(self) -> None:
        settings = dict(include_funding=True, include_yield=True, yield_fee_rate=0.1, ignore_drawdown_limits=True)
        simulators = [SimulatorConfig(MARKET, LATENCY).to_dict()]
        research = SimulationResearch(self.review, "Question", "Trial")
        research.publish(
            dict(self.spec, **settings, funding_root="private",
                 strategy_cases=[{"name": "A"}, {"name": "B", "simulators": simulators}]),
            {"strategies": {"A": CASE, "B": CASE}},
        )
        text = (self.review / "simulation.json").read_text()
        review = json.loads(text)
        self.assertEqual({key: review[key] for key in settings}, settings)
        self.assertEqual(review["strategy_cases"], [{"name": "A"}, {"name": "B", "simulators": simulators}])
        self.assertIn("funding_digest", review)
        self.assertNotIn("private", text)

    def test_rejects_invalid_experiments_before_writing(self) -> None:
        for options in [
            {"phase": "training", "training_end_ns": START + 9},
            {"phase": "validation", "training_end_ns": START + 1},
            {"phase": "out_of_sample", "training_end_ns": START + 1},
            {"phase": "unknown"}, {"baseline": "other"}, {"dataset": " "},
        ]:
            with self.subTest(options=options), self.assertRaises(ValueError):
                SimulationResearch(self.review, "Question", "Test", **options).publish(self.spec, CASE)
        research = SimulationResearch(self.review, "Question", "Test")
        for names in [["A", "A"], ["A", "B"], [" A"]]:
            with self.assertRaises(ValueError):
                research.publish(dict(self.spec, strategy_cases=[{"name": n} for n in names]), CASE)
        with self.assertRaises(ValueError):
            research.publish(self.spec, {**CASE, "pnl": float("nan")})
        self.assertFalse(self.review.exists())

    @patch("monte.strategy.simulation.run_strategy_simulation_binary")
    def test_local_single_and_batch_export_only_on_success(self, binary: Mock) -> None:
        strategy = Mock()
        strategy.to_json.return_value = "{}"
        options = dict(self.spec, market_data_root=self.root, simulator=SimulatorConfig(MARKET, LATENCY))
        simulation = StrategySimulation(strategy, output=SimulationOutput(self.root / "single"), **options)
        research = SimulationResearch(self.review, "Question", "Trial")
        invalid = SimulationResearch(self.review, "Question", "Test", baseline="No such case")
        with self.assertRaisesRegex(ValueError, "baseline"):
            simulation.run(self.root, research=invalid)
        with self.assertRaisesRegex(ValueError, "separate"):
            simulation.run(self.root, research=SimulationResearch(simulation.output.directory, "Q", "T"))
        binary.assert_not_called()
        self.assertFalse(simulation.output.directory.exists())
        binary.return_value = subprocess.CompletedProcess([], 1, "", "error")
        with self.assertRaises(RuntimeError):
            simulation.run(self.root, research=research)
        self.assertFalse(self.review.exists())
        binary.return_value = subprocess.CompletedProcess([], 0, json.dumps(CASE), "")
        self.assertEqual(simulation.run(self.root, research=research).summary, CASE)
        self.assertEqual(json.loads((self.review / "summary.json").read_bytes()), CASE)

        batch = StrategySimulationBatch([
            SimulationCase("A", strategy, SimulationOutput(self.root / "a")),
            SimulationCase("B", strategy, SimulationOutput(self.root / "b"), starting_positions={MARKET: 1},
                           target_base_quantities={MARKET: 5}),
        ], **options)
        report = SimulationResearch(self.root / "batch", "Question", "Trial 2", baseline="B")
        summary = {"strategies": {"A": CASE, "B": CASE}}
        binary.return_value = subprocess.CompletedProcess([], 0, json.dumps(summary), "")
        self.assertEqual(batch.run(self.root, research=report).summary, summary)
        notes = json.loads((report.directory / "research.json").read_bytes())
        self.assertEqual(notes["baseline"], "B")
        spec = json.loads((report.directory / "simulation.json").read_bytes())
        self.assertEqual(spec["strategy_cases"], [
            {"name": "A"}, {"name": "B", "starting_positions": {MARKET: 1}, "target_base_quantities": {MARKET: 5}},
        ])
