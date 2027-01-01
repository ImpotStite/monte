"""Offline console job tests. No simulator, network or market data reads."""

from __future__ import annotations

import contextlib
from hashlib import sha256
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from monte.strategy import (
    ConstantReceive, SimulationCase, SimulationOutput, SimulatorConfig, StrategySimulation,
    StrategySimulationBatch,
)

LATENCY = ConstantReceive(alo_submit_ms=0, non_alo_submit_ms=0, cancel_ms=0)

SCRIPT = Path(__file__).resolve().parents[1] / "apps/monte/scripts/simulation-worker.py"
SPEC = importlib.util.spec_from_file_location("monte_simulation_worker", SCRIPT)
worker = importlib.util.module_from_spec(SPEC)
with patch.dict(sys.modules, {SPEC.name: worker}), patch.object(sys, "path", sys.path.copy()):
    SPEC.loader.exec_module(worker)


class SimulationWorkerTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.folder = self.root / "plan"
        self.folder.mkdir()
        self.spec = {
            "market_data_root": str(self.root),
            "start_ns": 10, "end_ns": 20, "instruments": ["X.AUSDC"],
            "strategy_cases": [
                {"name": name, "strategy_path": f"{name}.json", "output": {"fills_csv": "old.csv"}}
                for name in ("A", "B")
            ],
        }
        self.notes = {"title": "Trial", "hypothesis": "Check fills", "baseline": "B",
                      "phase": "validation", "training_end_ns": "10"}
        for row in self.spec["strategy_cases"]:
            (self.folder / row["strategy_path"]).write_text(json.dumps({"private": row["name"]}))
        (self.folder / "simulation.json").write_text(json.dumps(self.spec))
        (self.folder / "research.json").write_text(json.dumps(self.notes))
        self.settings = patch.dict(worker.os.environ, {"MONTE_SIMULATION_PLANS": str(self.root)})
        self.settings.start()
        self.addCleanup(self.settings.stop)
        binary = patch.object(worker, "BINARY", Path(sys.executable))
        binary.start()
        self.addCleanup(binary.stop)

    def invoke(self, action, proposal=None, log=None):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(log or io.StringIO()):
            worker.main(action, proposal)
        return json.loads(out.getvalue())

    def test_agent_preview_is_reproducible_and_bound_to_the_recording_and_cases(self) -> None:
        proposal = {"instrument": "LIGHTER.MONUSDCP", "values": [5, 10]}
        with patch.object(worker.subprocess, "run") as process:
            plan = self.invoke("preview", proposal)
            self.assertEqual(self.invoke("preview", proposal), plan)
            self.assertEqual(plan["cases"], ["Edge 5 bps", "Edge 10 bps"])
            self.assertEqual(plan["baseline"], plan["cases"][0])
            self.assertEqual(int(plan["end"]) - int(plan["start"]), 113 * 10**9)
            self.assertNotIn("strategy_path", json.dumps(plan))
            with self.assertRaises(SystemExit) as failure:
                self.invoke(plan["id"], dict(proposal, values=[5, 11]))
            self.assertEqual(failure.exception.code, 3)
            process.assert_not_called()

    def test_agent_cannot_choose_paths_or_invalid_parameters(self) -> None:
        for invalid in [dict(instrument="../test"), dict(output="x"), dict(values=[1, 1]),
                        dict(values=[1, False]), dict(values=[1]), dict(values=[1, 101]),
                        dict(values=[0, 1]), dict(values=[0.0001, 1])]:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                self.invoke("preview", {**{"instrument": "LIGHTER.MONUSDCP", "values": [1, 2]}, **invalid})

    def test_agent_fee_replay_needs_explicit_start_and_no_binary(self) -> None:
        proposal = {"instrument": "DEMO.MONUSDC", "values": [0, 1, 2]}
        with patch.object(worker.time, "sleep") as pause, patch.object(worker.subprocess, "run") as run:
            plan = self.invoke("preview", proposal)
            pause.assert_not_called()
            report = self.invoke(plan["id"], proposal)
            run.assert_not_called()
        self.assertEqual(json.loads(report["research.json"])["spec_sha256"], plan["specHash"])
        cases = json.loads(report["summary.json"])["strategies"]
        self.assertEqual([cases[key]["pnl"] for key in plan["cases"]], [12, 11.7456, 11.4912])

    def test_prepare_plan_round_trips_single_and_batch_without_writing_outputs(self) -> None:
        settings = dict(market_data_root=self.root, start_ns=10, end_ns=20,
                        instruments=["X.AUSDC"], simulator=SimulatorConfig("X.AUSDC", LATENCY))
        output = SimulationOutput(self.root / ".unused")
        strategy = Mock()
        strategy.to_json.return_value = '{"private":true}'
        single = StrategySimulation(strategy=strategy, output=output, **settings)
        batch = StrategySimulationBatch(cases=[SimulationCase("../A", strategy, output),
                                                SimulationCase("B", strategy, output)], **settings)
        for label, model, names in [("Single", single, ["Single"]), ("Batch", batch, ["../A", "B"])]:
            with self.subTest(label=label):
                review = worker.SimulationResearch(
                    self.root / label, "Check fills", label, baseline="B" if model is batch else None,
                    phase="validation", training_end_ns=10, limitations="Short window",
                )
                with patch.object(worker.subprocess, "run") as run:
                    folder = review.prepare_plan(model)
                    run.assert_not_called()
                self.assertFalse(output.directory.exists())
                self.assertFalse((self.root / "A.json").exists())
                spec = json.loads((folder / "simulation.json").read_bytes())
                for i, row in enumerate(spec.get("strategy_cases", [spec])):
                    self.assertNotIn("output", row)
                    self.assertEqual(row["strategy_path"], f"case-{i}.json")
                    self.assertEqual((folder / row["strategy_path"]).read_text(), strategy.to_json.return_value)
                plan = next(p for p in self.invoke("catalog")["plans"] if p["title"] == label)
                self.assertEqual(plan["cases"], names)
                self.assertEqual(plan["cutoff"], "10")
                self.assertEqual(plan["limitations"], "Short window")
                self.assertEqual(plan["baseline"], review.baseline)
                with self.assertRaises(FileExistsError):
                    review.prepare_plan(model)

    def test_prepare_plan_rejects_empty_batches_and_findings_before_writing(self) -> None:
        batch = StrategySimulationBatch(cases=[], market_data_root=self.root, start_ns=10,
                                        end_ns=20, simulator=SimulatorConfig("X.AUSDC", LATENCY))
        directory = self.root / "empty"
        for findings, message in [(None, "at least one"), ("old", "findings")]:
            with self.assertRaisesRegex(ValueError, message):
                worker.SimulationResearch(directory, "Test", "Trial", findings=findings).prepare_plan(batch)
            self.assertFalse(directory.exists())

    def test_missing_binary_allows_preview_only_and_bad_plans_are_isolated(self) -> None:
        (self.root / "incomplete").mkdir()
        with patch.object(worker, "BINARY", self.root / "missing"):
            result = self.invoke("catalog")
            self.assertIn("Skipped 1", result["warning"])
            demo, preview = result["plans"]
            self.assertTrue(demo["available"])
            self.assertFalse(preview["available"])
            with patch.object(worker, "replay") as replay, self.assertRaises(SystemExit) as failure:
                self.invoke(preview["id"])
            self.assertEqual(failure.exception.code, 5)
            replay.assert_not_called()

    def test_batch_runs_with_private_copies_and_exports_an_importable_review(self) -> None:
        def simulate(args, **options):
            self.assertEqual(args[:2], [str(Path(sys.executable).resolve()), "--config"])
            self.assertEqual(options["env"], {})
            config = Path(args[2])
            self.assertNotEqual(config.parent, self.folder)
            inputs = json.loads(config.read_bytes())
            for row in inputs["strategy_cases"]:
                self.assertNotIn("output", row)
                strategy = json.loads((config.parent / row["strategy_path"]).read_bytes())
                self.assertEqual(strategy["private"], row["name"])
            stats = dict(num_fills=0, volume=0, pass_volume=0, num_submit_attempts=1, num_submit_rejects=0)
            case = dict(pnl=0, instr_stats={"X.AUSDC": stats})
            options["stdout"].write(json.dumps({"strategies": {"A": case, "B": case}}).encode())
            options["stderr"].write(f"reading {self.root}\nMONTE_SIM_WARNING: no recorded tick\n".encode())

        plan = self.invoke("catalog")["plans"][1]
        self.assertNotIn(str(self.root), json.dumps(plan))
        self.assertNotIn("private", json.dumps(plan))
        with patch.object(worker.subprocess, "run", side_effect=simulate) as run:
            progress = io.StringIO()
            report = self.invoke(plan["id"], log=progress)
            run.assert_called_once()
        # The simulator's warnings reach the page, without its other output.
        self.assertEqual(
            progress.getvalue().splitlines(),
            ["running", "MONTE_SIM_WARNING: no recorded tick", "publishing"],
        )
        self.assertEqual(set(report), {"simulation.json", "summary.json", "research.json"})
        self.assertNotIn(str(self.root), json.dumps(report))
        self.assertNotIn("strategy_path", report["simulation.json"])
        notes = json.loads(report["research.json"])
        self.assertEqual(notes["baseline"], "B")
        self.assertEqual(notes["spec_sha256"], plan["specHash"])
        self.assertEqual(notes["training_end_ns"], "10")
        for field, name in [("spec", "simulation.json"), ("summary", "summary.json")]:
            self.assertEqual(notes[field + "_sha256"], sha256(report[name].encode()).hexdigest())
        self.assertEqual(json.loads((self.folder / "simulation.json").read_bytes()), self.spec)

    def test_changed_plan_never_runs_under_the_previous_ticket(self) -> None:
        previous = self.invoke("catalog")["plans"][1]
        (self.folder / "A.json").write_text("{}")
        with patch.object(worker.subprocess, "run") as run, self.assertRaises(SystemExit) as failure:
            self.invoke(previous["id"])
        self.assertEqual(failure.exception.code, 3)
        run.assert_not_called()

    def test_invalid_cutoff_and_completed_reports_are_rejected(self) -> None:
        for extra in [{"training_end_ns": "11"}, {"recorded_at": "old"}, {"findings": "old"}]:
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                worker.local_plan(self.folder, self.root / "review", {**self.notes, **extra})

    def test_single_case_cannot_reference_files_outside_its_plan(self) -> None:
        single = dict(self.spec, strategy_path="../outside.json", output={"summary_json": "old"})
        del single["strategy_cases"]
        (self.folder / "simulation.json").write_text(json.dumps(single))
        (self.root / "outside.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "folder"):
            worker.local_plan(self.folder, self.root / "review", {"title": "Trial", "hypothesis": "Test"})
        single["strategy_path"] = "A.json"
        (self.folder / "simulation.json").write_text(json.dumps(single))
        plan = worker.local_plan(self.folder, self.root / "review", {"title": "Trial", "hypothesis": "Test"})
        self.assertNotIn("output", plan.spec)
        self.assertEqual(plan.describe()["cases"], ["Trial"])

    def test_synthetic_run_never_requires_the_binary(self) -> None:
        demo = self.invoke("catalog")["plans"][0]
        with patch.object(worker.time, "sleep"), patch.object(worker.subprocess, "run") as run:
            report = self.invoke(demo["id"])
            run.assert_not_called()
        cases = json.loads(report["summary.json"])["strategies"]
        self.assertEqual(cases["Variant"]["pnl"], 11.7456)
        self.assertEqual(cases["Control"]["pnl"], 11.4912)
