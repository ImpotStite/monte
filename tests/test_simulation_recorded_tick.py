from __future__ import annotations

import json
import os
import shutil
import unittest
import warnings
from pathlib import Path
from tempfile import TemporaryDirectory

from monte.signals import Midpoint
from monte.strategy import (
    ConstantReceive,
    Quoter,
    SIMULATION_CSVS,
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulation,
    StrategySimulationBatch,
)
from monte.strategy.simulation import run_strategy_simulation_binary


class SimulationRecordedTickTests(unittest.TestCase):
    REPO_ROOT = Path(__file__).resolve().parents[1]
    FIXTURES = REPO_ROOT / "tests" / "fixtures"
    MARKET_DATA = FIXTURES / "market_data"

    DEFINITION_FIXTURES = (
        "arcus_btcusdgp_2026-12-28",
        "bitget_btcusdtp_2026-12-07_154810_154910",
        "edgex_btcusdcp_2026-12-21",
        "extended_btcusdcp_2026-12-11",
        "ondo_btcusdp_2026-12-21",
        "phoenix_solusdcp_2026-12-22",
        "qfex_aaplusdp_2026-12-12",
    )

    def _require_backend(self) -> str:
        cargo = shutil.which("cargo")
        if cargo is None and not os.environ.get("MONTE_STRATEGY_SIMULATION_BINARY"):
            self.skipTest("cargo is required to run the Rust simulation backend")
        return cargo or "cargo"

    def test_definition_fixtures_match_exactly_without_tick_sizes(self) -> None:
        cargo = self._require_backend()
        for fixture_name in self.DEFINITION_FIXTURES:
            with self.subTest(fixture=fixture_name):
                fixture_dir = self.FIXTURES / "simulations" / fixture_name
                with TemporaryDirectory() as tmp:
                    run_dir = Path(tmp)
                    out = SimulationOutput(run_dir, SIMULATION_CSVS)
                    shutil.copyfile(fixture_dir / "strategy.json", run_dir / "strategy.json")
                    cfg = json.loads((fixture_dir / "simulation.json").read_text(encoding="utf-8"))
                    cfg["market_data_root"] = str(self.MARKET_DATA)
                    cfg["strategy_path"] = "strategy.json"
                    cfg["output"] = out.to_dict()
                    cfg["default_tick_size"] = 0.000001
                    cfg.pop("tick_sizes", None)
                    cfg_path = run_dir / "simulation.json"
                    cfg_path.write_text(json.dumps(cfg, indent=2) + "\n", encoding="utf-8")

                    completed = run_strategy_simulation_binary(
                        cfg_path, self.REPO_ROOT, cargo=cargo
                    )
                    self.assertEqual(
                        completed.returncode,
                        0,
                        f"{fixture_name} failed:\n{completed.stderr}",
                    )
                    self.assertNotIn("MONTE_SIM_WARNING:", completed.stderr)
                    for name in SIMULATION_CSVS:
                        self.assertEqual(
                            out.csv_path(name).read_bytes(),
                            (fixture_dir / f"{name}.csv").read_bytes(),
                            f"{fixture_name}/{name}.csv differed without tick_sizes",
                        )

    def test_legacy_recording_without_tick_warns_in_python_and_explicit_tick_is_silent(
        self,
    ) -> None:
        cargo = self._require_backend()
        valuation = Midpoint("BYBIT.BTCUSDTP")
        strategy = Strategy(
            actors=[
                Quoter(
                    valuation=valuation,
                    instrument="BYBIT.BTCUSDTP",
                    quantity=0.001,
                    iterations_widen=1,
                    iterations_max=2,
                    baseline_edge_bps=0.25,
                    prop_skew_entry=0,
                    prop_skew_exit=0,
                    prop_maintain=0,
                )
            ],
            pnl_mark_signal=valuation,
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1_000},
            max_short_position=0.01,
        )
        start_ns = 1_792_981_820_000_000_000
        end_ns = 1_792_981_840_000_000_000
        sim_cfg = SimulatorConfig("BYBIT.BTCUSDTP", ConstantReceive(alo_submit_ms=0, non_alo_submit_ms=0, cancel_ms=0))

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Single run without tick_sizes on legacy Bybit recording warns once.
            sim_no_tick = StrategySimulation(
                strategy=strategy,
                market_data_root=self.MARKET_DATA,
                start_ns=start_ns,
                end_ns=end_ns,
                output=SimulationOutput(root / "single_warn"),
                simulator=sim_cfg,
                instruments=["BYBIT.BTCUSDTP"],
            )
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                sim_no_tick.run(self.REPO_ROOT, cargo=cargo)
            tick_warnings = [w for w in caught if "BYBIT.BTCUSDTP" in str(w.message)]
            self.assertEqual(len(tick_warnings), 1)
            self.assertIn("default_tick_size", str(tick_warnings[0].message))
            self.assertIn("tick_sizes", str(tick_warnings[0].message))

            # Batch run without tick_sizes also forwards the warning to Python.
            batch_no_tick = StrategySimulationBatch(
                cases=[
                    SimulationCase("a", strategy, SimulationOutput(root / "batch_a")),
                    SimulationCase("b", strategy, SimulationOutput(root / "batch_b")),
                ],
                market_data_root=self.MARKET_DATA,
                start_ns=start_ns,
                end_ns=end_ns,
                simulator=sim_cfg,
                instruments=["BYBIT.BTCUSDTP"],
            )
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                batch_no_tick.run(self.REPO_ROOT, cargo=cargo)
            tick_warnings = [w for w in caught if "BYBIT.BTCUSDTP" in str(w.message)]
            self.assertEqual(len(tick_warnings), 1)

            # Explicit tick_sizes silences the warning.
            sim_explicit = StrategySimulation(
                strategy=strategy,
                market_data_root=self.MARKET_DATA,
                start_ns=start_ns,
                end_ns=end_ns,
                output=SimulationOutput(root / "single_explicit"),
                simulator=sim_cfg,
                instruments=["BYBIT.BTCUSDTP"],
                tick_sizes={"BYBIT.BTCUSDTP": 0.1},
            )
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                sim_explicit.run(self.REPO_ROOT, cargo=cargo)
            self.assertEqual(
                [w for w in caught if "BYBIT.BTCUSDTP" in str(w.message)],
                [],
            )

    def test_signal_only_instrument_with_no_tick_does_not_warn(self) -> None:
        cargo = self._require_backend()
        valuation = Midpoint("COINBASE.MONUSD")
        strategy = Strategy(
            actors=[
                Quoter(
                    valuation=valuation,
                    instrument="KURU2.MONUSDC",
                    quantity=100,
                    iterations_widen=1,
                    iterations_max=2,
                    baseline_edge_bps=5.0,
                    prop_skew_entry=0,
                    prop_skew_exit=0,
                    prop_maintain=0,
                )
            ],
            pnl_mark_signal=Midpoint("KURU2.MONUSDC"),
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1_000},
            max_short_position=1_000,
        )
        with TemporaryDirectory() as tmp:
            sim = StrategySimulation(
                strategy=strategy,
                market_data_root=self.MARKET_DATA,
                start_ns=1_796_396_400_000_000_000,
                end_ns=1_796_396_460_000_000_000,
                output=SimulationOutput(Path(tmp)),
                simulator=SimulatorConfig("KURU2.MONUSDC", ConstantReceive(alo_submit_ms=0, non_alo_submit_ms=0, cancel_ms=0)),
                instruments=["KURU2.MONUSDC", "COINBASE.MONUSD"],
            )
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                sim.run(self.REPO_ROOT, cargo=cargo)
            self.assertEqual(
                [w for w in caught if "tick" in str(w.message).lower()],
                [],
            )


if __name__ == "__main__":
    unittest.main()
