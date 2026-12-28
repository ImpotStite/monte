from __future__ import annotations

import json
import os
import subprocess
import sys
import unittest


class ScriptEntrypointTests(unittest.TestCase):
    def test_deployment_services_entrypoint_prefers_src_module(self) -> None:
        result = self._run(
            [
                "scripts/deployment/services.py",
                "validate",
                "--config",
                "control-repo-example/deploy/hosts/fal0/production-services.json",
                "--repo-root",
                ".",
                "--colos",
                "control-repo-example/deploy/colos.csv",
            ]
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(json.loads(result.stdout)["ok"])

    def test_historical_research_entrypoint_prefers_src_module(self) -> None:
        result = self._run(
            [
                "scripts/signal_sampling/historical_research.py",
                "partitions",
                "--instrument",
                "COINBASE.MONUSD",
                "--start",
                "2026-06-20T00:00:00Z",
                "--end",
                "2026-06-20T00:01:00Z",
            ]
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            json.loads(result.stdout)["partitions"],
            ["COINBASE/MONUSD/default/2026-06-20"],
        )

    def test_help_entrypoints_prefer_src_module(self) -> None:
        for script in (
            "scripts/market_data/hourly_spread.py",
            "scripts/market_data/hourly_market_stats.py",
            "scripts/market_data/hourly_market_stats_db.py",
            "scripts/market_data/metadata_db.py",
            "scripts/signal_sampling/signal_viewer_sim.py",
            "scripts/simulation/fuzz_batch_isolation.py",
        ):
            with self.subTest(script=script):
                result = self._run([script, "--help"])

                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertTrue(result.stdout.strip())

    def test_market_data_backfill_entrypoint_prefers_src_module(self) -> None:
        result = self._run(
            [
                "scripts/market_data/backfill.py",
                "plan",
                "--exchange",
                "kuru",
                "--start",
                "2026-06-20T00:00:00Z",
                "--end",
                "2026-06-20T00:01:00Z",
                "--market-data-root",
                "/tmp/monte-market-data",
                "--replay-start-block",
                "100",
                "--end-block",
                "200",
            ]
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        self.assertEqual(payload["exchange"], "kuru")
        self.assertEqual(payload["replay_start_block"], 100)
        self.assertEqual(payload["end_block"], 200)

    def test_market_data_fixture_entrypoint_prefers_src_module(self) -> None:
        result = self._run(
            [
                "scripts/market_data/fixture.py",
                "plan",
                "--exchange",
                "kuru",
                "--start",
                "2026-06-20T00:00:00Z",
                "--end",
                "2026-06-20T00:01:00Z",
                "--market-data-root",
                "/tmp/monte-fixture-market-data",
                "--replay-start-block",
                "100",
                "--end-block",
                "200",
            ]
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        self.assertEqual(payload["recipe"], "fixture")
        self.assertEqual(payload["exchange"], "kuru")
        self.assertLess(payload["write_start_ns"], payload["requested_start_ns"])

    @staticmethod
    def _run(argv: list[str]) -> subprocess.CompletedProcess[str]:
        env = os.environ.copy()
        env["PYTHONPATH"] = "src"
        return subprocess.run(
            [sys.executable, *argv],
            text=True,
            capture_output=True,
            env=env,
            check=False,
        )


if __name__ == "__main__":
    unittest.main()
