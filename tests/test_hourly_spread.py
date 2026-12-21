from __future__ import annotations

from datetime import date
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.market_stats.hourly_spread import (
    SPREAD_EXPRESSION,
    aggregate_sampling_csv,
    compute_daily_hourly_spread,
    render_csv,
)


class HourlySpreadTests(unittest.TestCase):
    def test_compute_daily_hourly_spread_runs_signal_sampling_and_aggregates_rows(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake_signal_sampling = root / "fake_signal_sampling.py"
            sampled_spec = root / "sampled_spec.json"
            fake_signal_sampling.write_text(
                "\n".join(
                    [
                        "#!/usr/bin/env python3",
                        "import json",
                        "import pathlib",
                        "import sys",
                        "spec = json.loads(sys.stdin.read())",
                        f"pathlib.Path({str(sampled_spec)!r}).write_text(json.dumps(spec), encoding='utf-8')",
                        "out = pathlib.Path(spec['output_path'])",
                        "sampler = spec['samplers'][0]['id']",
                        "spread = spec['output_signals'][0]",
                        "out.write_text('\\n'.join([",
                        "  f'timestamp,{sampler},{spread}',",
                        "  '1782000001000000000,1,0.01012',",
                        "  '1782000061000000000,1,0.03',",
                        "  '1782003601000000000,1,0.02006',",
                        "]) + '\\n', encoding='utf-8')",
                    ]
                ),
                encoding="utf-8",
            )
            fake_signal_sampling.chmod(0o755)

            result = compute_daily_hourly_spread(
                colo="fal",
                day=date(2026, 6, 21),
                instruments=["COINBASE.MONUSD"],
                market_data_root=root / "market_data",
                catalog_root=root / "catalog",
                signal_sampling_binary_path=fake_signal_sampling,
            )

            spec = json.loads(sampled_spec.read_text(encoding="utf-8"))
            self.assertEqual(spec["start_ts"], 1782000000000000000)
            self.assertEqual(spec["end_ts"], 1782086400000000000)
            self.assertEqual(spec["feeds"], [{"instrument": "COINBASE.MONUSD"}])
            self.assertEqual(
                [signal["type"] for signal in spec["signals"]],
                ["PriceForSize", "PriceForSize", "Expression"],
            )
            price_signals = [
                signal for signal in spec["signals"] if signal["type"] == "PriceForSize"
            ]
            self.assertEqual([signal["metric"] for signal in price_signals], ["bid", "ask"])
            self.assertEqual(price_signals[0]["target_qty"], 10000)
            expression = next(
                signal for signal in spec["signals"] if signal["type"] == "Expression"
            )
            self.assertEqual(expression["expression"], SPREAD_EXPRESSION)
            self.assertEqual(spec["samplers"][0]["type"], "ClockSampler")
            self.assertEqual(spec["samplers"][0]["interval_ms"], 60000)
            self.assertEqual(spec["output_signals"], [expression["id"]])

            self.assertEqual(len(result.rows), 24)
            self.assertEqual(result.rows[0].sample_count, 2)
            self.assertAlmostEqual(result.rows[0].average_spread or 0.0, 0.02006)
            self.assertEqual(result.rows[1].sample_count, 1)
            self.assertAlmostEqual(result.rows[1].average_spread or 0.0, 0.02006)
            self.assertEqual(result.daily[0].sample_count, 3)
            self.assertAlmostEqual(result.daily[0].average_spread or 0.0, 0.02006)

            daily = result.to_dict(spread_decimals=4)["daily"][0]
            self.assertEqual(daily["average_spread"], 0.0201)
            self.assertIn("COINBASE.MONUSD,10000,2,0.0201", render_csv(result, spread_decimals=4))

    def test_aggregate_sampling_csv_skips_invalid_spread_samples(self) -> None:
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "samples.csv"
            path.write_text(
                "\n".join(
                    [
                        "timestamp,ClockSampler:any,Expression:spread",
                        "1782000001000000000,1,0.01",
                        "1782000061000000000,1,",
                        "1782000121000000000,1,0.03",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            rows = aggregate_sampling_csv(
                path,
                instrument="KURU1.MONUSDC",
                day=date(2026, 6, 21),
                start_ns=1782000000000000000,
                lot_size=10000,
                spread_column="Expression:spread",
            )

            self.assertEqual(len(rows), 24)
            self.assertEqual(rows[0].sample_count, 2)
            self.assertAlmostEqual(rows[0].average_spread or 0.0, 0.02)
            self.assertEqual(rows[1].sample_count, 0)
            self.assertIsNone(rows[1].average_spread)


if __name__ == "__main__":
    unittest.main()
