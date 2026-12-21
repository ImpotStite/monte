from __future__ import annotations

from datetime import date
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.market_stats.hourly_volume import (
    aggregate_sampling_csv,
    compute_daily_hourly_volume,
    discover_instruments,
    render_csv,
)


class HourlyVolumeTests(unittest.TestCase):
    def test_compute_daily_hourly_volume_runs_signal_sampling_and_aggregates_rows(self) -> None:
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
                        "out.write_text('\\n'.join([",
                        "  'timestamp,TradeSampler:any,trade_quantity,trade_price',",
                        "  '1782000300000000000,1,2,3',",
                        "  '1782000300000000000,1,1.6,4',",
                        "  '1782003600000000000,1,10,2',",
                        "]) + '\\n', encoding='utf-8')",
                    ]
                ),
                encoding="utf-8",
            )
            fake_signal_sampling.chmod(0o755)

            result = compute_daily_hourly_volume(
                colo="fal",
                day=date(2026, 6, 21),
                instruments=["COINBASE.MONUSD"],
                market_data_root=root / "market_data",
                catalog_root=root / "catalog",
                signal_sampling_binary_path=fake_signal_sampling,
            )

            spec = json.loads(sampled_spec.read_text(encoding="utf-8"))
            # Every trade must be sampled, including trades sharing a packet.
            trade_sampler = next(
                s for s in spec["samplers"] if s["type"] == "TradeSampler"
            )
            self.assertTrue(trade_sampler["intra_packet"])
            self.assertEqual(spec["start_ts"], 1782000000000000000)
            self.assertEqual(spec["end_ts"], 1782086400000000000)
            self.assertEqual(spec["feeds"], [{"instrument": "COINBASE.MONUSD"}])
            self.assertEqual(
                [signal["type"] for signal in spec["signals"]],
                ["TradeAttrImpulse", "TradeAttrImpulse"],
            )
            self.assertEqual(spec["samplers"][0]["type"], "TradeSampler")

            self.assertEqual(len(result.rows), 24)
            self.assertEqual(result.rows[0].trade_count, 2)
            self.assertEqual(result.rows[0].base_volume, 3.6)
            self.assertEqual(result.rows[0].notional_volume, 12.4)
            self.assertEqual(result.rows[1].trade_count, 1)
            self.assertEqual(result.rows[1].base_volume, 10.0)
            self.assertEqual(result.rows[1].notional_volume, 20.0)
            self.assertEqual(result.daily[0].trade_count, 3)
            self.assertEqual(result.daily[0].base_volume, 13.6)
            self.assertEqual(result.daily[0].notional_volume, 32.4)

            daily = result.to_dict(volume_decimals=0)["daily"][0]
            self.assertEqual(daily["base_volume"], 14)
            self.assertEqual(daily["notional_volume"], 32)
            self.assertIn("COINBASE.MONUSD,2,4,12", render_csv(result, volume_decimals=0))

    def test_discover_instruments_reads_catalog_manifests_for_date(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            dated = root / "COINBASE" / "MONUSD" / "default" / "2026-06-21"
            dated.mkdir(parents=True)
            (dated / "manifest.json").write_text(
                json.dumps({"instrument_id": "COINBASE.MONUSD"}),
                encoding="utf-8",
            )
            other_date = root / "KURU" / "MONUSDC" / "default" / "2026-06-20"
            other_date.mkdir(parents=True)
            (other_date / "manifest.json").write_text(
                json.dumps({"instrument_id": "KURU1.MONUSDC"}),
                encoding="utf-8",
            )

            self.assertEqual(
                discover_instruments(root, date(2026, 6, 21), channel="default"),
                ["COINBASE.MONUSD"],
            )

    def test_aggregate_sampling_csv_includes_zero_rows_for_empty_hours(self) -> None:
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "samples.csv"
            path.write_text(
                "timestamp,TradeSampler:any,trade_quantity,trade_price\n",
                encoding="utf-8",
            )

            rows = aggregate_sampling_csv(
                path,
                instrument="KURU1.MONUSDC",
                day=date(2026, 6, 21),
                start_ns=1782000000000000000,
            )

            self.assertEqual(len(rows), 24)
            self.assertTrue(all(row.trade_count == 0 for row in rows))
            self.assertTrue(all(row.base_volume == 0 for row in rows))


if __name__ == "__main__":
    unittest.main()
