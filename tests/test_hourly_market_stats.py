from __future__ import annotations

import contextlib
from datetime import date
import io
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest import mock

from monte.market_stats.hourly_market_stats import (
    DEFAULT_WARMUP_SECONDS,
    HOUR_NS,
    MIDPOINT_EXPRESSION,
    SPREAD_BPS_EXPRESSION,
    STAT_NAMES,
    compute_daily_hourly_market_stats,
    main,
    render_csv,
)
from monte.signal_sampling.historical_research import HistoricalResearchClient

ROOT = Path(__file__).resolve().parents[1]
DAY = date(2026, 6, 21)
DAY_START_NS = 1_782_000_000_000_000_000
WARMUP_NS = DEFAULT_WARMUP_SECONDS * 1_000_000_000

# The fake's row for hour h: each statistic in STAT_NAMES order. An empty
# string is an invalid Aggregate, as for an hour without trades or a book.
FAKE_ROW = {
    "trade_count": "{h}.000000",
    "base_volume": "3.500000",
    "notional": "12.000000",
    "buy_notional": "5.000000",
    "sell_notional": "7.000000",
    "avg_bbo_spread_bps": "20.000000",
    "spread_bps_100": "30.000000",
    "spread_bps_1000": "40.000000",
    "spread_bps_10000": "50.000000",
    "spread_bps_25000": "55.000000",
    "spread_bps_50000": "58.000000",
    "spread_bps_100000": "",
    "start_price": "2.000000",
    "min_trade_price": "3.000000",
    "max_trade_price": "4.000000",
    "packet_count": "5.000000",
    "update_count": "8.000000",
}


def write_fake_signal_sampling(
    root: Path, *, failing: str | None = None, failing_hour: int | None = None
) -> Path:
    """A fake signal_sampling that writes each hour's `EndSampler` row.

    It records every spec it gets under `root/specs`, and the other files in
    its output directory when it ran under `root/listings`. It fails like a
    rejected segment for instrument `failing`, at every hour or at
    `failing_hour`.
    """
    (root / "specs").mkdir(exist_ok=True)
    (root / "listings").mkdir(exist_ok=True)
    values = [FAKE_ROW[name] for name in STAT_NAMES]
    fake = root / "fake_signal_sampling.py"
    fake.write_text(
        "\n".join(
            [
                "#!/usr/bin/env python3",
                "import json, os, pathlib, sys",
                "spec = json.loads(sys.stdin.read())",
                "instrument = spec['feeds'][0]['instrument']",
                f"hour = (spec['start_ts'] - {DAY_START_NS}) // {HOUR_NS}",
                f"root = pathlib.Path({str(root)!r})",
                "(root / 'specs' / f'{instrument}-{hour:02d}.json').write_text(json.dumps(spec))",
                "out = pathlib.Path(spec['output_path'])",
                "(root / 'listings' / f'{instrument}-{hour:02d}.json').write_text(",
                "    json.dumps(sorted(os.listdir(out.parent))))",
                f"if instrument == {failing!r} and {failing_hour!r} in (None, hour):",
                "    print('Error: failed to open replay-view/x/1783185300000000000.avro', file=sys.stderr)",
                "    print('Caused by: Failed to read header', file=sys.stderr)",
                "    sys.exit(1)",
                "end = spec['samplers'][0]['id']",
                "header = ','.join(['timestamp', end, *spec['output_signals']])",
                f"values = [v.format(h=hour) for v in {values!r}]",
                "row = ','.join([str(spec['end_ts']), '1', *values])",
                "out.write_text(header + '\\n' + row + '\\n', encoding='utf-8')",
            ]
        ),
        encoding="utf-8",
    )
    fake.chmod(0o755)
    return fake


def compute(root: Path, fake: Path, instruments: list[str], **kwargs):
    return compute_daily_hourly_market_stats(
        day=DAY,
        instruments=instruments,
        market_data_root=root / "market_data",
        catalog_root=root / "catalog",
        signal_sampling_binary_path=fake,
        colo="fal",
        **kwargs,
    )


class HourlyMarketStatsTests(unittest.TestCase):
    def test_each_hour_replays_on_its_own_after_a_warmup(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            result = compute(root, write_fake_signal_sampling(root), ["KURU1.MONUSDC"])

            specs = [
                json.loads((root / "specs" / f"KURU1.MONUSDC-{hour:02d}.json").read_text())
                for hour in range(24)
            ]
            for hour, spec in enumerate(specs):
                start = DAY_START_NS + hour * HOUR_NS
                self.assertEqual(spec["start_ts"], start)
                self.assertEqual(spec["end_ts"], start + HOUR_NS)
                self.assertEqual(spec["init_ts"], start - WARMUP_NS)
                self.assertEqual([s["type"] for s in spec["samplers"]], ["EndSampler"])
                aggregates = [s for s in spec["signals"] if s["type"] == "Aggregate"]
                self.assertEqual(len(aggregates), len(STAT_NAMES))
                # The warmup stays out of every statistic.
                self.assertTrue(all(s["start_ns"] == start for s in aggregates))

            spec = specs[0]
            by_id = {signal["id"]: signal for signal in spec["signals"]}
            modes = [by_id[signal_id]["mode"] for signal_id in spec["output_signals"]]
            self.assertEqual(
                modes,
                ["sum"] * 5 + ["mean"] * 7 + ["first", "min", "max", "delta", "delta"],
            )
            clock = next(s for s in spec["signals"] if s["type"] == "TimeClock")
            self.assertEqual(clock["interval_seconds"], 60)
            clocked = [s for s in spec["signals"] if s["type"] == "Aggregate" and s["sample_signal"]]
            self.assertEqual(len(clocked), 8)
            self.assertTrue(all(s["sample_signal"] == clock["id"] for s in clocked))
            expressions = [s["expression"] for s in spec["signals"] if s["type"] == "Expression"]
            self.assertEqual(sorted(expressions), sorted([SPREAD_BPS_EXPRESSION] * 7 + [MIDPOINT_EXPRESSION]))
            price_for_notional = [s for s in spec["signals"] if s["type"] == "PriceForNotional"]
            self.assertEqual(
                sorted((s["target_notional"], s["metric"]) for s in price_for_notional),
                sorted(
                    (target, metric)
                    for target in (100, 1000, 10000, 25000, 50000, 100000)
                    for metric in ("bid", "ask")
                ),
            )
            self.assertTrue(all(s["invalid_if_out_of_size"] for s in price_for_notional))
            counters = [s for s in spec["signals"] if s["type"] == "MarketDataCounter"]
            self.assertEqual(sorted(s["mode"] for s in counters), ["packets", "updates"])

            self.assertEqual([row.hour for row in result.rows], list(range(24)))
            first, last = result.rows[0], result.rows[23]
            self.assertEqual((first.instrument, first.date), ("KURU1.MONUSDC", DAY))
            self.assertEqual((first.trade_count, last.trade_count), (0, 23))
            self.assertEqual(first.base_volume, 3.5)
            self.assertEqual(first.notional, 12.0)
            self.assertEqual(first.buy_notional, 5.0)
            self.assertEqual(first.sell_notional, 7.0)
            self.assertEqual(first.avg_bbo_spread_bps, 20.0)
            self.assertEqual(first.spread_bps_100, 30.0)
            self.assertEqual(first.spread_bps_50000, 58.0)
            self.assertIsNone(first.spread_bps_100000)
            self.assertEqual(first.start_price, 2.0)
            self.assertEqual((first.min_trade_price, first.max_trade_price), (3.0, 4.0))
            self.assertEqual((first.packet_count, first.update_count), (5, 8))

    def test_each_hour_table_is_deleted_before_the_next_hour_runs(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            compute(root, write_fake_signal_sampling(root), ["KURU1.MONUSDC"], jobs=1)

            listings = [
                json.loads(path.read_text()) for path in sorted((root / "listings").iterdir())
            ]
            self.assertEqual(listings, [[]] * 24)

    def test_keep_going_skips_a_failed_hour_and_keeps_the_rest(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake = write_fake_signal_sampling(root, failing="BYBIT.BTCUSDT", failing_hour=5)

            result = compute(root, fake, ["BYBIT.BTCUSDT", "KURU1.MONUSDC"], keep_going=True)

            self.assertEqual(len(result.rows), 47)
            bybit_hours = [row.hour for row in result.rows if row.instrument == "BYBIT.BTCUSDT"]
            self.assertEqual(bybit_hours, [hour for hour in range(24) if hour != 5])
            self.assertEqual(
                [(f.instrument, f.hour) for f in result.failures], [("BYBIT.BTCUSDT", 5)]
            )
            # The stderr naming the rejected file is what makes a failure fixable.
            self.assertIn("BYBIT.BTCUSDT hour 5", result.failures[0].error)
            self.assertIn("1783185300000000000.avro", result.failures[0].error)
            self.assertIn("Failed to read header", result.failures[0].error)

    def test_without_keep_going_a_failed_hour_aborts_the_day(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake = write_fake_signal_sampling(root, failing="BYBIT.BTCUSDT")

            with self.assertRaises(subprocess.CalledProcessError):
                compute(root, fake, ["BYBIT.BTCUSDT", "KURU1.MONUSDC"])

    def test_fetch_prefetches_each_day_once_with_its_warmup(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            with mock.patch.object(HistoricalResearchClient, "prefetch") as prefetch:
                compute(
                    root,
                    write_fake_signal_sampling(root),
                    ["KURU1.MONUSDC", "BYBIT.BTCUSDT"],
                    fetch=True,
                )

            prefetch.assert_called_once()
            self.assertEqual(prefetch.call_args.args[0], ["KURU1.MONUSDC", "BYBIT.BTCUSDT"])
            seed_window_ns = 900 * 1_000_000_000
            self.assertEqual(
                prefetch.call_args.kwargs["start"], DAY_START_NS - WARMUP_NS - seed_window_ns
            )
            self.assertEqual(prefetch.call_args.kwargs["end"], DAY_START_NS + 24 * HOUR_NS)
            # Only the segments the replays read, not the whole previous day.
            self.assertEqual(
                prefetch.call_args.kwargs["segment_window_start"],
                DAY_START_NS - WARMUP_NS - seed_window_ns,
            )
            self.assertEqual(
                prefetch.call_args.kwargs["segment_window_end"], DAY_START_NS + 24 * HOUR_NS
            )

    def test_main_writes_computed_rows_and_exits_nonzero_on_a_skip(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake = write_fake_signal_sampling(root, failing="BYBIT.BTCUSDT")
            output = root / "stats.csv"
            stderr = io.StringIO()

            with contextlib.redirect_stderr(stderr):
                rc = main(
                    [
                        "--colo",
                        "fal",
                        "--date",
                        "2026-06-21",
                        "--instrument",
                        "BYBIT.BTCUSDT",
                        "--instrument",
                        "KURU1.MONUSDC",
                        "--market-data-root",
                        str(root / "market_data"),
                        "--catalog-root",
                        str(root / "catalog"),
                        "--signal-sampling-binary",
                        str(fake),
                        "--format",
                        "csv",
                        "--keep-going",
                        "--output",
                        str(output),
                    ]
                )

            self.assertEqual(rc, 1)
            lines = output.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 25)
            self.assertTrue(all(line.startswith("KURU1.MONUSDC,") for line in lines[1:]))
            row = dict(zip(lines[0].split(","), lines[1].split(",")))
            self.assertEqual(float(row["base_volume"]), 3.5)
            self.assertIn("skipped BYBIT.BTCUSDT hour 0", stderr.getvalue())
            self.assertIn("Failed to read header", stderr.getvalue())

    def test_main_preserves_csv_price_precision_by_default(self) -> None:
        prices = {
            "start_price": "0.000003271250",
            "min_trade_price": "12345.12345678",
            "max_trade_price": "12345.12345679",
        }
        with TemporaryDirectory() as tmp, mock.patch.dict(FAKE_ROW, prices):
            root = Path(tmp)
            output = root / "stats.csv"
            rc = main(
                [
                    "--colo",
                    "fal",
                    "--date",
                    "2026-06-21",
                    "--instrument",
                    "BYBIT.1000SATSUSDT",
                    "--market-data-root",
                    str(root / "market_data"),
                    "--catalog-root",
                    str(root / "catalog"),
                    "--signal-sampling-binary",
                    str(write_fake_signal_sampling(root)),
                    "--format",
                    "csv",
                    "--output",
                    str(output),
                ]
            )

            self.assertEqual(rc, 0)
            lines = output.read_text(encoding="utf-8").splitlines()
            row = dict(zip(lines[0].split(","), lines[1].split(",")))
            for name, price in prices.items():
                self.assertEqual(float(row[name]), float(price))

    def test_main_reports_signal_sampling_stderr_when_it_aborts(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake = write_fake_signal_sampling(root, failing="BYBIT.BTCUSDT")
            stderr = io.StringIO()

            with contextlib.redirect_stderr(stderr):
                rc = main(
                    [
                        "--colo",
                        "fal",
                        "--date",
                        "2026-06-21",
                        "--instrument",
                        "BYBIT.BTCUSDT",
                        "--market-data-root",
                        str(root / "market_data"),
                        "--catalog-root",
                        str(root / "catalog"),
                        "--signal-sampling-binary",
                        str(fake),
                        "--output",
                        str(root / "stats.json"),
                    ]
                )

            self.assertEqual(rc, 1)
            self.assertFalse((root / "stats.json").exists())
            self.assertIn("Failed to read header", stderr.getvalue())

    def test_rendering_uses_requested_columns_and_rounding(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            result = compute(root, write_fake_signal_sampling(root), ["COINBASE.MONUSD"])

            text = render_csv(
                result,
                volume_decimals=0,
                spread_decimals=4,
                bps_decimals=2,
                price_decimals=3,
            )
            self.assertTrue(
                text.startswith(
                    "instrument,date,hour,trade_count,base_volume,notional,buy_notional,sell_notional,avg_bbo_spread_bps,spread_bps_100,spread_bps_1000,spread_bps_10000,spread_bps_25000,spread_bps_50000,spread_bps_100000,start_price,min_trade_price,max_trade_price,packet_count,update_count\n"
                )
            )
            self.assertIn(
                "COINBASE.MONUSD,2026-06-21,7,7,4,12,5,7,20.00,30.00,40.00,50.00,55.00,58.00,,2.000,3.000,4.000,5,8\n",
                text,
            )


class HourlyMarketStatsReplayTests(unittest.TestCase):
    """The job end to end, on the checked-in BINANCE.MONUSDTP recording of
    2026-06-23 09:00 to 09:05: hour 9 has data, every other hour has none."""

    @classmethod
    def setUpClass(cls) -> None:
        binary = os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY")
        if binary is None:
            subprocess.run(
                ["cargo", "build", "-q", "-p", "monte-signal-sampling", "--bin", "signal_sampling"],
                cwd=ROOT,
                check=True,
                capture_output=True,
            )
            binary = str(ROOT / "target/debug/signal_sampling")
        cls.result = compute_daily_hourly_market_stats(
            day=date(2026, 6, 23),
            instruments=["BINANCE.MONUSDTP"],
            market_data_root=ROOT / "tests/fixtures/market_data",
            signal_sampling_binary_path=binary,
            colo="fal",
        )

    def test_the_hour_with_data_has_its_trades_spreads_and_packets(self) -> None:
        self.assertEqual(self.result.failures, ())
        self.assertEqual(len(self.result.rows), 24)
        row = self.result.rows[9]
        self.assertGreater(row.trade_count, 200)
        self.assertGreater(row.base_volume, 0)
        self.assertAlmostEqual(row.buy_notional + row.sell_notional, row.notional, places=3)
        self.assertLessEqual(row.min_trade_price, row.max_trade_price)
        self.assertGreater(row.packet_count, row.trade_count / 10)
        self.assertGreaterEqual(row.update_count, row.packet_count)
        # The recording starts at 09:00 with no earlier data to warm up on, so
        # the first clock sample with a book is 09:01; the last is 09:05.
        self.assertIsNotNone(row.avg_bbo_spread_bps)
        self.assertIsNotNone(row.start_price)
        self.assertLessEqual(row.min_trade_price * 0.99, row.start_price)

    def test_hours_without_data_are_empty(self) -> None:
        for row in self.result.rows:
            if row.hour == 9:
                continue
            self.assertEqual((row.trade_count, row.packet_count, row.update_count), (0, 0, 0))
            self.assertEqual(row.notional, 0.0)
            self.assertIsNone(row.start_price)
            self.assertIsNone(row.min_trade_price)
            self.assertIsNone(row.avg_bbo_spread_bps)


class RunRemoteCommandTest(unittest.TestCase):
    def test_run_remote_command_handles_output_and_partial_exit(self) -> None:
        import subprocess
        from unittest import mock

        from monte.market_stats._common import run_remote_command

        with TemporaryDirectory() as tmp:
            out = Path(tmp) / "out.json"
            partial_result = subprocess.CompletedProcess(
                ["ssh"], returncode=1, stdout='{"rows": []}\n', stderr="warn\n"
            )
            with mock.patch("subprocess.run", return_value=partial_result):
                self.assertEqual(
                    run_remote_command(["ssh"], output_path=out, allow_partial=True),
                    1,
                )
            self.assertEqual(out.read_text(encoding="utf-8"), '{"rows": []}\n')

            out_fail = Path(tmp) / "fail.json"
            with mock.patch("subprocess.run", return_value=partial_result):
                self.assertEqual(
                    run_remote_command(["ssh"], output_path=out_fail, allow_partial=False),
                    1,
                )
            self.assertFalse(out_fail.exists())


if __name__ == "__main__":
    unittest.main()
