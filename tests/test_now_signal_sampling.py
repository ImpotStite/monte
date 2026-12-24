"""Sample `Now` on real KURU2 MON/USDC data, which has three kinds of event:
packets stamped with whole-second block times, `TimeClock(2)` events on a
two-second grid, and the half-second `ClockSampler` ticks themselves.

Every row's `Now` equals its `timestamp`. One value holds from a packet's first
update through its tail, and a sampler tick advances `now_ns` before the row is
sampled.
"""
import csv
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    BookSampler, ClockSampler, SignalSampling, SignalSamplingSpec, TradeSampler,
)
from monte.signals import Expression, Now, TimeClock
from tests.signal_sampling_fixture import assert_matches_fixture
from tests.venue_sampling import book_level_fields, trade_fields

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures"
STEM = "kuru2_monusdc_now_2026-10-19_144700_144900"
INSTRUMENT = "KURU2.MONUSDC"
WINDOW_START_NS = 1_792_421_220_000_000_000


def sampling_spec(output_path):
    fields = [
        *book_level_fields(INSTRUMENT),
        *trade_fields(INSTRUMENT),
        TimeClock(2),
        Now(),
        # Seconds since 14:47:00. Depends on `Now`, so its sampler-tick rows
        # show that dependents update before the sampler reads them.
        Expression(f"(s0 - {WINDOW_START_NS}) / 1000000000", [Now()]),
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[
            ClockSampler(interval_ms=500),
            BookSampler(instrument=INSTRUMENT, bbo_price_only=True),
            BookSampler(instrument=INSTRUMENT, bbo_quantity_only=True),
            TradeSampler(instrument=INSTRUMENT),
        ],
        start_ts="2026-10-19T14:47:00 GMT",
        end_ts="2026-10-19T14:49:00 GMT",
        output_path=str(output_path),
        output_format="csv",
    )


class NowSignalSamplingTests(unittest.TestCase):
    def test_now_sampling(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={
                    "MARKET_DATA_ROOT": FIXTURES / "market_data",
                },
            )
            expected = FIXTURES / f"{STEM}.csv"
            assert_matches_fixture(self, output.read_text(), expected)

    def test_now_is_the_row_timestamp(self):
        with (FIXTURES / f"{STEM}.csv").open() as handle:
            rows = list(csv.DictReader(handle))
        self.assertGreaterEqual(len(rows), 200)

        def column(prefix):
            return next(name for name in rows[0] if name.startswith(prefix))

        now, sampler_clock, time_clock = column("Now"), column("ClockSampler"), column("TimeClock")
        for row in rows:
            self.assertEqual(row[now], row["timestamp"])
        packet_rows = [row for row in rows if row[sampler_clock] == "0"]
        time_clock_rows = [row for row in rows if float(row[time_clock]) == 1.0]
        sampler_only_rows = [
            row for row in rows if row[sampler_clock] == "1" and float(row[time_clock]) == 0.0
        ]
        # Block times are whole seconds.
        self.assertTrue(packet_rows)
        self.assertTrue(all(int(row[now]) % 1_000_000_000 == 0 for row in packet_rows))
        # The two-second grid strictly inside the window: the sampler's first
        # tick comes after `start_ts`, and `end_ts` is exclusive.
        self.assertEqual(len(time_clock_rows), 59)
        # Sampler ticks between blocks advance `Now`, and its dependents, on
        # their own.
        elapsed = column("Expression")
        self.assertTrue(any(int(row[now]) % 1_000_000_000 for row in sampler_only_rows))
        for row in rows:
            self.assertEqual(
                float(row[elapsed]), (int(row[now]) - WINDOW_START_NS) / 1_000_000_000
            )

if __name__ == "__main__":
    unittest.main()
