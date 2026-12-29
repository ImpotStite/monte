"""Track top-of-book imbalance and microprice displacement on synthetic Binance data."""

import csv
import math
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import ClockSampler, SignalSampling, SignalSamplingSpec
from monte.signals import EWCovariance, Expression, Microprice, Midpoint, TimeClock
from tests.signal_sampling_fixture import assert_matches_fixture, trades_lead
from tests.venue_sampling import book_level_fields, trade_fields

FIXTURES = Path(__file__).resolve().parent / "fixtures"
EXPECTED = FIXTURES / "binance_perp_monusdt_ew_covariance_2026-06-23_090000_090500.csv"
INSTRUMENT = "BINANCE.MONUSDTP"
BOOK = book_level_fields(INSTRUMENT)
IMBALANCE = Expression("(s0 - s1) / (s0 + s1)", [BOOK[1], BOOK[2]])
OFFSET = Expression("(s0 - s1) * 100000", [Microprice(INSTRUMENT), Midpoint(INSTRUMENT)])
CLOCK = TimeClock(1)
OUTPUTS = {
    name: EWCovariance(IMBALANCE, OFFSET, CLOCK, output=name, half_life_s=30, min_samples=5)
    for name in ("beta", "corr", "cov", "residual", "r2")
}
UNCENTERED = EWCovariance(
    IMBALANCE, OFFSET, CLOCK, half_life_s=30, min_samples=5, demean=False, min_w_sum=5
)


def sampling_spec(output_path):
    fields = [
        *BOOK, *trade_fields(INSTRUMENT), IMBALANCE, OFFSET, CLOCK,
        *OUTPUTS.values(), UNCENTERED,
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[ClockSampler(1000)],
        start_ts="2026-06-23T09:00:00 GMT",
        end_ts="2026-06-23T09:05:00 GMT",
        feed_settings=trades_lead(INSTRUMENT),
        output_path=str(output_path),
        output_format="csv",
    )


class EWCovarianceSamplingTests(unittest.TestCase):
    def test_clocked_outputs(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "ew_covariance.csv"
            SignalSampling.run(
                sampling_spec(output),
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            with output.open() as handle:
                rows = list(csv.DictReader(handle))
            self.assertGreaterEqual(len(rows), 200)
            for signal in [*OUTPUTS.values(), UNCENTERED]:
                values = [float(row[signal.id]) for row in rows if row[signal.id]]
                self.assertGreaterEqual(len(values), 200)
                self.assertTrue(all(map(math.isfinite, values)))
                self.assertLess(min(values), max(values))
            for row in rows:
                if row[OUTPUTS["corr"].id]:
                    corr = float(row[OUTPUTS["corr"].id])
                    self.assertLessEqual(abs(corr), 1)
                    self.assertAlmostEqual(float(row[OUTPUTS["r2"].id]), corr * corr, places=12)
            assert_matches_fixture(self, output.read_text(), EXPECTED)

    def test_centered_correlation_with_large_offsets(self):
        # Integer quantities remain exactly representable after this shift.
        x, y = BOOK[1:3]
        shifted = [Expression("s0 + 1000000000000000", [s]) for s in (x, y)]
        base = EWCovariance(x, y, CLOCK, output="corr")
        translated = EWCovariance(*shifted, CLOCK, output="corr")
        fields = [x, y, base, translated]
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "shifted.csv"
            SignalSampling.run(
                SignalSamplingSpec(
                    signals=fields,
                    output_signals=fields,
                    samplers=[ClockSampler(1000)],
                    start_ts="2026-06-23T09:00:00 GMT",
                    end_ts="2026-06-23T09:00:21 GMT",
                    feed_settings=trades_lead(INSTRUMENT),
                    output_path=str(output),
                    output_format="csv",
                ),
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            with output.open() as handle:
                rows = list(csv.DictReader(handle))
            for row in rows[10:]:
                self.assertAlmostEqual(float(row[base.id]), float(row[translated.id]), places=12)
            assert_matches_fixture(
                self, output.read_text(), FIXTURES / "ew_covariance_shifted.csv", min_rows=20
            )
