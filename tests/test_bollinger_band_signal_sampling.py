"""Sample `BollingerBand` on synthetic Binance MON/USDT perpetual data.

The bands are the textbook setup on one-second bars: the midpoint sampled by
`TimeClock(1)`, `length=20`, `num_std=2`. The input is the midpoint in ticks
of 0.00001, since the bands on a $0.02 instrument are only a few ticks wide
and read more easily in ticks; `percent_b` does not depend on scale. Rows
come from a two-second `ClockSampler`, which coincides with every other band
update, from trades, and from every packet whose midpoint sits outside the
band at the last sample (a breakout).
"""
import csv
import math
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    ClockSampler, EOPSignalSampler, SignalSampling, SignalSamplingSpec, TradeSampler,
)
from monte.signals import (
    BollingerBand, Constant, EMA, Expression, Midpoint, TimeClock,
)
from tests.signal_sampling_fixture import assert_matches_fixture, trades_lead
from tests.venue_sampling import book_level_fields, trade_fields

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures"
STEM = "binance_perp_monusdt_bollinger_band_2026-06-23_090000_090500"
INSTRUMENT = "BINANCE.MONUSDTP"

MIDPOINT = Midpoint(INSTRUMENT)
MIDPOINT_TICKS = Expression("s0 * 100000", [MIDPOINT])
CLOCK = TimeClock(1)
LENGTH = Constant(20.0)
NUM_STD = Constant(2.0)
BANDS = {
    output: BollingerBand(MIDPOINT_TICKS, CLOCK, LENGTH, NUM_STD, output)
    for output in ("middle", "upper", "lower", "percent_b")
}
EMA_MIDPOINT = EMA(MIDPOINT_TICKS, CLOCK, LENGTH)
# 1 while the midpoint is above the upper band or below the lower band, as of
# the last sample.
BREAKOUT = Expression("(s0 > 1) + (s0 < 0)", [BANDS["percent_b"]])


def sampling_spec(output_path):
    fields = [
        *book_level_fields(INSTRUMENT),
        *trade_fields(INSTRUMENT),
        MIDPOINT,
        MIDPOINT_TICKS,
        CLOCK,
        EMA_MIDPOINT,
        *BANDS.values(),
        BREAKOUT,
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[
            ClockSampler(interval_ms=2000),
            TradeSampler(instrument=INSTRUMENT),
            EOPSignalSampler(BREAKOUT, 1.0, "absolute"),
        ],
        start_ts="2026-06-23T09:00:00 GMT",
        end_ts="2026-06-23T09:05:00 GMT",
        feed_settings=trades_lead(INSTRUMENT),
        output_path=str(output_path),
        output_format="csv",
    )


class BollingerBandSignalSamplingTests(unittest.TestCase):
    def test_bollinger_band_sampling(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            expected = FIXTURES / f"{STEM}.csv"
            assert_matches_fixture(self, output.read_text(), expected)

    def test_fixture_bands_are_consistent(self):
        with (FIXTURES / f"{STEM}.csv").open() as handle:
            rows = list(csv.DictReader(handle))
        self.assertGreaterEqual(len(rows), 200)

        def number(row, signal):
            value = row[signal.id]
            return float(value) if value not in ("", "nan") else None

        breakouts = 0
        for row in rows:
            middle = number(row, BANDS["middle"])
            upper = number(row, BANDS["upper"])
            lower = number(row, BANDS["lower"])
            if middle is None:
                continue
            # The middle band is the EMA with the same input, clock, and length.
            self.assertEqual(middle, number(row, EMA_MIDPOINT))
            self.assertTrue(lower <= middle <= upper)
            # Within the table's six-decimal rounding.
            self.assertTrue(math.isclose(upper - middle, middle - lower, abs_tol=2e-6))
            percent_b = number(row, BANDS["percent_b"])
            if upper == lower:
                self.assertIsNone(percent_b)
            if percent_b is not None:
                breakouts += number(row, BREAKOUT) == 1.0
                self.assertEqual(number(row, BREAKOUT), float(percent_b > 1 or percent_b < 0))
        # The window has breakouts, so the sampler and `percent_b` both matter.
        self.assertGreater(breakouts, 0)

    def test_min_std_floors_band_width_and_keeps_percent_b_valid(self):
        floor = Constant(10.0)
        floored = {
            output: BollingerBand(MIDPOINT_TICKS, CLOCK, LENGTH, NUM_STD, output, min_std=floor)
            for output in ("middle", "upper", "lower", "percent_b")
        }
        # Distinct IDs from unfloored bands, and min_std=None matches omitted default.
        self.assertNotEqual(floored["percent_b"].id, BANDS["percent_b"].id)
        self.assertEqual(
            BollingerBand(MIDPOINT_TICKS, CLOCK, LENGTH, NUM_STD, "percent_b", min_std=None).id,
            BANDS["percent_b"].id,
        )
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "floored.csv"
            fields = [MIDPOINT_TICKS, *floored.values()]
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[ClockSampler(interval_ms=2000)],
                start_ts="2026-06-23T09:00:00 GMT",
                end_ts="2026-06-23T09:05:00 GMT",
                output_path=str(output),
                output_format="csv",
            )
            SignalSampling.run(spec, env={"MARKET_DATA_ROOT": FIXTURES / "market_data"})
            with output.open() as handle:
                rows = list(csv.DictReader(handle))
        self.assertGreaterEqual(len(rows), 100)
        checked = 0
        for row in rows:
            mid = row[floored["middle"].id]
            if mid in ("", "nan"):
                continue
            upper = float(row[floored["upper"].id])
            lower = float(row[floored["lower"].id])
            pct_b = float(row[floored["percent_b"].id])
            self.assertGreaterEqual(upper - lower, 40.0 - 1e-6)
            self.assertTrue(math.isfinite(pct_b))
            checked += 1
        self.assertGreaterEqual(checked, 100)


if __name__ == "__main__":
    unittest.main()
