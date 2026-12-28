"""Signal sampling tests for `RealizedApy` over real Pendle V2 strUSD (4 Feb 2027)
AMM data on Monad (143), 2026-12-27 20:45 to 21:30 UTC.

strUSD's `pyIndex` rises about every six hours. It rose once in this window, at
21:05:32 on chain. No transaction updated it, so the recorder picked it up with
its 15-minute check, at 21:15:00.

Verifies:
- Deterministic fixture parity across >= 200 sampled rows with market context.
- `pyIndex` reaches Signals as the `py_index` scalar, with the values read from
  `YT.pyIndexCurrent()`.
- The rate, its warm-up and the moment it changes, computed independently.
- Python config serialization round trip and validation.
"""

import csv
import math
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    BookSampler,
    ClockSampler,
    SignalSampling,
    SignalSamplingSpec,
)
from monte.signals import (
    BookField,
    ExternalScalar,
    ImpliedApy,
    Midpoint,
    RealizedApy,
    TradeAttrImpulse,
    deserialize_signal_closure,
)
from tests.signal_sampling_fixture import assert_matches_fixture


FIXTURES = Path(__file__).parent / "fixtures"
STEM = "pendle_realized_apy_strusd_04feb2027_2026-12-27_204500_213000"
PT_INSTRUMENT = "PENDLE.143.PT_STRUSD_04FEB2027_A99835"
EXPIRY_S = 1_801_699_200  # 2027-02-04T00:00:00Z
START_NS = 1_798_404_300_000_000_000  # 2026-12-27T20:45:00Z
RISE_NS = 1_798_406_100_000_000_000  # 21:15:00Z
INDEX_BEFORE = 1.0513689
INDEX_AFTER = 1.05143857
YEAR_S = 31_536_000.0

INDEX = ExternalScalar(PT_INSTRUMENT, key="py_index")
FULL_10M = RealizedApy(INDEX, window_s=600)
EARLY_30M = RealizedApy(INDEX, window_s=1_800, min_window_s=60)


def sampling_spec(output_path):
    fields = [
        BookField(PT_INSTRUMENT, "bid", "price", 0),
        BookField(PT_INSTRUMENT, "bid", "quantity", 0),
        BookField(PT_INSTRUMENT, "ask", "quantity", 0),
        BookField(PT_INSTRUMENT, "ask", "price", 0),
        TradeAttrImpulse(PT_INSTRUMENT, "signed_quantity"),
        TradeAttrImpulse(PT_INSTRUMENT, "price"),
        ImpliedApy(Midpoint(PT_INSTRUMENT), EXPIRY_S),
        INDEX,
        FULL_10M,
        EARLY_30M,
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[
            BookSampler(instrument=PT_INSTRUMENT, bbo_price_only=True),
            ClockSampler(interval_ms=10_000),
        ],
        init_ts="2026-12-27T20:45:00 GMT",
        start_ts="2026-12-27T20:45:00 GMT",
        end_ts="2026-12-27T21:30:00 GMT",
        output_path=str(output_path),
        output_format="csv",
    )


def annualized(growth, elapsed_s):
    return math.pow(growth, YEAR_S / elapsed_s) - 1.0


class RealizedApySignalSamplingTests(unittest.TestCase):
    def test_sampling_matches_fixture(self):
        with TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            assert_matches_fixture(
                self,
                output.read_text(),
                FIXTURES / f"{STEM}.csv",
                min_rows=200,
            )

    def test_rates_match_an_independent_calculation(self):
        with (FIXTURES / f"{STEM}.csv").open() as handle:
            rows = list(csv.reader(handle))[1:]
        self.assertGreaterEqual(len(rows), 200)
        growth = INDEX_AFTER / INDEX_BEFORE
        seen = set()
        for row in rows:
            ts_ns = int(row[0])
            index, full, early = row[-3:]
            risen = ts_ns >= RISE_NS
            self.assertAlmostEqual(
                float(index), INDEX_AFTER if risen else INDEX_BEFORE, places=12
            )
            elapsed_s = (ts_ns - START_NS) / 1e9
            for value, window_s, min_s in ((full, 600, 600), (early, 1_800, 60)):
                if elapsed_s < min_s:
                    self.assertEqual(value, "")
                    seen.add((window_s, "warming up"))
                    continue
                # The rise stays in the window for `window_s`.
                in_window = risen and ts_ns < RISE_NS + window_s * 1_000_000_000
                expected = (
                    annualized(growth, min(elapsed_s, window_s)) if in_window else 0.0
                )
                self.assertAlmostEqual(float(value), expected, delta=1e-9 * (1 + expected))
                seen.add((window_s, "risen" if in_window else "flat"))
        for window_s in (600, 1_800):
            for state in ("warming up", "risen", "flat"):
                self.assertIn((window_s, state), seen)

    def test_python_wrapper_serialization_and_validation(self):
        self.assertEqual(FULL_10M.required_instruments, {PT_INSTRUMENT})
        # A minimum equal to the window is the default, and the same Signal.
        self.assertEqual(RealizedApy(INDEX, 600, min_window_s=600.0).id, FULL_10M.id)
        self.assertNotEqual(RealizedApy(INDEX, 600, min_window_s=60).id, FULL_10M.id)
        self.assertNotEqual(RealizedApy(INDEX, 601).id, FULL_10M.id)
        self.assertEqual(FULL_10M.min_window_s, 600.0)
        self.assertIn("window_s=1800, min_window_s=60", EARLY_30M._readable_str())
        self.assertIn(PT_INSTRUMENT, FULL_10M._compact_readable_str())

        spec = sampling_spec("unused.csv").to_dict()
        rebuilt = deserialize_signal_closure(spec["signals"])
        for original in (FULL_10M, EARLY_30M):
            self.assertEqual(rebuilt[original.id], original)

        with self.assertRaisesRegex(TypeError, "input must be a Signal"):
            RealizedApy(PT_INSTRUMENT, 600)  # type: ignore[arg-type]
        for window_s in (0, -1, math.nan, math.inf, 1e12, True, "600"):
            with self.subTest(window_s=window_s), self.assertRaises(ValueError):
                RealizedApy(INDEX, window_s)
        for min_window_s in (0, 601):
            with self.subTest(min_window_s=min_window_s), self.assertRaises(ValueError):
                RealizedApy(INDEX, 600, min_window_s=min_window_s)


if __name__ == "__main__":
    unittest.main()
