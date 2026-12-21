"""Sample `TradeImpactImpulse` on real KURU2 MON/USDC data.

Verifies `signed_power_notional` (concave `power=0.5`) and `impact_bps`
(`power=0.0`, measured against pre-trade midpoint) across trade packets, plus
after-packet reset to `0.0` on non-trade rows.
"""
import csv
import math
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    ClockSampler,
    SignalSampling,
    SignalSamplingSpec,
    TradeSampler,
)
from monte.signals import BookField, Midpoint, TradeAttrImpulse, TradeImpactImpulse
from tests.signal_sampling_fixture import assert_matches_fixture

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures"
STEM = "kuru2_monusdc_trade_impact_2026-10-19_144700_144900"
INSTRUMENT = "KURU2.MONUSDC"


def sampling_spec(output_path):
    fields = [
        BookField(INSTRUMENT, "bid", "price", 0),
        BookField(INSTRUMENT, "bid", "quantity", 0),
        BookField(INSTRUMENT, "ask", "quantity", 0),
        BookField(INSTRUMENT, "ask", "price", 0),
        TradeAttrImpulse(INSTRUMENT, "signed_quantity"),
        TradeAttrImpulse(INSTRUMENT, "price"),
        Midpoint(INSTRUMENT),
        TradeImpactImpulse(INSTRUMENT, metric="signed_power_notional", power=0.5),
        TradeImpactImpulse(INSTRUMENT, metric="impact_bps", power=0.0),
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[
            ClockSampler(interval_ms=500),
            TradeSampler(instrument=INSTRUMENT),
        ],
        start_ts="2026-10-19T14:47:00 GMT",
        end_ts="2026-10-19T14:49:00 GMT",
        output_path=str(output_path),
        output_format="csv",
    )


class TradeImpactImpulseSignalSamplingTests(unittest.TestCase):
    def test_rejects_nonfinite_power(self):
        for power in (math.nan, math.inf, -math.inf):
            with self.subTest(power=power), self.assertRaisesRegex(ValueError, "power"):
                TradeImpactImpulse(INSTRUMENT, power=power)

    def test_trade_impact_impulse_sampling(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            expected = FIXTURES / f"{STEM}.csv"
            assert_matches_fixture(self, output.read_text(), expected)

    def test_trade_impact_impulse_properties(self):
        with (FIXTURES / f"{STEM}.csv").open() as handle:
            rows = list(csv.DictReader(handle))
        self.assertGreaterEqual(len(rows), 200)

        imp_cols = [c for c in rows[0] if c.startswith("TradeImpactImpulse")]
        self.assertEqual(len(imp_cols), 2)
        spn_c, ibps_c = imp_cols[0], imp_cols[1]
        clk_c = next(c for c in rows[0] if c.startswith("ClockSampler"))
        trd_c = next(c for c in rows[0] if c.startswith("TradeSampler"))

        clock_only = [r for r in rows if r[clk_c] == "1" and r[trd_c] == "0"]
        trade_rows = [r for r in rows if r[trd_c] == "1"]
        self.assertTrue(clock_only)
        self.assertTrue(trade_rows)
        # On clock-only rows (after-packet cleanup), both impulses must be 0.0.
        for r in clock_only:
            self.assertEqual(float(r[spn_c]), 0.0)
            self.assertEqual(float(r[ibps_c]), 0.0)
        # On trade rows, at least some impulses are nonzero and finite.
        nonzero_spn = [float(r[spn_c]) for r in trade_rows if float(r[spn_c]) != 0.0]
        self.assertTrue(nonzero_spn)
        self.assertTrue(all(math.isfinite(v) for v in nonzero_spn))


if __name__ == "__main__":
    unittest.main()
