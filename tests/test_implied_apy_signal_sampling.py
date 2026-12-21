"""Signal sampling tests for `TimeToExpiry` and `ImpliedApy` over real Pendle V2
sUSDe (28 Jan 2027) AMM data on Monad (143), 2026-10-29 21:00 to 21:45 UTC.

Verifies:
- Deterministic fixture parity across >= 200 sampled rows with PT/YT market
  context columns.
- Exact `TimeToExpiry` decay in 365-day years and seconds.
- Exact PT vs. YT implied-APY duality (`ImpliedApy(Midpoint(PT)) ==
  ImpliedApy(Midpoint(YT), is_yt_price=True)`).
- Inverse price-to-rate monotonicity across BBO bid/ask and 100k USDe depth
  (`ask_apy < mid_apy < bid_apy < bid_100k_apy`).
- Flat implied APY during the quiet 19-minute stretch despite PT pull-to-par.
- Python config serialization/deserialization round-trip and validation.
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
    TradeSampler,
)
from monte.signals import (
    BookField,
    ImpliedApy,
    Midpoint,
    PriceForNotional,
    TimeToExpiry,
    TradeAttrImpulse,
    deserialize_signal_closure,
)
from tests.signal_sampling_fixture import assert_matches_fixture


FIXTURES = Path(__file__).parent / "fixtures"
STEM = "pendle_implied_apy_susde_28jan2027_2026-10-29_210000_214500"
PT_INSTRUMENT = "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"
YT_INSTRUMENT = "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C"
SUSDE_EXPIRY_S = 1_801_094_400  # 2027-01-28T00:00:00Z
SECONDS_PER_YEAR = 31_536_000.0

# Positional column indices (timestamp + 4 samplers + 17 output signals).
COL_TS = 0
COL_CLOCK_SAMPLER = 4
COL_PT_BID_PX = 5
COL_PT_BID_QTY = 6
COL_PT_ASK_QTY = 7
COL_PT_ASK_PX = 8
COL_PT_TRD_SQTY = 9
COL_PT_TRD_PX = 10
COL_PT_MID = 11
COL_YT_MID = 12
COL_TTE_YEARS = 13
COL_TTE_SECONDS = 14
COL_PT_MID_APY = 15
COL_YT_MID_APY = 16
COL_PT_BID_APY = 17
COL_PT_ASK_APY = 18
COL_PT_100K_BID_APY = 19
COL_PT_100K_ASK_APY = 20
COL_PT_TRD_APY = 21


def sampling_spec(output_path):
    pt_bid = BookField(PT_INSTRUMENT, "bid", "price", 0)
    pt_ask = BookField(PT_INSTRUMENT, "ask", "price", 0)
    pt_trd_px = TradeAttrImpulse(PT_INSTRUMENT, "price")
    pt_mid = Midpoint(PT_INSTRUMENT)
    yt_mid = Midpoint(YT_INSTRUMENT)
    fields = [
        pt_bid,
        BookField(PT_INSTRUMENT, "bid", "quantity", 0),
        BookField(PT_INSTRUMENT, "ask", "quantity", 0),
        pt_ask,
        TradeAttrImpulse(PT_INSTRUMENT, "signed_quantity"),
        pt_trd_px,
        pt_mid,
        yt_mid,
        TimeToExpiry(SUSDE_EXPIRY_S),
        TimeToExpiry(SUSDE_EXPIRY_S, unit="seconds"),
        ImpliedApy(pt_mid, SUSDE_EXPIRY_S),
        ImpliedApy(yt_mid, SUSDE_EXPIRY_S, is_yt_price=True),
        ImpliedApy(pt_bid, SUSDE_EXPIRY_S),
        ImpliedApy(pt_ask, SUSDE_EXPIRY_S),
        ImpliedApy(PriceForNotional(PT_INSTRUMENT, 100_000, "bid"), SUSDE_EXPIRY_S),
        ImpliedApy(PriceForNotional(PT_INSTRUMENT, 100_000, "ask"), SUSDE_EXPIRY_S),
        ImpliedApy(pt_trd_px, SUSDE_EXPIRY_S),
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[
            TradeSampler(instrument=PT_INSTRUMENT),
            TradeSampler(instrument=YT_INSTRUMENT),
            BookSampler(instrument=PT_INSTRUMENT, bbo_price_only=True),
            ClockSampler(interval_ms=10_000),
        ],
        start_ts="2026-10-29T21:00:00 GMT",
        end_ts="2026-10-29T21:45:00 GMT",
        output_path=str(output_path),
        output_format="csv",
    )


def read_rows():
    with (FIXTURES / f"{STEM}.csv").open() as handle:
        reader = csv.reader(handle)
        header = next(reader)
        return header, list(reader)


class ImpliedApySignalSamplingTests(unittest.TestCase):
    def test_01_implied_apy_and_time_to_expiry_sampling_matches_fixture(self):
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

    def test_02_exact_formula_duality_and_rate_monotonicity(self):
        header, rows = read_rows()
        self.assertEqual(len(header), 22)
        self.assertGreaterEqual(len(rows), 200)

        clock_rows = 0
        trade_apy_rows = 0
        for row in rows:
            ts_ns = int(row[COL_TS])
            expected_secs = (SUSDE_EXPIRY_S * 1_000_000_000 - ts_ns) / 1e9
            expected_years = expected_secs / SECONDS_PER_YEAR
            self.assertAlmostEqual(float(row[COL_TTE_SECONDS]), expected_secs, places=6)
            self.assertAlmostEqual(float(row[COL_TTE_YEARS]), expected_years, places=12)

            pt_mid = float(row[COL_PT_MID])
            pt_mid_apy = float(row[COL_PT_MID_APY])
            expected_apy = math.expm1(-math.log(pt_mid) / expected_years)
            self.assertAlmostEqual(pt_mid_apy, expected_apy, places=11)

            # Lower PT price means higher implied APY (ask < mid < bid < 100k bid).
            pt_ask_apy = float(row[COL_PT_ASK_APY])
            pt_bid_apy = float(row[COL_PT_BID_APY])
            pt_100k_ask_apy = float(row[COL_PT_100K_ASK_APY])
            pt_100k_bid_apy = float(row[COL_PT_100K_BID_APY])
            self.assertLess(pt_100k_ask_apy, pt_ask_apy)
            self.assertLess(pt_ask_apy, pt_mid_apy)
            self.assertLess(pt_mid_apy, pt_bid_apy)
            self.assertLess(pt_bid_apy, pt_100k_bid_apy)

            # Trade-impulse ImpliedApy is valid only on PT trade packets and
            # resets cleanly after packet cleanup (empty on non-trade rows).
            trd_sqty = float(row[COL_PT_TRD_SQTY]) if row[COL_PT_TRD_SQTY] else 0.0
            if trd_sqty != 0.0:
                trade_apy_rows += 1
                trd_px = float(row[COL_PT_TRD_PX])
                expected_trd_apy = math.expm1(-math.log(trd_px) / expected_years)
                self.assertAlmostEqual(float(row[COL_PT_TRD_APY]), expected_trd_apy, places=11)
            else:
                self.assertEqual(row[COL_PT_TRD_APY], "")

            # On clock ticks both PT and YT packets have landed -> exact duality.
            if row[COL_CLOCK_SAMPLER] == "1":
                clock_rows += 1
                yt_mid_apy = float(row[COL_YT_MID_APY])
                self.assertAlmostEqual(pt_mid_apy, yt_mid_apy, places=11)

        self.assertGreaterEqual(clock_rows, 200)
        self.assertGreaterEqual(trade_apy_rows, 3)

    def test_03_quiet_stretch_keeps_implied_apy_flat_despite_pull_to_par(self):
        _, rows = read_rows()
        quiet = [
            row
            for row in rows
            if row[COL_CLOCK_SAMPLER] == "1"
            and 1_793_308_200_000_000_000 <= int(row[COL_TS]) <= 1_793_309_340_000_000_000
        ]
        self.assertGreaterEqual(len(quiet), 100)
        # PT price climbs over the 19-minute quiet stretch (pull-to-par),
        # while implied APY remains essentially flat (< 1e-4 drift from grid snapping).
        pt_start = float(quiet[0][COL_PT_MID])
        pt_end = float(quiet[-1][COL_PT_MID])
        apy_start = float(quiet[0][COL_PT_MID_APY])
        apy_end = float(quiet[-1][COL_PT_MID_APY])
        self.assertGreater(pt_end, pt_start)
        self.assertLess(abs(apy_end - apy_start), 1e-4)

    def test_04_python_wrapper_serialization_and_validation(self):
        pt_mid = Midpoint(PT_INSTRUMENT)
        yt_mid = Midpoint(YT_INSTRUMENT)
        tte_yr = TimeToExpiry(SUSDE_EXPIRY_S)
        tte_s = TimeToExpiry(SUSDE_EXPIRY_S, unit="seconds")
        apy_pt = ImpliedApy(pt_mid, SUSDE_EXPIRY_S)
        apy_yt = ImpliedApy(yt_mid, SUSDE_EXPIRY_S, is_yt_price=True)

        self.assertEqual(tte_yr.required_instruments, set())
        self.assertEqual(apy_pt.required_instruments, {PT_INSTRUMENT})
        self.assertEqual(apy_yt.required_instruments, {YT_INSTRUMENT})
        with self.assertRaisesRegex(TypeError, "input must be a Signal"):
            ImpliedApy({"instrument": PT_INSTRUMENT}, SUSDE_EXPIRY_S)  # type: ignore[arg-type]
        self.assertNotEqual(tte_yr.id, tte_s.id)
        self.assertNotEqual(apy_pt.id, apy_yt.id)
        self.assertIn(PT_INSTRUMENT, apy_pt._compact_readable_str())
        self.assertIn("is_yt_price", apy_yt._compact_readable_str())

        spec = SignalSamplingSpec(
            signals=[tte_yr, tte_s, apy_pt, apy_yt],
            output_signals=[tte_yr, tte_s, apy_pt, apy_yt],
            samplers=[ClockSampler(interval_ms=10_000)],
            start_ts="2026-10-29T21:00:00 GMT",
            end_ts="2026-10-29T21:05:00 GMT",
            output_path="unused.csv",
        ).to_dict()
        rebuilt = deserialize_signal_closure(spec["signals"])
        for original in (tte_yr, tte_s, apy_pt, apy_yt):
            self.assertEqual(rebuilt[original.id], original)

        with self.assertRaises(ValueError):
            TimeToExpiry(0)
        with self.assertRaises(ValueError):
            TimeToExpiry(True)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            TimeToExpiry(SUSDE_EXPIRY_S, unit="days")
        with self.assertRaises(ValueError):
            ImpliedApy(pt_mid, SUSDE_EXPIRY_S, is_yt_price="yes")  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
