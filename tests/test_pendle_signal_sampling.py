"""Real Pendle V2 sUSDe (28 Jan 2027) AMM pool data on Monad (143): forty-five
minutes from 2026-10-29 21:00 UTC across three UTC-aligned 15-minute windows of
a pendle_recorder backfill of blocks 117,713,642 to 117,722,978 (seeded by the
preceding 20:59 UTC snapshot). The window includes pure PT swaps, a YT
flash-swap, LP mint/burn liquidity changes, and quiet minutes showing
time-to-expiry book drift across both PT and YT books."""

import csv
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
    BlockchainAttr,
    BookField,
    PriceForNotional,
    TradeAttrImpulse,
)
from tests.signal_sampling_fixture import assert_matches_fixture


FIXTURES = Path(__file__).parent / "fixtures"
STEM = "pendle_susde_28jan2027_2026-10-29_210000_214500"
PT_INSTRUMENT = "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C"
YT_INSTRUMENT = "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C"

# Positional column indices in the sampled CSV (timestamp + 5 samplers + 19 output signals).
COL_TS = 0
COL_CLOCK_SAMPLER = 5
COL_PT_BID_PX = 6
COL_PT_BID_QTY = 7
COL_PT_ASK_QTY = 8
COL_PT_ASK_PX = 9
COL_PT_TRD_SQTY = 10
COL_PT_TRD_PX = 11
COL_YT_BID_PX = 12
COL_YT_BID_QTY = 13
COL_YT_ASK_QTY = 14
COL_YT_ASK_PX = 15
COL_YT_TRD_SQTY = 16
COL_YT_TRD_PX = 17
COL_PT_10K_BID = 18
COL_PT_10K_ASK = 19
COL_PT_100K_BID = 20
COL_PT_100K_ASK = 21
COL_YT_1K_BID = 22
COL_YT_1K_ASK = 23
COL_BLOCK = 24


def sampling_spec(output_path):
    fields = [
        BookField(PT_INSTRUMENT, "bid", "price", 0),
        BookField(PT_INSTRUMENT, "bid", "quantity", 0),
        BookField(PT_INSTRUMENT, "ask", "quantity", 0),
        BookField(PT_INSTRUMENT, "ask", "price", 0),
        TradeAttrImpulse(PT_INSTRUMENT, "signed_quantity"),
        TradeAttrImpulse(PT_INSTRUMENT, "price"),
        BookField(YT_INSTRUMENT, "bid", "price", 0),
        BookField(YT_INSTRUMENT, "bid", "quantity", 0),
        BookField(YT_INSTRUMENT, "ask", "quantity", 0),
        BookField(YT_INSTRUMENT, "ask", "price", 0),
        TradeAttrImpulse(YT_INSTRUMENT, "signed_quantity"),
        TradeAttrImpulse(YT_INSTRUMENT, "price"),
        # Multi-level marginal telescoping walks on PT ($10k and $100k USDe)
        # and YT ($1k USDe).
        PriceForNotional(PT_INSTRUMENT, 10_000, "bid"),
        PriceForNotional(PT_INSTRUMENT, 10_000, "ask"),
        PriceForNotional(PT_INSTRUMENT, 100_000, "bid"),
        PriceForNotional(PT_INSTRUMENT, 100_000, "ask"),
        PriceForNotional(YT_INSTRUMENT, 1_000, "bid"),
        PriceForNotional(YT_INSTRUMENT, 1_000, "ask"),
        BlockchainAttr(PT_INSTRUMENT, "BlockNumber"),
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[
            TradeSampler(instrument=PT_INSTRUMENT),
            TradeSampler(instrument=YT_INSTRUMENT),
            BookSampler(instrument=PT_INSTRUMENT, bbo_price_only=True),
            BookSampler(instrument=YT_INSTRUMENT, bbo_price_only=True),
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


class PendleSignalSamplingTests(unittest.TestCase):
    def test_01_susde_pt_and_yt_bbo_and_trades_sampling(self):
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

    def test_02_pt_and_yt_books_satisfy_exact_duality_and_monotonic_depth(self):
        header, rows = read_rows()
        self.assertEqual(len(header), 25)
        self.assertGreaterEqual(len(rows), 200)

        clock_rows = 0
        for row in rows:
            ts = row[COL_TS]
            pt_bid, pt_ask = float(row[COL_PT_BID_PX]), float(row[COL_PT_ASK_PX])
            yt_bid, yt_ask = float(row[COL_YT_BID_PX]), float(row[COL_YT_ASK_PX])
            self.assertTrue(0.95 < pt_bid < pt_ask < 1.0, (ts, pt_bid, pt_ask))
            self.assertTrue(0.0 < yt_bid < yt_ask < 0.05, (ts, yt_bid, yt_ask))
            self.assertGreater(float(row[COL_PT_BID_QTY]), 0.0)
            self.assertGreater(float(row[COL_PT_ASK_QTY]), 0.0)
            self.assertGreater(float(row[COL_YT_BID_QTY]), 0.0)
            self.assertGreater(float(row[COL_YT_ASK_QTY]), 0.0)

            # Multi-level marginal pricing strictly worsens with larger notional.
            p10k_bid, p100k_bid = float(row[COL_PT_10K_BID]), float(row[COL_PT_100K_BID])
            p10k_ask, p100k_ask = float(row[COL_PT_10K_ASK]), float(row[COL_PT_100K_ASK])
            y1k_bid, y1k_ask = float(row[COL_YT_1K_BID]), float(row[COL_YT_1K_ASK])
            self.assertLess(p100k_bid, p10k_bid)
            self.assertLessEqual(p10k_bid, pt_bid)
            self.assertGreater(p100k_ask, p10k_ask)
            self.assertGreaterEqual(p10k_ask, pt_ask)
            self.assertLessEqual(y1k_bid, yt_bid)
            self.assertGreaterEqual(y1k_ask, yt_ask)

            # At every clock tick both PT and YT packets for all timestamps <= ts
            # have landed, so PT/YT duality holds to floating-point precision.
            if row[COL_CLOCK_SAMPLER] == "1":
                clock_rows += 1
                self.assertAlmostEqual(pt_bid + yt_ask, 1.0, places=12, msg=ts)
                self.assertAlmostEqual(pt_ask + yt_bid, 1.0, places=12, msg=ts)

        self.assertGreaterEqual(clock_rows, 200)

    def test_03_pt_and_yt_trades_are_exclusively_attributed(self):
        _, rows = read_rows()
        pt_trades = []
        yt_trades = []
        for row in rows:
            ts = row[COL_TS]
            pt_q = float(row[COL_PT_TRD_SQTY]) if row[COL_PT_TRD_SQTY] else 0.0
            yt_q = float(row[COL_YT_TRD_SQTY]) if row[COL_YT_TRD_SQTY] else 0.0
            # Never double-count the same swap on both PT and YT.
            self.assertFalse(pt_q != 0.0 and yt_q != 0.0, ts)
            if pt_q != 0.0:
                px = float(row[COL_PT_TRD_PX])
                self.assertTrue(0.95 < px < 1.0, (ts, px))
                pt_trades.append((ts, pt_q, px))
            if yt_q != 0.0:
                px = float(row[COL_YT_TRD_PX])
                self.assertTrue(0.001 < px < 0.05, (ts, px))
                yt_trades.append((ts, yt_q, px))

        self.assertGreaterEqual(len(pt_trades), 3)
        self.assertGreaterEqual(len(yt_trades), 1)

    def test_04_quiet_minutes_show_time_to_expiry_pull_to_par(self):
        _, rows = read_rows()
        # Quiet stretch 21:10:00..21:29:00 UTC with no swaps: PT drifts up toward
        # 1.0 and YT drifts down toward 0.0 as time-to-expiry shrinks.
        quiet = [
            row
            for row in rows
            if row[COL_CLOCK_SAMPLER] == "1"
            and 1_793_308_200_000_000_000 <= int(row[COL_TS]) <= 1_793_309_340_000_000_000
        ]
        self.assertGreaterEqual(len(quiet), 100)
        pt_mid_start = 0.5 * (float(quiet[0][COL_PT_BID_PX]) + float(quiet[0][COL_PT_ASK_PX]))
        pt_mid_end = 0.5 * (float(quiet[-1][COL_PT_BID_PX]) + float(quiet[-1][COL_PT_ASK_PX]))
        yt_mid_start = 0.5 * (float(quiet[0][COL_YT_BID_PX]) + float(quiet[0][COL_YT_ASK_PX]))
        yt_mid_end = 0.5 * (float(quiet[-1][COL_YT_BID_PX]) + float(quiet[-1][COL_YT_ASK_PX]))
        self.assertGreater(pt_mid_end, pt_mid_start)
        self.assertLess(yt_mid_end, yt_mid_start)


if __name__ == "__main__":
    unittest.main()
