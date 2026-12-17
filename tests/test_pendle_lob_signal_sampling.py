"""Real Pendle Limit Order Book (PENDLELOB) data on Monad (143): five minutes
recorded live from Pendle's Socket.IO order-book stream on 2026-12-16
(13:33:49 to 13:38:33 UTC) across two markets with different token decimals:
sUSDe 28 Jan 2027 (18 decimals, USDe accounting asset) and USDat 14 Jan 2027
(6 decimals, 21 bid / 6 ask levels on PT, live BBO repricing). Covers paired
PT and YT books, multi-level notional depth walks, insufficient depth,
Microprice, PassiveOFIImpulse, ImpliedApy, TimeToExpiry, and MarketDataCounter."""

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
)
from monte.signals import (
    BookField,
    ImpliedApy,
    MarketDataCounter,
    Microprice,
    Midpoint,
    PassiveOFIImpulse,
    PriceForNotional,
    TimeToExpiry,
)
from tests.signal_sampling_fixture import assert_matches_fixture


FIXTURES = Path(__file__).parent / "fixtures"
STEM = "pendle_lob_monad_susde_usdat_2026-12-16_133351_133833"

SUSDE_PT = "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C"
SUSDE_YT = "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C"
SUSDE_EXPIRY_S = 1_801_094_400

USDAT_PT = "PENDLELOB.143.PT_USDAT_14JAN2027_88C5D8"
USDAT_YT = "PENDLELOB.143.YT_USDAT_14JAN2027_88C5D8"
USDAT_EXPIRY_S = 1_799_884_800

# Positional column indices in the sampled CSV (timestamp + 3 samplers + 25 output signals).
COL_TS = 0
COL_CLOCK_SAMPLER = 3
COL_SUSDE_PT_BID_PX = 4
COL_SUSDE_PT_BID_QTY = 5
COL_SUSDE_PT_ASK_QTY = 6
COL_SUSDE_PT_ASK_PX = 7
COL_SUSDE_PT_MICRO = 8
COL_SUSDE_PT_APY = 9
COL_SUSDE_PT_PKTS = 10
COL_SUSDE_YT_BID_PX = 11
COL_SUSDE_YT_BID_QTY = 12
COL_SUSDE_YT_ASK_QTY = 13
COL_SUSDE_YT_ASK_PX = 14
COL_SUSDE_YT_APY = 15
COL_SUSDE_YT_10K_BID = 16
COL_SUSDE_YT_100K_BID = 17
COL_USDAT_PT_BID_PX = 18
COL_USDAT_PT_BID_QTY = 19
COL_USDAT_PT_ASK_QTY = 20
COL_USDAT_PT_ASK_PX = 21
COL_USDAT_PT_10K_BID = 22
COL_USDAT_PT_100K_BID = 23
COL_USDAT_PT_100K_ASK = 24
COL_USDAT_PT_OFI = 25
COL_USDAT_PT_APY = 26
COL_USDAT_TTE = 27
COL_USDAT_YT_BID_PX = 28
COL_USDAT_YT_ASK_PX = 29
COL_USDAT_YT_APY = 30


def sampling_spec(output_path):
    fields = [
        BookField(SUSDE_PT, "bid", "price", 0),
        BookField(SUSDE_PT, "bid", "quantity", 0),
        BookField(SUSDE_PT, "ask", "quantity", 0),
        BookField(SUSDE_PT, "ask", "price", 0),
        Microprice(SUSDE_PT, exclude_own_orders=True),
        ImpliedApy(Midpoint(SUSDE_PT), expiry_s=SUSDE_EXPIRY_S),
        MarketDataCounter(SUSDE_PT, "packets"),
        BookField(SUSDE_YT, "bid", "price", 0),
        BookField(SUSDE_YT, "bid", "quantity", 0),
        BookField(SUSDE_YT, "ask", "quantity", 0),
        BookField(SUSDE_YT, "ask", "price", 0),
        ImpliedApy(Midpoint(SUSDE_YT), expiry_s=SUSDE_EXPIRY_S, is_yt_price=True),
        PriceForNotional(SUSDE_YT, 10_000, "bid"),
        PriceForNotional(SUSDE_YT, 100_000, "bid"),
        BookField(USDAT_PT, "bid", "price", 0),
        BookField(USDAT_PT, "bid", "quantity", 0),
        BookField(USDAT_PT, "ask", "quantity", 0),
        BookField(USDAT_PT, "ask", "price", 0),
        PriceForNotional(USDAT_PT, 10_000, "bid"),
        PriceForNotional(USDAT_PT, 100_000, "bid"),
        PriceForNotional(USDAT_PT, 100_000, "ask"),
        PassiveOFIImpulse(USDAT_PT),
        ImpliedApy(Midpoint(USDAT_PT), expiry_s=USDAT_EXPIRY_S),
        TimeToExpiry(expiry_s=USDAT_EXPIRY_S),
        BookField(USDAT_YT, "bid", "price", 0),
        BookField(USDAT_YT, "ask", "price", 0),
        ImpliedApy(Midpoint(USDAT_YT), expiry_s=USDAT_EXPIRY_S, is_yt_price=True),
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[
            BookSampler(instrument=SUSDE_PT, bbo_price_only=False),
            BookSampler(instrument=USDAT_PT, bbo_price_only=False),
            ClockSampler(interval_ms=1_000),
        ],
        init_ts="2026-12-16T13:33:40 GMT",
        start_ts="2026-12-16T13:33:51 GMT",
        end_ts="2026-12-16T13:38:33 GMT",
        output_path=str(output_path),
        output_format="csv",
    )


def read_rows():
    with (FIXTURES / f"{STEM}.csv").open() as handle:
        reader = csv.reader(handle)
        header = next(reader)
        return header, list(reader)


class PendleLobSignalSamplingTests(unittest.TestCase):
    def test_01_live_monad_susde_and_usdat_lob_sampling(self):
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

    def test_02_exact_pt_yt_duality_and_implied_apy_parity(self):
        header, rows = read_rows()
        self.assertEqual(len(header), 31)
        self.assertGreaterEqual(len(rows), 250)

        clock_rows = 0
        for row in rows:
            ts = row[COL_TS]
            s_pt_bid = float(row[COL_SUSDE_PT_BID_PX])
            s_pt_ask = float(row[COL_SUSDE_PT_ASK_PX])
            s_yt_bid = float(row[COL_SUSDE_YT_BID_PX])
            s_yt_ask = float(row[COL_SUSDE_YT_ASK_PX])
            s_micro = float(row[COL_SUSDE_PT_MICRO])
            self.assertTrue(0.95 < s_pt_bid < s_micro < s_pt_ask < 1.0, (ts, s_pt_bid, s_micro, s_pt_ask))
            self.assertTrue(0.0 < s_yt_bid < s_yt_ask < 0.05, (ts, s_yt_bid, s_yt_ask))
            self.assertGreater(float(row[COL_SUSDE_PT_BID_QTY]), 0.0)
            self.assertGreater(float(row[COL_SUSDE_PT_ASK_QTY]), 0.0)
            self.assertGreater(float(row[COL_SUSDE_YT_BID_QTY]), 0.0)
            self.assertGreater(float(row[COL_SUSDE_YT_ASK_QTY]), 0.0)

            u_pt_bid = float(row[COL_USDAT_PT_BID_PX])
            u_pt_ask = float(row[COL_USDAT_PT_ASK_PX])
            u_yt_bid = float(row[COL_USDAT_YT_BID_PX])
            u_yt_ask = float(row[COL_USDAT_YT_ASK_PX])
            self.assertTrue(0.95 < u_pt_bid < u_pt_ask < 1.0, (ts, u_pt_bid, u_pt_ask))
            self.assertTrue(0.0 < u_yt_bid < u_yt_ask < 0.05, (ts, u_yt_bid, u_yt_ask))
            self.assertGreater(float(row[COL_USDAT_PT_BID_QTY]), 0.0)
            self.assertGreater(float(row[COL_USDAT_PT_ASK_QTY]), 0.0)

            if row[COL_CLOCK_SAMPLER] == "1":
                clock_rows += 1
                # Both halves of a frame have arrived by the clock sample.
                self.assertEqual(row[COL_SUSDE_PT_BID_QTY], row[COL_SUSDE_YT_ASK_QTY], ts)
                self.assertEqual(row[COL_SUSDE_PT_ASK_QTY], row[COL_SUSDE_YT_BID_QTY], ts)
                self.assertAlmostEqual(s_pt_bid + s_yt_ask, 1.0, places=12, msg=ts)
                self.assertAlmostEqual(s_pt_ask + s_yt_bid, 1.0, places=12, msg=ts)
                self.assertAlmostEqual(
                    float(row[COL_SUSDE_PT_APY]),
                    float(row[COL_SUSDE_YT_APY]),
                    places=10,
                    msg=ts,
                )
                self.assertAlmostEqual(u_pt_bid + u_yt_ask, 1.0, places=12, msg=ts)
                self.assertAlmostEqual(u_pt_ask + u_yt_bid, 1.0, places=12, msg=ts)
                self.assertAlmostEqual(
                    float(row[COL_USDAT_PT_APY]),
                    float(row[COL_USDAT_YT_APY]),
                    places=10,
                    msg=ts,
                )

        self.assertGreaterEqual(clock_rows, 250)

    def test_03_multi_level_depth_walk_and_insufficient_depth(self):
        _, rows = read_rows()
        for row in rows:
            ts = row[COL_TS]
            u_bid = float(row[COL_USDAT_PT_BID_PX])
            u_ask = float(row[COL_USDAT_PT_ASK_PX])
            u_10k_bid = float(row[COL_USDAT_PT_10K_BID])
            u_100k_bid = float(row[COL_USDAT_PT_100K_BID])
            u_100k_ask = float(row[COL_USDAT_PT_100K_ASK])
            # USDat PT has 21 bid levels and 6 ask levels, so $100k walks
            # deeper than $10k and strictly worsens price.
            self.assertLess(u_100k_bid, u_10k_bid, ts)
            self.assertLessEqual(u_10k_bid, u_bid, ts)
            self.assertGreater(u_100k_ask, u_ask, ts)

            # sUSDe YT has >$10k bid depth but <$100k bid depth, so $100k is empty.
            s_yt_bid = float(row[COL_SUSDE_YT_BID_PX])
            self.assertLessEqual(float(row[COL_SUSDE_YT_10K_BID]), s_yt_bid, ts)
            self.assertEqual(row[COL_SUSDE_YT_100K_BID], "", ts)

    def test_04_live_updates_and_packet_counts_advance(self):
        _, rows = read_rows()
        pkt_counts = [int(float(row[COL_SUSDE_PT_PKTS])) for row in rows]
        self.assertEqual(pkt_counts, sorted(pkt_counts))
        self.assertGreater(pkt_counts[0], 0)
        self.assertEqual(pkt_counts[-1], 57)

        susde_ask_qtys = {row[COL_SUSDE_PT_ASK_QTY] for row in rows}
        usdat_bid_pxs = {row[COL_USDAT_PT_BID_PX] for row in rows}
        self.assertGreaterEqual(len(susde_ask_qtys), 2)
        self.assertGreaterEqual(len(usdat_bid_pxs), 2)

        # TimeToExpiry decreases monotonically across the 5-minute window.
        ttes = [float(row[COL_USDAT_TTE]) for row in rows]
        self.assertGreater(ttes[0], ttes[-1])
        self.assertTrue(0.07 < ttes[-1] < 0.09, ttes[-1])


if __name__ == "__main__":
    unittest.main()
