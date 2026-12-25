"""Real WHYPE/USDC Slipstream pool data on Elysium (99901): the fifteen minutes
from 2026-12-12 11:15 UTC, one UTC-aligned window of a slipstream_recorder
backfill of blocks 23,150,537 to 23,158,319 (seeded by the preceding 11:14 UTC
minute snapshot)."""

import csv
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    BookSampler, ClockSampler, SignalSampling, SignalSamplingSpec, TradeSampler,
)
from monte.signals import BookField, PriceForNotional
from tests.signal_sampling_fixture import assert_matches_fixture
from tests.venue_sampling import book_level_fields, trade_fields


FIXTURES = Path(__file__).parent / "fixtures"
STEM = "slipstream_hypeusdc_100_2026-12-12_111500_113000"
INSTRUMENT = "SLIPSTREAM.99901.HYPEUSDC_100"


def sampling_spec(output_path):
    fields = [
        *book_level_fields(INSTRUMENT),
        *trade_fields(INSTRUMENT),
        # Where the touch's curve ranges start (both the pool's price) and
        # where the best ask's ends.
        BookField(INSTRUMENT, "bid", "near_price", 0),
        BookField(INSTRUMENT, "ask", "near_price", 0),
        BookField(INSTRUMENT, "ask", "far_price", 0),
        # What $100 and $1,000 cost to sell and to buy.
        PriceForNotional(INSTRUMENT, 100, "bid"),
        PriceForNotional(INSTRUMENT, 100, "ask"),
        PriceForNotional(INSTRUMENT, 1_000, "bid"),
        PriceForNotional(INSTRUMENT, 1_000, "ask"),
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[
            TradeSampler(instrument=INSTRUMENT),
            BookSampler(instrument=INSTRUMENT, bbo_price_only=True),
            ClockSampler(interval_ms=5_000),
        ],
        start_ts="2026-12-12T11:15:00 GMT",
        end_ts="2026-12-12T11:30:00 GMT",
        output_path=str(output_path),
        output_format="csv",
        # The notional walks have no depth limit.
        feed_settings={INSTRUMENT: {"max_book_depth_bps": 0}},
    )


def read_rows():
    with (FIXTURES / f"{STEM}.csv").open() as handle:
        return list(csv.DictReader(handle))


class SlipstreamSignalSamplingTests(unittest.TestCase):
    def test_hypeusdc_bbo_and_trades_sampling(self):
        with TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                binary_path=os.environ.get("SLIPSTREAM_TEST_SIGNAL_SAMPLING_BINARY"),
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            assert_matches_fixture(self, output.read_text(), FIXTURES / f"{STEM}.csv")

    def test_the_touch_spans_one_or_two_ticks_before_fees(self):
        rows = read_rows()
        self.assertGreaterEqual(len(rows), 200)
        for row in rows:
            bid, ask = float(row["best_bid_price_0"]), float(row["best_ask_price_0"])
            spread_bps = (ask / bid - 1) * 1e4
            self.assertTrue(0.9999 < spread_bps < 2.0002, (row["timestamp"], spread_bps))

    def test_last_trade_average_respects_the_final_pool_price(self):
        # A second can batch opposing swaps, so the previous sample need not
        # show where the final swap started. Its average before the fee cannot
        # be worse than its last marginal price, allowing one raw USDC of
        # rounding. A fee read off the wrong swap would move it by up to 0.5
        # bps, or $0.003.
        rows = read_rows()
        trades = 0
        for row in rows:
            quantity = float(row["trade_signed_quantity"])
            if quantity == 0:
                continue
            trades += 1
            end = float(row["best_bid_near_price_0"])
            price = float(row["trade_price"])
            self.assertLessEqual((price - end) * quantity, 2e-6, row["timestamp"])
            self.assertLess(abs(price / end - 1), 5e-4, row["timestamp"])
        self.assertGreaterEqual(trades, 30)
        signed = [float(row["trade_signed_quantity"]) for row in rows]
        self.assertTrue(any(quantity > 0 for quantity in signed))
        self.assertTrue(any(quantity < 0 for quantity in signed))


class SlipstreamCurveRangeTests(unittest.TestCase):
    def test_both_sides_of_the_touch_start_at_the_pools_price(self):
        for row in read_rows():
            bid_near = float(row["best_bid_near_price_0"])
            ask_near = float(row["best_ask_near_price_0"])
            self.assertAlmostEqual(bid_near / ask_near, 1.0, places=12, msg=row["timestamp"])
            # Inside the touch, and a basis point or less from the far edge.
            self.assertLess(float(row["best_bid_price_0"]), bid_near)
            self.assertLess(ask_near, float(row["best_ask_price_0"]))
            far = float(row["best_ask_far_price_0"])
            self.assertEqual(float(row["best_ask_price_0"]), far)
            self.assertTrue(0 <= far / ask_near - 1 <= 1.0001e-4, row["timestamp"])


if __name__ == "__main__":
    unittest.main()
