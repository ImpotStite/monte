"""Real MON/USDC 0.05% Uniswap v4 pool data: the fifteen minutes from
2026-11-29 07:45 UTC, one window of a univ4_recorder backfill of blocks
126,321,505 to 126,393,505."""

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
STEM = "univ4_monusdc_500_2026-11-29_074500_080000"
INSTRUMENT = "UNIV4.143.MONUSDC_500"


def sampling_spec(output_path):
    fields = [
        *book_level_fields(INSTRUMENT),
        *trade_fields(INSTRUMENT),
        # Where the touch's curve ranges start (both the pool's price) and
        # where the best ask's ends.
        BookField(INSTRUMENT, "bid", "near_price", 0),
        BookField(INSTRUMENT, "ask", "near_price", 0),
        BookField(INSTRUMENT, "ask", "far_price", 0),
        # What $100 and $1,000 cost to sell and to buy: a basis point holds
        # about $30 here, so these walk a few levels and a few dozen.
        PriceForNotional(INSTRUMENT, 100, "bid"),
        PriceForNotional(INSTRUMENT, 100, "ask"),
        PriceForNotional(INSTRUMENT, 1_000, "bid"),
        PriceForNotional(INSTRUMENT, 1_000, "ask"),
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[
            # Every swap, and every move of the touch between them, such as
            # a liquidity provider moving a range.
            TradeSampler(instrument=INSTRUMENT),
            BookSampler(instrument=INSTRUMENT, bbo_price_only=True),
            # And the quiet stretches between them.
            ClockSampler(interval_ms=10_000),
        ],
        start_ts="2026-11-29T07:45:00 GMT",
        end_ts="2026-11-29T08:00:00 GMT",
        output_path=str(output_path),
        output_format="csv",
        # The notional walks have no depth limit.
        feed_settings={INSTRUMENT: {"max_book_depth_bps": 0}},
    )


def read_rows():
    with (FIXTURES / f"{STEM}.csv").open() as handle:
        return list(csv.DictReader(handle))


class Univ4SignalSamplingTests(unittest.TestCase):
    def test_monusdc_bbo_and_trades_sampling(self):
        with TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                binary_path=os.environ.get("UNIV4_TEST_SIGNAL_SAMPLING_BINARY"),
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            assert_matches_fixture(self, output.read_text(), FIXTURES / f"{STEM}.csv")

    def test_the_touch_is_the_pool_price_either_side_of_its_fee(self):
        # Best bid and ask sit at the edges of the tick the price is in, net
        # of the 5 bp fee each way: 11 bp apart, or 12 when the price is on
        # a tick's lower edge and that tick shows no bid.
        rows = read_rows()
        self.assertGreaterEqual(len(rows), 200)
        for row in rows:
            bid, ask = float(row["best_bid_price_0"]), float(row["best_ask_price_0"])
            spread_bps = (ask / bid - 1) * 1e4
            self.assertTrue(10.9 < spread_bps < 12.1, (row["timestamp"], spread_bps))

    def test_trades_print_within_the_touch_around_them(self):
        # Each level is priced at its tick's far edge, so a swap inside the
        # touch tick prints up to a basis point inside the touch, never
        # further. Dust swaps are left out: a swap of 0.01 MON moves about
        # 100 raw units of USDC, and that rounding alone moves its price.
        rows = read_rows()
        trades = 0
        for before, row in zip(rows, rows[1:]):
            quantity = float(row["trade_signed_quantity"])
            if abs(quantity) < 1:
                continue
            trades += 1
            low = min(float(before["best_bid_price_0"]), float(row["best_bid_price_0"]))
            high = max(float(before["best_ask_price_0"]), float(row["best_ask_price_0"]))
            price = float(row["trade_price"])
            self.assertTrue(low <= price <= high, (row["timestamp"], price, low, high))
        self.assertGreater(trades, 100)
        signed = [float(row["trade_signed_quantity"]) for row in rows]
        self.assertTrue(any(quantity > 0 for quantity in signed))
        self.assertTrue(any(quantity < 0 for quantity in signed))

class Univ4CurveRangeTests(unittest.TestCase):
    def test_both_sides_of_the_touch_start_at_the_pools_price(self):
        for row in read_rows():
            bid_near = float(row["best_bid_near_price_0"])
            ask_near = float(row["best_ask_near_price_0"])
            self.assertAlmostEqual(bid_near / ask_near, 1.0, places=12, msg=row["timestamp"])
            # Inside the touch, and a basis point or less from the far edge.
            self.assertLess(float(row["best_bid_price_0"]), bid_near)
            self.assertLess(ask_near, float(row["best_ask_price_0"]))
            far = float(row["best_ask_far_price_0"])
            self.assertTrue(0 <= far / ask_near - 1 <= 1.0001e-4, row["timestamp"])


if __name__ == "__main__":
    unittest.main()
