"""Synthetic Bullet perpetual futures replay, signal sampling, and hourly market stats."""

import csv
from datetime import date
import math
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.market_stats.hourly_market_stats import (
    hourly_row,
    market_stats_signal_sampling_spec,
    market_stats_signals,
)
from monte.signal_sampling import (
    BookSampler,
    ClockSampler,
    SignalSampling,
    SignalSamplingSpec,
    TradeSampler,
)
from monte.signals import (
    BookField,
    MarketDataCounter,
    Microprice,
    Midpoint,
    PriceForNotional,
    TradeAttrImpulse,
)
from tests.signal_sampling_fixture import assert_matches_fixture

FIXTURES = Path(__file__).resolve().parent / "fixtures"
START_TS = 1_797_768_000_000_000_000
END_TS = 1_797_768_022_100_000_000
MARKETS = [
    ("BULLET.BTCUSDCP", "bullet_btcusdcp_2026-12-20.csv", 1_000.0, 50_000.0),
    ("BULLET.SOLUSDCP", "bullet_solusdcp_2026-12-20.csv", 1_000.0, 20_000.0),
]


def sample(signals, samplers, start_ts: int = START_TS, end_ts: int = END_TS) -> str:
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "samples.csv"
        SignalSampling.run(
            SignalSamplingSpec(
                signals=signals,
                output_signals=signals,
                samplers=samplers,
                start_ts=start_ts,
                end_ts=end_ts,
                output_path=str(path),
                output_format="csv",
            ),
            env={"MARKET_DATA_ROOT": str(FIXTURES / "market_data")},
        )
        return path.read_text()


class BulletSignalSamplingTests(unittest.TestCase):
    def test_btcusdcp_and_solusdcp_book_depth_and_trades(self) -> None:
        for instrument, fixture_name, small_notional, large_notional in MARKETS:
            with self.subTest(instrument=instrument):
                top = [
                    BookField(instrument, "bid", "price", 0),
                    BookField(instrument, "bid", "quantity", 0),
                    BookField(instrument, "ask", "quantity", 0),
                    BookField(instrument, "ask", "price", 0),
                ]
                signals = [
                    *top,
                    Midpoint(instrument),
                    Microprice(instrument, exclude_own_orders=True),
                    PriceForNotional(instrument, small_notional, metric="bid"),
                    PriceForNotional(instrument, large_notional, metric="bid"),
                    PriceForNotional(instrument, small_notional, metric="ask"),
                    PriceForNotional(instrument, large_notional, metric="ask"),
                    TradeAttrImpulse(instrument, "signed_quantity"),
                    TradeAttrImpulse(instrument, "price"),
                    MarketDataCounter(instrument, "packets"),
                    MarketDataCounter(instrument, "updates"),
                ]
                samplers = [BookSampler(instrument), TradeSampler(instrument)]
                output = sample(signals, samplers)
                self.assertEqual(output, sample(signals, samplers))

                header, *rows = csv.reader(output.splitlines())
                self.assertEqual(len(header), 1 + len(samplers) + len(signals))
                self.assertGreaterEqual(len(rows), 200)

                values = [
                    [float(value) for value in row[1 + len(samplers) :]] for row in rows
                ]
                trade_count = 0
                for (
                    bid,
                    bid_qty,
                    ask_qty,
                    ask,
                    mid,
                    micro,
                    bid_small,
                    bid_large,
                    ask_small,
                    ask_large,
                    signed,
                    trade_px,
                    _,
                    _,
                ) in values:
                    self.assertLess(bid, ask)
                    self.assertGreater(min(bid_qty, ask_qty), 0.0)
                    self.assertTrue(math.isclose(mid, (bid + ask) / 2, rel_tol=1e-12))
                    self.assertTrue(bid < micro < ask)
                    self.assertTrue(bid_large <= bid_small <= bid)
                    self.assertTrue(ask <= ask_small <= ask_large)
                    if signed != 0.0:
                        trade_count += 1
                        self.assertGreater(trade_px, 0.0)

                # 239 archived rows with two same-side trades sharing one socket read -> 238 packets.
                self.assertEqual(values[-1][-2:], [238.0, 239.0])
                self.assertEqual(len(rows), 238)
                self.assertEqual(trade_count, 18)
                assert_matches_fixture(
                    self, output, FIXTURES / fixture_name, min_rows=200
                )

    def test_leading_trade_and_top_100_eviction(self) -> None:
        instrument = "BULLET.BTCUSDCP"
        bid_px = BookField(instrument, "bid", "price", 0)
        bid_qty = BookField(instrument, "bid", "quantity", 0)
        ask_qty = BookField(instrument, "ask", "quantity", 0)
        ask_px = BookField(instrument, "ask", "price", 0)
        signed_qty = TradeAttrImpulse(instrument, "signed_quantity")
        trade_px = TradeAttrImpulse(instrument, "price")
        signals = [bid_px, bid_qty, ask_qty, ask_px, signed_qty, trade_px]
        samplers = [
            BookSampler(instrument, intra_packet=True),
            TradeSampler(instrument, intra_packet=True),
        ]
        rows = list(csv.reader(sample(signals, samplers).splitlines()))[1:]
        by_ts = {int(r[0]): [float(v) for v in r[3:]] for r in rows}

        # At step 12 (t = START_TS + 1.15s), a sell trade arrives 50 ms before
        # the 100 ms L2Update (t = START_TS + 1.20s). Because Bullet has
        # trades_lead_the_book=True, the Engine cleans the best bid at 1.15s
        # and the 1.20s L2Update confirms that same reduced quantity.
        prev_book = by_ts[START_TS + 1_100_000_000]
        trade_row = by_ts[START_TS + 1_150_000_000]
        book_row = by_ts[START_TS + 1_200_000_000]
        self.assertLess(trade_row[4], 0.0)
        self.assertLess(trade_row[1], prev_book[1])
        self.assertAlmostEqual(book_row[1], trade_row[1], places=8)

        # At step 40 (t = START_TS + 4.0s), a new best bid enters inside the spread
        # while the 100th bid level is evicted with size == 0.0.
        before_evict = by_ts[START_TS + 3_900_000_000]
        at_evict = by_ts[START_TS + 4_000_000_000]
        self.assertGreater(at_evict[0], before_evict[0])

    def test_market_stats_and_midstream_clock_replay(self) -> None:
        instrument = "BULLET.BTCUSDCP"
        start = START_TS + 1_000_000_000
        signals = market_stats_signals(
            instrument=instrument, start_ns=start, sample_interval_ms=5_000
        )
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "stats.csv"
            spec = market_stats_signal_sampling_spec(
                start_ns=start,
                end_ns=END_TS,
                warmup_ns=start - START_TS,
                output_path=path,
                signals=signals,
            )
            SignalSampling.run(spec, env={"MARKET_DATA_ROOT": str(FIXTURES / "market_data")})
            row = hourly_row(
                path, instrument=instrument, day=date(2026, 12, 20), hour=12, signals=signals
            )
        # 18 trade steps + 1 extra same-side trade on step 48 = 19 prints.
        self.assertEqual(row.trade_count, 19)
        self.assertGreater(row.base_volume, 0.0)
        self.assertAlmostEqual(row.notional, row.buy_notional + row.sell_notional)

        # Mid-stream replay starting after the initial snapshot seeds cleanly.
        mid_start = START_TS + 5_050_000_000
        top = [
            BookField(instrument, "bid", "price", 0),
            BookField(instrument, "ask", "price", 0),
        ]
        clock_rows = list(
            csv.DictReader(sample(top, [ClockSampler(interval_ms=1000)], mid_start).splitlines())
        )
        self.assertGreaterEqual(len(clock_rows), 15)
        for clock_row in clock_rows:
            self.assertLess(
                float(clock_row["best_bid_price_0"]),
                float(clock_row["best_ask_price_0"]),
            )


if __name__ == "__main__":
    unittest.main()
