"""Arcus perpetual futures replay, signal sampling, and hourly market stats on live recordings."""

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
BTC_START = 1_798_421_160_047_665_460
BTC_END = 1_798_421_180_000_000_000
NVDA_START = 1_798_420_440_046_819_924


def sample(signals, samplers, start_ts: int, end_ts: int) -> str:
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


class ArcusSignalSamplingTests(unittest.TestCase):
    def test_crypto_and_equity_book_depth_and_trades(self) -> None:
        # A few seconds of each recording. Trades in one engine event make one row.
        for instrument, fixture_name, start, end, min_trades in (
            (
                "ARCUS.BTCUSDGP",
                "arcus_btcusdgp_2026-12-28.csv",
                BTC_START,
                BTC_START + 4_000_000_000,
                1,
            ),
            (
                "ARCUS.NVDAUSDGP",
                "arcus_nvdausdgp_2026-12-28.csv",
                NVDA_START,
                NVDA_START + 2_000_000_000,
                3,
            ),
        ):
            with self.subTest(instrument=instrument):
                signals = [
                    BookField(instrument, "bid", "price", 0),
                    BookField(instrument, "bid", "quantity", 0),
                    BookField(instrument, "ask", "quantity", 0),
                    BookField(instrument, "ask", "price", 0),
                    Midpoint(instrument),
                    Microprice(instrument, exclude_own_orders=True),
                    PriceForNotional(instrument, 1_000.0, metric="bid"),
                    PriceForNotional(instrument, 50_000.0, metric="bid"),
                    PriceForNotional(instrument, 1_000.0, metric="ask"),
                    PriceForNotional(instrument, 50_000.0, metric="ask"),
                    TradeAttrImpulse(instrument, "signed_quantity"),
                    TradeAttrImpulse(instrument, "price"),
                    MarketDataCounter(instrument, "packets"),
                    MarketDataCounter(instrument, "updates"),
                ]
                samplers = [BookSampler(instrument), TradeSampler(instrument)]
                output = sample(signals, samplers, start, end)
                self.assertEqual(output, sample(signals, samplers, start, end))

                _, *rows = csv.reader(output.splitlines())
                values = [[float(value) for value in row[3:]] for row in rows]
                trades = 0
                for row in values:
                    bid, bid_qty, ask_qty, ask, mid, micro = row[:6]
                    bid_small, bid_large, ask_small, ask_large, signed, price = row[6:12]
                    self.assertLess(bid, ask)
                    self.assertGreater(min(bid_qty, ask_qty), 0.0)
                    self.assertTrue(math.isclose(mid, (bid + ask) / 2, rel_tol=1e-12))
                    self.assertTrue(bid < micro < ask)
                    self.assertTrue(bid_large <= bid_small <= bid)
                    self.assertTrue(ask <= ask_small <= ask_large)
                    if signed != 0.0:
                        trades += 1
                        self.assertLess(abs(price / mid - 1), 0.002)
                self.assertGreaterEqual(trades, min_trades)
                assert_matches_fixture(self, output, FIXTURES / fixture_name, min_rows=200)

    def test_market_stats_and_midstream_clock_replay(self) -> None:
        instrument = "ARCUS.BTCUSDGP"
        start = BTC_START + 1_000_000_000
        signals = market_stats_signals(
            instrument=instrument, start_ns=start, sample_interval_ms=5_000
        )
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "stats.csv"
            spec = market_stats_signal_sampling_spec(
                start_ns=start,
                end_ns=BTC_END,
                warmup_ns=start - BTC_START,
                output_path=path,
                signals=signals,
            )
            SignalSampling.run(spec, env={"MARKET_DATA_ROOT": str(FIXTURES / "market_data")})
            row = hourly_row(
                path, instrument=instrument, day=date(2026, 12, 28), hour=1, signals=signals
            )
        self.assertEqual(row.trade_count, 10)
        self.assertGreater(row.base_volume, 0.0)
        self.assertAlmostEqual(row.notional, row.buy_notional + row.sell_notional)

        # A replay that starts between the recorder's minute images still has a book.
        top = [
            BookField(instrument, "bid", "price", 0),
            BookField(instrument, "ask", "price", 0),
        ]
        output = sample(top, [ClockSampler(interval_ms=1000)], BTC_START + 5_000_000_000, BTC_END)
        clock_rows = list(csv.DictReader(output.splitlines()))
        self.assertGreaterEqual(len(clock_rows), 14)
        for clock_row in clock_rows:
            self.assertLess(
                float(clock_row["best_bid_price_0"]), float(clock_row["best_ask_price_0"])
            )
