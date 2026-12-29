"""Synthetic BULK perpetual futures replay and signal sampling tests."""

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
    AggressorTradeImpulse,
    BookField,
    MarketDataCounter,
    Microprice,
    Midpoint,
    PriceForNotional,
    TradeAttrImpulse,
)
from tests.signal_sampling_fixture import assert_matches_fixture

FIXTURES = Path(__file__).resolve().parent / "fixtures"
START_TS = 1_797_775_200_000_000_000
END_TS = START_TS + 130_000_000_000


def top_signals(instrument: str):
    return [
        BookField(instrument, "bid", "price", 0),
        BookField(instrument, "bid", "quantity", 0),
        BookField(instrument, "ask", "quantity", 0),
        BookField(instrument, "ask", "price", 0),
    ]


def sample(signals, samplers, start_ts: int = START_TS) -> str:
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "samples.csv"
        SignalSampling.run(
            SignalSamplingSpec(
                signals=signals,
                output_signals=signals,
                samplers=samplers,
                start_ts=start_ts,
                end_ts=END_TS,
                output_path=str(path),
                output_format="csv",
            ),
            env={"MARKET_DATA_ROOT": str(FIXTURES / "market_data")},
        )
        return path.read_text()


class BulkSignalSamplingTests(unittest.TestCase):
    def _check_market(self, instrument: str, fixture_name: str) -> None:
        top = top_signals(instrument)
        signals = [
            *top,
            Midpoint(instrument),
            Microprice(instrument, exclude_own_orders=True),
            PriceForNotional(instrument, 1_000.0, metric="bid"),
            PriceForNotional(instrument, 10_000.0, metric="bid"),
            PriceForNotional(instrument, 1_000.0, metric="ask"),
            PriceForNotional(instrument, 10_000.0, metric="ask"),
            TradeAttrImpulse(instrument, "signed_quantity"),
            TradeAttrImpulse(instrument, "price"),
            AggressorTradeImpulse(instrument, "count"),
            MarketDataCounter(instrument, "packets"),
            MarketDataCounter(instrument, "updates"),
        ]
        samplers = [BookSampler(instrument), TradeSampler(instrument)]
        output = sample(signals, samplers)
        # Deterministic replay.
        self.assertEqual(output, sample(signals, samplers))

        header, *rows = csv.reader(output.splitlines())
        self.assertEqual(len(header), 1 + len(samplers) + len(signals))
        self.assertGreaterEqual(len(rows), 200)

        values = [[float(v) for v in row[1 + len(samplers) :]] for row in rows]
        trade_packets = 0
        max_aggressor_count = 0
        for bid, bq, aq, ask, mid, micro, b1k, b10k, a1k, a10k, signed, px, agg_cnt, _, _ in values:
            self.assertLess(bid, ask)
            self.assertGreater(min(bq, aq), 0.0)
            self.assertTrue(math.isclose(mid, (bid + ask) / 2.0, rel_tol=1e-12))
            self.assertTrue(bid < micro < ask)
            self.assertTrue(b10k <= b1k <= bid)
            self.assertTrue(ask <= a1k <= a10k)
            if signed != 0.0:
                trade_packets += 1
                self.assertGreater(px, 0.0)
                max_aggressor_count = max(max_aggressor_count, int(agg_cnt))
        # 22 trade steps (steps 10..220); step 50 has 2 identical fills in one packet.
        self.assertEqual(trade_packets, 22)
        self.assertGreaterEqual(max_aggressor_count, 2)
        assert_matches_fixture(self, output, FIXTURES / fixture_name)

    def test_btcusdcp_book_depth_and_trades(self) -> None:
        self._check_market("BULK.BTCUSDCP", "bulk_btcusdcp_2026-12-20.csv")

    def test_nvdausdcp_book_depth_and_trades(self) -> None:
        self._check_market("BULK.NVDAUSDCP", "bulk_nvdausdcp_2026-12-20.csv")

    def test_identical_fills_and_all_reason_codes_reach_signals_without_moving_book(self) -> None:
        instrument = "BULK.BTCUSDCP"
        top = top_signals(instrument)
        signals = [
            *top,
            TradeAttrImpulse(instrument, "signed_quantity"),
            TradeAttrImpulse(instrument, "price"),
        ]
        samplers = [
            BookSampler(instrument, intra_packet=True),
            TradeSampler(instrument, intra_packet=True),
        ]
        rows = [
            [float(v) for v in row[1 + len(samplers) :]]
            for row in csv.reader(sample(signals, samplers).splitlines()[1:])
        ]
        # 22 trade steps + 1 duplicate fill at step 50 = 23 total trade updates.
        trades = 0
        for (*before, _, _), (*after, signed, _px) in zip(rows, rows[1:]):
            if signed != 0.0:
                trades += 1
                self.assertEqual(after, before)
        self.assertEqual(trades, 23)

    def test_mid_segment_replay_seeds_from_minute_image(self) -> None:
        instrument = "BULK.NVDAUSDCP"
        start_ts = START_TS + 65_000_000_000
        output = sample(top_signals(instrument), [ClockSampler(interval_ms=1000)], start_ts)
        rows = list(csv.DictReader(output.splitlines()))
        self.assertGreaterEqual(len(rows), 40)
        for row in rows:
            self.assertLess(float(row["best_bid_price_0"]), float(row["best_ask_price_0"]))

    def test_hourly_market_stats_count_every_fill_including_identical_duplicates(self) -> None:
        instrument = "BULK.BTCUSDCP"
        start = START_TS + 1_000_000_000
        signals = market_stats_signals(
            instrument=instrument, start_ns=start, sample_interval_ms=60_000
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
                path, instrument=instrument, day=date(2026, 12, 20), hour=14, signals=signals
            )
        self.assertEqual(row.trade_count, 23)
        self.assertGreater(row.base_volume, 0.0)
        self.assertAlmostEqual(row.notional, row.buy_notional + row.sell_notional, places=6)


if __name__ == "__main__":
    unittest.main()
