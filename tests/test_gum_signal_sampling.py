"""Live Gum Perps images and trades replay together, and only images move the book."""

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
INSTRUMENT = "GUM.ZECUSDCP"
# The recorded segment's own bounds.
START_TS = 1798056307253879000
END_TS = 1798056377258239000

# Counted from the Avro rows. Five socket reads carried two messages each.
PACKETS = 703
UPDATES = 708
# Every fill as recorded, negative for a sell. Fills listed together shared a
# transaction and arrived in one packet.
FILLS = [
    [(0.007, 721.43)],
    [(-0.013, 722.15)],
    [(-0.01, 721.8)],
    [(-0.013, 721.41)],
    [(-0.007, 722.06)],
    [(-0.01, 721.8)],
    [(-0.008, 721.53), (-0.01, 721.51)],
    [(-0.01, 721.33)],
    [(0.008, 721.12), (0.002, 721.13)],
    [(0.008, 721.21)],
    [(0.007, 721.39)],
]

TOP = [
    BookField(INSTRUMENT, "bid", "price", 0),
    BookField(INSTRUMENT, "bid", "quantity", 0),
    BookField(INSTRUMENT, "ask", "quantity", 0),
    BookField(INSTRUMENT, "ask", "price", 0),
]


def sample(signals, samplers, start_ts: int = START_TS) -> str:
    """The CSV that sampling `signals` over the recording writes."""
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


class GumSignalSamplingTests(unittest.TestCase):
    def test_zecusdcp_book_depth_and_trades(self) -> None:
        signals = [
            *TOP,
            Midpoint(INSTRUMENT),
            Microprice(INSTRUMENT, exclude_own_orders=True),
            PriceForNotional(INSTRUMENT, 1_000.0, metric="bid"),
            PriceForNotional(INSTRUMENT, 10_000.0, metric="bid"),
            PriceForNotional(INSTRUMENT, 1_000.0, metric="ask"),
            PriceForNotional(INSTRUMENT, 10_000.0, metric="ask"),
            TradeAttrImpulse(INSTRUMENT, "signed_quantity"),
            TradeAttrImpulse(INSTRUMENT, "price"),
            MarketDataCounter(INSTRUMENT, "packets"),
            MarketDataCounter(INSTRUMENT, "updates"),
        ]
        samplers = [BookSampler(INSTRUMENT), TradeSampler(INSTRUMENT)]
        output = sample(signals, samplers)
        self.assertEqual(output, sample(signals, samplers))

        header, *rows = csv.reader(output.splitlines())
        # The timestamp and one column per sampler come first.
        self.assertEqual(len(header), 1 + len(samplers) + len(signals))
        values = [[float(value) for value in row[1 + len(samplers) :]] for row in rows]
        traded = []
        for bid, bid_quantity, ask_quantity, ask, mid, micro, *depth, signed, price, _, _ in values:
            self.assertLess(bid, ask)
            self.assertGreater(min(bid_quantity, ask_quantity), 0.0)
            self.assertTrue(math.isclose(mid, (bid + ask) / 2, rel_tol=1e-12))
            self.assertTrue(bid < micro < ask)
            bid_1k, bid_10k, ask_1k, ask_10k = depth
            self.assertTrue(bid_10k <= bid_1k <= bid)
            self.assertTrue(ask <= ask_1k <= ask_10k)
            if signed:
                traded.append((signed, price))
        # One row per packet.
        self.assertEqual(values[-1][-2:], [PACKETS, UPDATES])
        self.assertEqual(len(rows), PACKETS)
        # `TradeAttrImpulse` reports the last fill of a packet.
        self.assertEqual(traded, [fills[-1] for fills in FILLS])
        assert_matches_fixture(self, output, FIXTURES / "gum_zecusdcp_2026-12-23.csv")

    def test_a_fill_never_moves_the_book(self) -> None:
        signals = [
            *TOP,
            TradeAttrImpulse(INSTRUMENT, "signed_quantity"),
            TradeAttrImpulse(INSTRUMENT, "price"),
        ]
        samplers = [
            BookSampler(INSTRUMENT, intra_packet=True),
            TradeSampler(INSTRUMENT, intra_packet=True),
        ]
        rows = [
            [float(value) for value in row[1 + len(samplers) :]]
            for row in csv.reader(sample(signals, samplers).splitlines()[1:])
        ]
        self.assertEqual(len(rows), UPDATES)
        traded = []
        for (*before, _, _), (*after, signed, price) in zip(rows, rows[1:]):
            if signed:
                traded.append((signed, price))
                # The image that shows the fill has already arrived.
                self.assertEqual(after, before)
        self.assertEqual(traded, [fill for fills in FILLS for fill in fills])

    def test_aggressor_counts_intra_packet_and_across_transactions(self) -> None:
        # The second through fourth fills are unrelated sells in the same
        # chain second. Fills 7–8 and 10–11 each share a transaction.
        count = AggressorTradeImpulse(INSTRUMENT, "count")
        output = sample([count], [TradeSampler(INSTRUMENT, intra_packet=True)])
        counts = [int(float(row[count.id])) for row in csv.DictReader(output.splitlines())]
        self.assertEqual(counts, [1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 2, 1, 1])

    def test_market_stats_count_every_fill_after_warmup(self) -> None:
        # Warm up the book until 20:05:08 UTC, before the first trade.
        start = 1_798_056_308_000_000_000
        signals = market_stats_signals(
            instrument=INSTRUMENT, start_ns=start, sample_interval_ms=60_000
        )
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "stats.csv"
            spec = market_stats_signal_sampling_spec(
                start_ns=start, end_ns=END_TS, warmup_ns=start - START_TS,
                output_path=path, signals=signals,
            )
            SignalSampling.run(spec, env={"MARKET_DATA_ROOT": str(FIXTURES / "market_data")})
            row = hourly_row(
                path, instrument=INSTRUMENT, day=date(2026, 12, 23), hour=20, signals=signals
            )
        fills = [fill for packet in FILLS for fill in packet]
        self.assertEqual(row.trade_count, len(fills))
        self.assertAlmostEqual(row.base_volume, sum(abs(q) for q, _ in fills))
        self.assertAlmostEqual(row.buy_notional, sum(q * p for q, p in fills if q > 0))
        self.assertAlmostEqual(row.sell_notional, sum(-q * p for q, p in fills if q < 0))
        self.assertAlmostEqual(row.notional, row.buy_notional + row.sell_notional)
        self.assertEqual(row.min_trade_price, min(p for _, p in fills))
        self.assertEqual(row.max_trade_price, max(p for _, p in fills))

    def test_replay_can_start_between_images(self) -> None:
        start_ts = START_TS + 5_050_000_000
        output = sample(TOP, [ClockSampler(interval_ms=1000)], start_ts)
        rows = list(csv.DictReader(output.splitlines()))
        self.assertGreaterEqual(len(rows), 60)
        self.assertLess(int(rows[0]["timestamp"]) - start_ts, 1_000_000_000)
        for row in rows:
            self.assertLess(float(row["best_bid_price_0"]), float(row["best_ask_price_0"]))


if __name__ == "__main__":
    unittest.main()
