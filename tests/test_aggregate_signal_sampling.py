"""Aggregate a window of BINANCE.MONUSDTP into one row, the way an hourly
market stats job would, and check the row against the trades and clock ticks
it summarizes.

Replay warms up from 09:00, a minute before the 09:01-09:05 window, and every
`Aggregate` counts from `start_ns` = 09:01, so the warmup minute's trades and
packets stay out. Rows come from four samplers: every trade, every trade
packet, every 10-second `TimeClock` tick the spread averages sample on, and
the single `EndSampler` row at 09:05 that holds the window's totals.
"""
import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    EndSampler, EOPSignalSampler, SignalSampling, SignalSamplingSpec, TradeSampler,
)
from monte.signals import (
    Aggregate,
    BookField,
    Expression,
    MarketDataCounter,
    TimeClock,
    TradeAttrImpulse,
    TradePacketAccumulatorImpulse,
)
from tests.signal_sampling_fixture import assert_matches_fixture, trades_lead

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures"
STEM = "binance_perp_monusdt_aggregate_2026-06-23_090100_090500"
INSTRUMENT = "BINANCE.MONUSDTP"
WINDOW_START_NS = 1_782_205_260_000_000_000  # 2026-06-23T09:01:00Z
WINDOW_END_NS = 1_782_205_500_000_000_000  # 2026-06-23T09:05:00Z

bid = BookField(INSTRUMENT, "bid", "price", 0)
ask = BookField(INSTRUMENT, "ask", "price", 0)
context = [
    bid,
    BookField(INSTRUMENT, "bid", "quantity", 0),
    BookField(INSTRUMENT, "ask", "quantity", 0),
    ask,
    TradeAttrImpulse(INSTRUMENT, "signed_quantity"),
    TradeAttrImpulse(INSTRUMENT, "price"),
]
clock = TimeClock(10)
midpoint = Expression("(s0+s1)/2", [bid, ask])
spread = Expression("(s1-s0)/((s1+s0)/2)", [bid, ask])
packet = {
    attr: TradePacketAccumulatorImpulse(INSTRUMENT, attr)
    for attr in (
        "count",
        "quantity",
        "notional",
        "buy_notional",
        "sell_notional",
        "min_price",
        "max_price",
    )
}
packets = MarketDataCounter(INSTRUMENT, "packets")
updates = MarketDataCounter(INSTRUMENT, "updates")


def window(input_signal, mode, sample_signal=None):
    return Aggregate(input_signal, mode, sample_signal, start_ns=WINDOW_START_NS)


aggregates = {
    "trade_count": window(packet["count"], "sum"),
    "base_volume": window(packet["quantity"], "sum"),
    "notional": window(packet["notional"], "sum"),
    "buy_notional": window(packet["buy_notional"], "sum"),
    "sell_notional": window(packet["sell_notional"], "sum"),
    "min_trade_price": window(packet["min_price"], "min"),
    "max_trade_price": window(packet["max_price"], "max"),
    "packet_count": window(packets, "delta"),
    "update_count": window(updates, "delta"),
    "avg_bbo_spread": window(spread, "mean", clock),
    "spread_samples": window(spread, "count", clock),
    "start_price": window(midpoint, "first", clock),
}
intra_trades = TradeSampler(INSTRUMENT, intra_packet=True)
trade_packets = TradeSampler(INSTRUMENT)
clock_ticks = EOPSignalSampler(clock, 1, "absolute")
end = EndSampler()


def sampling_spec(output_path):
    signals = [
        *context,
        clock,
        midpoint,
        spread,
        *packet.values(),
        packets,
        updates,
        *aggregates.values(),
    ]
    return SignalSamplingSpec(
        signals=signals,
        output_signals=signals,
        samplers=[intra_trades, trade_packets, clock_ticks, end],
        init_ts="2026-06-23T09:00:00 GMT",
        start_ts="2026-06-23T09:01:00 GMT",
        end_ts="2026-06-23T09:05:00 GMT",
        feed_settings=trades_lead(INSTRUMENT),
        output_path=str(output_path),
        output_format="csv",
    )


def load_rows():
    with (FIXTURES / f"{STEM}.csv").open() as handle:
        return list(csv.DictReader(handle))


class AggregateSignalSamplingTests(unittest.TestCase):
    def test_aggregate_sampling(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            expected = FIXTURES / f"{STEM}.csv"
            assert_matches_fixture(self, output.read_text(), expected)

    def test_end_row_matches_the_trades_and_ticks_it_summarizes(self):
        rows = load_rows()
        self.assertGreaterEqual(len(rows), 200)
        end_rows = [row for row in rows if row[end.id] == "1"]
        self.assertEqual(len(end_rows), 1)
        self.assertIs(end_rows[0], rows[-1])
        final = {name: rows[-1][signal.id] for name, signal in aggregates.items()}
        self.assertEqual(int(rows[-1]["timestamp"]), WINDOW_END_NS)

        trades = [row for row in rows if row[intra_trades.id] == "1"]
        self.assertTrue(all(int(row["timestamp"]) >= WINDOW_START_NS for row in trades))
        signed = [float(row["trade_signed_quantity"]) for row in trades]
        prices = [float(row["trade_price"]) for row in trades]
        notionals = [abs(q) * p for q, p in zip(signed, prices)]
        self.assertGreater(len(trades), 50)
        self.assertEqual(float(final["trade_count"]), len(trades))
        self.assertAlmostEqual(float(final["base_volume"]), sum(map(abs, signed)), places=3)
        self.assertAlmostEqual(float(final["notional"]), sum(notionals), places=3)
        self.assertAlmostEqual(
            float(final["buy_notional"]),
            sum(n for n, q in zip(notionals, signed) if q > 0),
            places=3,
        )
        self.assertAlmostEqual(
            float(final["sell_notional"]),
            sum(n for n, q in zip(notionals, signed) if q < 0),
            places=3,
        )
        self.assertAlmostEqual(
            float(final["buy_notional"]) + float(final["sell_notional"]),
            float(final["notional"]),
            places=3,
        )
        self.assertEqual(float(final["min_trade_price"]), min(prices))
        self.assertEqual(float(final["max_trade_price"]), max(prices))

        # Ticks every 10 s from 09:01:00 through 09:04:50.
        ticks = [row for row in rows if row[clock_ticks.id] == "1"]
        self.assertEqual(len(ticks), 24)
        self.assertEqual(int(ticks[0]["timestamp"]), WINDOW_START_NS)
        tick_spreads = [float(row[spread.id]) for row in ticks if row[spread.id]]
        self.assertEqual(float(final["spread_samples"]), len(tick_spreads))
        self.assertAlmostEqual(
            float(final["avg_bbo_spread"]), sum(tick_spreads) / len(tick_spreads), places=6
        )
        self.assertEqual(final["start_price"], ticks[0][midpoint.id])

        # The window's packets are fewer than replay's, which include the
        # warmup minute and the book seed.
        packets_in_window = float(final["packet_count"])
        self.assertGreater(packets_in_window, len(trades) / 10)
        self.assertLess(packets_in_window, float(rows[-1][packets.id]))
        self.assertGreaterEqual(float(final["update_count"]), packets_in_window)

    def test_window_totals_start_at_zero_and_never_fall(self):
        rows = load_rows()
        for name in ("trade_count", "base_volume", "notional", "packet_count"):
            values = [float(row[aggregates[name].id]) for row in rows]
            self.assertEqual(values, sorted(values), name)
        # An intra-packet row comes before its packet is summed, so at the
        # window's first trade the total is still zero: the warmup minute's
        # trades are not in it.
        first_trade = next(row for row in rows if row[intra_trades.id] == "1")
        self.assertEqual(float(first_trade[aggregates["trade_count"].id]), 0.0)


if __name__ == "__main__":
    unittest.main()
