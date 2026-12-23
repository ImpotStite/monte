"""Replay Aster BTCUSDTP snapshot seeding, minute images, incremental L2 updates, and per-fill trades."""

import csv
import math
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
    MarketDataCounter,
    Microprice,
    Midpoint,
    PriceForNotional,
    TradeAttrImpulse,
)
from tests.signal_sampling_fixture import assert_matches_fixture

INSTRUMENT = "ASTER.BTCUSDTP"
START_TS = 1797998084677767613
END_TS = 1797998118715134356


class AsterSignalSamplingTests(unittest.TestCase):
    def test_btcusdtp_book_trades_and_depth(self):
        fixtures = Path(__file__).parent / "fixtures"
        bp_sig = BookField(INSTRUMENT, "bid", "price", 0)
        bq_sig = BookField(INSTRUMENT, "bid", "quantity", 0)
        aq_sig = BookField(INSTRUMENT, "ask", "quantity", 0)
        ap_sig = BookField(INSTRUMENT, "ask", "price", 0)
        mid_sig = Midpoint(INSTRUMENT)
        micro_sig = Microprice(INSTRUMENT, exclude_own_orders=True)
        bid_10k_sig = PriceForNotional(INSTRUMENT, 10_000.0, metric="bid")
        bid_100k_sig = PriceForNotional(INSTRUMENT, 100_000.0, metric="bid")
        ask_10k_sig = PriceForNotional(INSTRUMENT, 10_000.0, metric="ask")
        ask_100k_sig = PriceForNotional(INSTRUMENT, 100_000.0, metric="ask")
        trade_qty_sig = TradeAttrImpulse(INSTRUMENT, "signed_quantity")
        trade_px_sig = TradeAttrImpulse(INSTRUMENT, "price")
        pkts_sig = MarketDataCounter(INSTRUMENT, "packets")
        upds_sig = MarketDataCounter(INSTRUMENT, "updates")
        signals = [
            bp_sig,
            bq_sig,
            aq_sig,
            ap_sig,
            mid_sig,
            micro_sig,
            bid_10k_sig,
            bid_100k_sig,
            ask_10k_sig,
            ask_100k_sig,
            trade_qty_sig,
            trade_px_sig,
            pkts_sig,
            upds_sig,
        ]
        with TemporaryDirectory() as tmp:
            def replay(filename: str) -> str:
                path = Path(tmp) / filename
                spec = SignalSamplingSpec(
                    signals=signals,
                    output_signals=signals,
                    samplers=[BookSampler(INSTRUMENT), TradeSampler(INSTRUMENT)],
                    start_ts=START_TS,
                    end_ts=END_TS,
                    output_path=str(path),
                    output_format="csv",
                )
                SignalSampling.run(
                    spec,
                    env={"MARKET_DATA_ROOT": str(fixtures / "market_data")},
                )
                return path.read_text()

            output = replay("first.csv")
            self.assertEqual(output, replay("second.csv"))

        rows = list(csv.reader(output.splitlines()))
        header, data_rows = rows[0], rows[1:]
        self.assertGreaterEqual(len(data_rows), 200)
        # Columns: timestamp, BookSampler, TradeSampler, <14 signals>
        self.assertEqual(len(header), 3 + len(signals))
        trades = []
        for row in data_rows:
            bp = float(row[3])
            bq = float(row[4])
            aq = float(row[5])
            ap = float(row[6])
            mid = float(row[7])
            self.assertLess(bp, ap)
            self.assertGreater(bq, 0.0)
            self.assertGreater(aq, 0.0)
            self.assertTrue(math.isclose(mid, (bp + ap) / 2.0, rel_tol=1e-12, abs_tol=1e-9))

            bid_10k = float(row[9])
            bid_100k = float(row[10])
            ask_10k = float(row[11])
            ask_100k = float(row[12])
            self.assertLessEqual(bid_100k, bid_10k + 1e-12)
            self.assertGreaterEqual(ask_100k, ask_10k - 1e-12)

            signed_qty = float(row[13])
            if signed_qty:
                trades.append(signed_qty)
                self.assertGreater(float(row[14]), 0.0)

        self.assertLess(min(trades), 0.0)
        self.assertGreater(max(trades), 0.0)
        self.assertEqual(int(float(data_rows[-1][15])), len(data_rows))
        assert_matches_fixture(self, output, fixtures / "aster_btcusdtp_2026-12-23.csv")

    def test_btcusdtp_mid_stream_lookback_seeding(self):
        fixtures = Path(__file__).parent / "fixtures"
        signals = [
            BookField(INSTRUMENT, "bid", "price", 0),
            BookField(INSTRUMENT, "ask", "price", 0),
        ]
        # Start 5 seconds after the initial snapshot to verify newest_snapshot_ns lookback seeding.
        mid_start = START_TS + 5_000_000_000
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "mid.csv"
            SignalSampling.run(
                SignalSamplingSpec(
                    signals=signals,
                    output_signals=signals,
                    samplers=[BookSampler(INSTRUMENT)],
                    start_ts=mid_start,
                    end_ts=END_TS,
                    output_path=str(path),
                    output_format="csv",
                ),
                env={"MARKET_DATA_ROOT": str(fixtures / "market_data")},
            )
            rows = list(csv.DictReader(path.read_text().splitlines()))
            self.assertGreater(len(rows), 100)
            self.assertGreaterEqual(int(rows[0]["timestamp"]), mid_start)
            for row in rows:
                self.assertLess(float(row["best_bid_price_0"]), float(row["best_ask_price_0"]))

    def test_btcusdtp_clock_and_intra_packet_samplers(self):
        fixtures = Path(__file__).parent / "fixtures"
        signals = [
            BookField(INSTRUMENT, "bid", "price", 0),
            BookField(INSTRUMENT, "ask", "price", 0),
            MarketDataCounter(INSTRUMENT, "packets"),
            MarketDataCounter(INSTRUMENT, "updates"),
        ]
        with TemporaryDirectory() as tmp:
            clock_path = Path(tmp) / "clock.csv"
            SignalSampling.run(
                SignalSamplingSpec(
                    signals=signals,
                    output_signals=signals,
                    samplers=[ClockSampler(interval_ms=1000)],
                    start_ts=START_TS,
                    end_ts=END_TS,
                    output_path=str(clock_path),
                    output_format="csv",
                ),
                env={"MARKET_DATA_ROOT": str(fixtures / "market_data")},
            )
            clock_rows = list(csv.DictReader(clock_path.read_text().splitlines()))
            self.assertGreaterEqual(len(clock_rows), 20)
            for row in clock_rows:
                self.assertLess(float(row["best_bid_price_0"]), float(row["best_ask_price_0"]))

            intra_path = Path(tmp) / "intra.csv"
            SignalSampling.run(
                SignalSamplingSpec(
                    signals=signals,
                    output_signals=signals,
                    samplers=[BookSampler(INSTRUMENT, intra_packet=True)],
                    start_ts=START_TS,
                    end_ts=END_TS,
                    output_path=str(intra_path),
                    output_format="csv",
                ),
                env={"MARKET_DATA_ROOT": str(fixtures / "market_data")},
            )
            intra_rows = list(csv.DictReader(intra_path.read_text().splitlines()))
            self.assertGreaterEqual(len(intra_rows), 200)
            for row in intra_rows:
                self.assertLess(float(row["best_bid_price_0"]), float(row["best_ask_price_0"]))


if __name__ == "__main__":
    unittest.main()
