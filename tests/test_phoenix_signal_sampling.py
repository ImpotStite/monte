"""Phoenix Eternal signal sampling tests on recorded live data."""
from __future__ import annotations

import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.market_data.catalog import classify_partition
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
    PriceForNotional,
    TradeAttrImpulse,
)
from tests.signal_sampling_fixture import assert_matches_fixture

REPO = Path(__file__).resolve().parents[1]
MARKET_DATA_ROOT = REPO / "tests" / "fixtures" / "market_data"
FIXTURES_DIR = REPO / "tests" / "fixtures"

# 3-minute live 2026-12-22 recording covering 248 l2Book snapshots and
# 106 real-time aggressor-side trades (42 buys, 64 sells) on PHOENIX.SOLUSDCP.
START_NS = 1797910200263875000
END_NS = 1797910380250690000
CLOCK_INTERVAL_MS = 5_000
CLOCK_INTERVAL_NS = CLOCK_INTERVAL_MS * 1_000_000
SEGMENT_PATH = (
    MARKET_DATA_ROOT
    / "phoenix"
    / "events"
    / "SOLUSDCP"
    / "2026"
    / "12"
    / "22"
    / f"{START_NS}_{END_NS}.avro"
)


def _sample_instrument(
    instrument: str, start_ns: int, end_ns: int, output_path: Path
) -> tuple[str, dict[str, str]]:
    bid_10k = PriceForNotional(instrument, 10_000.0, metric="bid")
    ask_10k = PriceForNotional(instrument, 10_000.0, metric="ask")
    packets = MarketDataCounter(instrument, "packets")
    signals = [
        BookField(instrument, "bid", "price", 0),
        BookField(instrument, "bid", "quantity", 0),
        BookField(instrument, "ask", "quantity", 0),
        BookField(instrument, "ask", "price", 0),
        Microprice(instrument, exclude_own_orders=True),
        bid_10k,
        ask_10k,
        TradeAttrImpulse(instrument, "signed_quantity"),
        TradeAttrImpulse(instrument, "price"),
        packets,
    ]
    samplers = [
        BookSampler(instrument),
        TradeSampler(instrument),
        ClockSampler(interval_ms=CLOCK_INTERVAL_MS),
    ]
    spec = SignalSamplingSpec(
        signals=signals,
        output_signals=signals,
        samplers=samplers,
        start_ts=start_ns,
        end_ts=end_ns,
        output_path=str(output_path),
        output_format="csv",
    )
    SignalSampling.run(
        spec,
        env={"MARKET_DATA_ROOT": str(MARKET_DATA_ROOT)},
    )
    cols = {
        "bid_10k": bid_10k.id,
        "ask_10k": ask_10k.id,
        "packets": packets.id,
    }
    return output_path.read_text(encoding="utf-8"), cols


class PhoenixSignalSamplingTests(unittest.TestCase):

    def test_phoenix_solusdcp_signal_sampling(self) -> None:
        instrument = "PHOENIX.SOLUSDCP"
        with TemporaryDirectory() as tmp:
            out1 = Path(tmp) / "run1.csv"
            out2 = Path(tmp) / "run2.csv"
            csv1, cols = _sample_instrument(instrument, START_NS, END_NS, out1)
            csv2, _ = _sample_instrument(instrument, START_NS, END_NS, out2)

        # Replay must be byte-for-byte deterministic.
        self.assertEqual(csv1, csv2)

        rows = list(csv.DictReader(csv1.splitlines()))
        self.assertGreaterEqual(len(rows), 200, f"{instrument} needs >= 200 rows")

        prev_ts = 0
        prev_packets = 0
        buy_trades = 0
        sell_trades = 0
        zero_trade_rows = 0
        clock_rows = 0
        for row in rows:
            ts = int(row["timestamp"])
            self.assertGreaterEqual(ts, prev_ts)
            prev_ts = ts

            bp = float(row["best_bid_price_0"])
            bq = float(row["best_bid_quantity_0"])
            aq = float(row["best_ask_quantity_0"])
            ap = float(row["best_ask_price_0"])
            bid_10k = float(row[cols["bid_10k"]])
            ask_10k = float(row[cols["ask_10k"]])
            packets = int(float(row[cols["packets"]]))

            self.assertGreater(bp, 0.0)
            self.assertGreater(ap, bp, f"{instrument} crossed/locked at {ts}")
            self.assertGreater(bq, 0.0)
            self.assertGreater(aq, 0.0)
            self.assertLessEqual(bid_10k, bp + 1e-9)
            self.assertGreaterEqual(ask_10k, ap - 1e-9)
            self.assertGreaterEqual(packets, prev_packets)
            prev_packets = packets

            tq = float(row["trade_signed_quantity"])
            if tq > 0.0:
                buy_trades += 1
                self.assertGreater(float(row["trade_price"]), 0.0)
            elif tq < 0.0:
                sell_trades += 1
                self.assertGreater(float(row["trade_price"]), 0.0)
            else:
                zero_trade_rows += 1
                if ts % CLOCK_INTERVAL_NS == 0:
                    clock_rows += 1

        # 92 unique-timestamp trade packets (34 buy, 58 sell; 106 prints total).
        self.assertEqual(buy_trades, 34)
        self.assertEqual(sell_trades, 58)
        # Non-trade book updates (247) and quiet 5s clock ticks (36) reset the impulse to 0.
        self.assertEqual(zero_trade_rows, 283)
        self.assertEqual(clock_rows, 36)
        self.assertEqual(prev_packets, 339)
        assert_matches_fixture(self, csv1, FIXTURES_DIR / "phoenix_solusdcp_2026-12-22.csv")

    def test_phoenix_recording_catalogs_from_segment_header(self) -> None:
        key, stream = classify_partition(
            ("phoenix", "events", "SOLUSDCP"),
            segment_path=SEGMENT_PATH,
        )
        self.assertEqual(key.instrument_id, "PHOENIX.SOLUSDCP")
        self.assertEqual(stream, "events")


if __name__ == "__main__":
    unittest.main()
