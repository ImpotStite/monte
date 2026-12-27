"""Based (Atlas) perpetual signal sampling tests on live recorded data."""

from __future__ import annotations

import unittest

from monte.market_data.catalog import classify_partition
from monte.signal_sampling import BookSampler, TradeSampler
from monte.signals import MarketDataCounter, PriceForNotional
from tests.signal_sampling_fixture import assert_matches_fixture
from tests.venue_sampling import FIXTURES_DIR, MARKET_DATA_ROOT, replay_book, trade_fields

PERP_START_NS = 1796889156078372000
PERP_END_NS = 1796889336406787000
PERP_SEGMENT = (
    MARKET_DATA_ROOT
    / "based"
    / "perp"
    / "events"
    / "BTCUSDT"
    / "2026"
    / "12"
    / "10"
    / f"{PERP_START_NS}_{PERP_END_NS}.avro"
)


class BasedSignalSamplingTests(unittest.TestCase):
    def test_based_perp_btcusdtp_signal_sampling(self) -> None:
        instrument = "BASED.BTCUSDTP"
        bid_signal = PriceForNotional(instrument, 10_000.0, metric="bid")
        ask_signal = PriceForNotional(instrument, 10_000.0, metric="ask")
        counter = MarketDataCounter(instrument, "packets")
        produced, rows = replay_book(
            self,
            instrument,
            PERP_START_NS,
            PERP_END_NS,
            samplers=[BookSampler(instrument), TradeSampler(instrument)],
            extra_signals=(bid_signal, ask_signal, *trade_fields(instrument), counter),
            min_rows=200,
            # The notional walks have no depth limit.
            feed_settings={instrument: {"max_book_depth_bps": 0}},
        )

        prev_ts = 0
        prev_packets = 0
        for row in rows:
            ts = int(row["timestamp"])
            self.assertGreaterEqual(ts, prev_ts)
            prev_ts = ts

            bp = float(row["best_bid_price_0"])
            ap = float(row["best_ask_price_0"])
            bid_10k = float(row[bid_signal.id])
            ask_10k = float(row[ask_signal.id])
            packets = int(float(row[counter.id]))

            self.assertLessEqual(bid_10k, bp + 1e-9)
            self.assertGreaterEqual(ask_10k, ap - 1e-9)
            self.assertGreaterEqual(packets, prev_packets)
            prev_packets = packets

        assert_matches_fixture(self, produced, FIXTURES_DIR / "based_perp_btcusdtp_2026-12-10.csv")

    def test_based_recording_catalogs_from_segment_header(self) -> None:
        key, stream = classify_partition(
            ("based", "perp", "events", "BTCUSDT"),
            segment_path=PERP_SEGMENT,
        )
        self.assertEqual(key.instrument_id, "BASED.BTCUSDTP")
        self.assertEqual(stream, "events")


if __name__ == "__main__":
    unittest.main()
