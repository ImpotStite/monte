"""Tardis historical backfill signal sampling tests across Binance, Bybit, OKX, and Hyperliquid."""

from __future__ import annotations

import unittest

from monte.signal_sampling import ClockSampler, TradeSampler
from monte.signals import Microprice, Midpoint
from tests.signal_sampling_fixture import assert_matches_fixture, trades_lead
from tests.venue_sampling import FIXTURES_DIR, replay_book, trade_fields

# 2026-12-01 00:00:05Z -> 00:01:00Z (5s after UTC midnight so every venue's
# daily initial snapshot has arrived).
START_NS = 1796083205000000000
END_NS = 1796083260000000000


class TardisSignalSamplingTests(unittest.TestCase):
    def _assert_invariants_and_fixture(
        self, instrument: str, fixture_name: str, feed_settings: dict | None = None
    ) -> None:
        produced, rows = replay_book(
            self,
            instrument,
            START_NS,
            END_NS,
            samplers=[ClockSampler(1000), TradeSampler(instrument)],
            extra_signals=(
                Midpoint(instrument),
                Microprice(instrument, exclude_own_orders=True),
                *trade_fields(instrument),
            ),
            market_data_root=FIXTURES_DIR / "market_data_trds",
            min_rows=50,
            feed_settings=feed_settings,
        )
        mid_col = next(k for k in rows[0] if "mid" in k.lower())
        micro_col = next(k for k in rows[0] if "micro" in k.lower())

        prev_ts = 0
        trade_count = 0
        for row in rows:
            ts = int(row["timestamp"])
            self.assertGreaterEqual(ts, prev_ts)
            prev_ts = ts

            bp = float(row["best_bid_price_0"])
            ap = float(row["best_ask_price_0"])
            mid = float(row[mid_col])
            micro = float(row[micro_col])
            self.assertGreater(mid, bp)
            self.assertLess(mid, ap)
            self.assertGreaterEqual(micro, bp)
            self.assertLessEqual(micro, ap)
            sq = row["trade_signed_quantity"]
            if sq and float(sq) != 0.0:
                trade_count += 1
                self.assertGreater(float(row["trade_price"]), 0.0)

        self.assertGreater(trade_count, 0, f"{instrument} expected at least one trade")
        assert_matches_fixture(self, produced, FIXTURES_DIR / fixture_name)

    def test_tardis_binance_futures_monusdtp(self) -> None:
        self._assert_invariants_and_fixture(
            "BINANCE.MONUSDTP",
            "tardis_binance_monusdtp_signal_sampling.csv",
            trades_lead("BINANCE.MONUSDTP"),
        )

    def test_tardis_bybit_linear_monusdtp(self) -> None:
        self._assert_invariants_and_fixture(
            "BYBIT.MONUSDTP", "tardis_bybit_monusdtp_signal_sampling.csv"
        )

    def test_tardis_okx_swap_monusdtp(self) -> None:
        self._assert_invariants_and_fixture(
            "OKX.MONUSDTP", "tardis_okx_monusdtp_signal_sampling.csv"
        )

    def test_tardis_hyperliquid_perp_monusdcp(self) -> None:
        self._assert_invariants_and_fixture(
            "HYPERLIQUID.MONUSDCP", "tardis_hyperliquid_monusdcp_signal_sampling.csv"
        )


if __name__ == "__main__":
    unittest.main()
