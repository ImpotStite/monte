"""Travix perpetual market data signal sampling and catalog tests on live-recorded staging data."""

from __future__ import annotations

import unittest

from monte.market_data.catalog import classify_partition
from monte.signal_sampling import BookSampler
from tests.signal_sampling_fixture import assert_matches_fixture
from tests.venue_sampling import FIXTURES_DIR, MARKET_DATA_ROOT, replay_book

BTC_START_NS = 1797029825060922517
BTC_END_NS = 1797029845535211461
MON_START_NS = 1797029825060922517
MON_END_NS = 1797029845533755508


class TravixSignalSamplingTests(unittest.TestCase):
    def _assert_invariants_and_fixture(
        self,
        instrument: str,
        start_ns: int,
        end_ns: int,
        fixture_name: str,
    ) -> None:
        produced, _ = replay_book(
            self, instrument, start_ns, end_ns, samplers=[BookSampler(instrument)], min_rows=6
        )
        assert_matches_fixture(self, produced, FIXTURES_DIR / fixture_name)

    def test_travix_btcusdcp_signal_sampling(self) -> None:
        self._assert_invariants_and_fixture(
            "TRAVIX.BTCUSDCP",
            BTC_START_NS,
            BTC_END_NS,
            "travix_btcusdcp_2026-12-11.csv",
        )

    def test_travix_monusdcp_signal_sampling(self) -> None:
        self._assert_invariants_and_fixture(
            "TRAVIX.MONUSDCP",
            MON_START_NS,
            MON_END_NS,
            "travix_monusdcp_2026-12-11.csv",
        )

    def test_travix_catalog_classify_partition(self) -> None:
        seg = (
            MARKET_DATA_ROOT
            / "travix"
            / "events"
            / "MONUSDCP"
            / "2026"
            / "12"
            / "11"
            / f"{MON_START_NS}_{MON_END_NS}.avro"
        )
        classified = classify_partition(
            ("travix", "events", "MONUSDCP"),
            segment_path=seg,
        )
        self.assertIsNotNone(classified)
        partition, stream = classified
        self.assertEqual(partition.exchange, "TRAVIX")
        self.assertEqual(partition.instrument, "MONUSDCP")
        self.assertEqual(partition.instrument_id, "TRAVIX.MONUSDCP")
        self.assertEqual(stream, "events")


if __name__ == "__main__":
    unittest.main()
