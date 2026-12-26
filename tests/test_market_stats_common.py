from __future__ import annotations

from datetime import date
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.market_stats._common import discover_instruments


class MarketStatsCommonTests(unittest.TestCase):
    def test_discover_instruments_reads_catalog_manifests_for_date(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            dated = root / "COINBASE" / "MONUSD" / "default" / "2026-06-21"
            dated.mkdir(parents=True)
            (dated / "manifest.json").write_text(
                json.dumps({"instrument_id": "COINBASE.MONUSD"}),
                encoding="utf-8",
            )
            other_date = root / "KURU" / "MONUSDC" / "default" / "2026-06-20"
            other_date.mkdir(parents=True)
            (other_date / "manifest.json").write_text(
                json.dumps({"instrument_id": "KURU1.MONUSDC"}),
                encoding="utf-8",
            )

            self.assertEqual(
                discover_instruments(root, date(2026, 6, 21), channel="default"),
                ["COINBASE.MONUSD"],
            )


if __name__ == "__main__":
    unittest.main()
