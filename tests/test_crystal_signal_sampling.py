"""Real MON/USDC data from the ten minutes ending 2026-09-20 06:22:50 UTC."""

import csv
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    BookSampler, SignalSampling, ClockSampler, SignalSamplingSpec, TradeSampler,
)
from tests.signal_sampling_fixture import assert_matches_fixture
from tests.venue_sampling import book_level_fields, trade_fields


FIXTURES = Path(__file__).parent / "fixtures"
STEM = "crystal_monusdc_2026-09-20_061250_062250"
INSTRUMENT = "CRYSTAL.MONUSDC"  # WMON/USDC uses the configured canonical symbol.


def sampling_spec(output_path):
    fields = [
        *book_level_fields(INSTRUMENT),
        *trade_fields(INSTRUMENT),
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[
            ClockSampler(interval_ms=1000),
            BookSampler(instrument=INSTRUMENT, bbo_price_only=True),
            BookSampler(instrument=INSTRUMENT, bbo_quantity_only=True),
            TradeSampler(instrument=INSTRUMENT),
        ],
        start_ts="2026-09-20T06:12:50 GMT",
        end_ts="2026-09-20T06:22:50 GMT",
        output_path=str(output_path),
        output_format="csv",
    )


class CrystalSignalSamplingTests(unittest.TestCase):
    def test_monusdc_bbo_and_trades_sampling(self):
        with TemporaryDirectory() as tmpdir:
            output = Path(tmpdir) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                binary_path=os.environ.get("CRYSTAL_TEST_SIGNAL_SAMPLING_BINARY"),
                env={
                    "MARKET_DATA_ROOT": FIXTURES / "market_data",
                },
            )
            assert_matches_fixture(self, output.read_text(), (FIXTURES / f"{STEM}.csv"))

    def test_expected_book_changes(self):
        with (FIXTURES / f"{STEM}.csv").open() as handle:
            rows = list(csv.DictReader(handle))
        self.assertEqual(len(rows), 601)
        states = []
        for row in rows:
            state = tuple(row[name] for name in (
                "best_bid_price_0", "best_bid_quantity_0",
                "best_ask_quantity_0", "best_ask_price_0",
            ))
            if not states or state != states[-1][1]:
                states.append((row["timestamp"], state))
        self.assertEqual(states, [
            ("1789884771000000000", ("0.024", "208.333333333333", "", "")),
            ("1789884908000000000", ("0.024", "208.333333333333", "250", "0.03")),
            ("1789885224000000000", ("0.02", "250", "250", "0.03")),
        ])
        trades = [row for row in rows if float(row["trade_signed_quantity"]) != 0]
        # One maker Fill; the aggregate taker Trade log is not replayed as well.
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0]["timestamp"], "1789885224000000000")
        # The Fill fully consumes the 5 USDC bid at the maker price.
        self.assertEqual(trades[0]["trade_signed_quantity"], "-208.333333333333")
        self.assertEqual(trades[0]["trade_price"], "0.024")
        for row in rows:
            if row not in trades:
                self.assertEqual(row["trade_price"], "0")


    def test_sampling_window_and_trade_evidence(self):
        manifest = json.loads((FIXTURES / f"{STEM}.json").read_text())
        self.assertEqual(manifest["start_utc"], "2026-09-20T06:12:50Z")
        self.assertEqual(manifest["end_utc"], "2026-09-20T06:22:50Z")
        self.assertEqual(manifest["blocks"], manifest["end_block"] - manifest["start_block"] + 1)
        archive = Path(__file__).parents[1] / manifest["archive_root"]
        self.assertTrue(any((archive / "snapshot").rglob("*.avro")))
        self.assertTrue(any((archive / "incremental").rglob("*.avro")))
        target = "0x4a3730361919fca98013c353e274dac3e21490543b3d860a518ebbfc89ba4b79"
        self.assertEqual(manifest["target_transaction"], target)
        receipt = manifest["target_receipt"]
        self.assertEqual(receipt["transactionHash"], target)
        self.assertEqual(int(receipt["status"], 16), 1)
        self.assertLessEqual(manifest["start_block"], int(receipt["blockNumber"], 16))
        self.assertGreaterEqual(manifest["end_block"], int(receipt["blockNumber"], 16))
        trade_topic = "0x9adcf0ad0cda63c4d50f26a48925cf6405df27d422a39c456b5f03f661c82982"
        trades = [log for log in manifest["logs"] if log["topics"][0] == trade_topic]
        self.assertEqual(len(trades), 1)
        trade = trades[0]
        self.assertEqual(trade["transactionHash"], target)
        self.assertEqual(trade["blockHash"], receipt["blockHash"])
        self.assertFalse(trade["removed"])
        identity = ("address", "topics", "data", "blockHash", "blockNumber", "transactionHash", "logIndex")
        self.assertIn(
            tuple(trade[key] for key in identity),
            [tuple(log[key] for key in identity) for log in receipt["logs"]],
        )
        data = bytes.fromhex(trade["data"][2:])
        self.assertEqual(len(data), 160)
        words = [int.from_bytes(data[i:i + 32], "big") for i in range(0, 160, 32)]
        # Sell input, net quote proceeds, and the matching price before fees.
        self.assertEqual(words, [0, 208_343_750_520_859_376_301, 4_998_500, 24_000_000, 24_000_000])
        fills = [log for log in manifest["logs"] if log["topics"][0] ==
                 "0xa195980963150be5fcca4acd6a80bf5a9de7f9c862258501b7c705e7d2c2d2f4"]
        self.assertEqual(len(fills), 1)
        self.assertEqual(fills[0]["transactionHash"], target)


if __name__ == "__main__":
    unittest.main()
