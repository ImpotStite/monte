"""Check book activity and directional flow on the same Coinbase packets."""

import csv
import math
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import BookSampler, SignalSampling, SignalSamplingSpec, TradeSampler
from monte.signals import BookActivityImpulse, PassiveOFIImpulse, deserialize_signal_closure
from tests.signal_sampling_fixture import assert_matches_fixture, trades_lead
from tests.venue_sampling import FIXTURES_DIR, MARKET_DATA_ROOT, book_level_fields, trade_fields

INSTRUMENT = "COINBASE.BTCUSD"
METRICS = (
    "gross_cancel", "gross_add", "net_liquidity",
    "bid_cancel", "ask_cancel", "bid_add", "ask_add",
)


def sampling_spec(output, extra):
    fields = [*book_level_fields(INSTRUMENT), *trade_fields(INSTRUMENT), *extra]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[BookSampler(INSTRUMENT, bbo_price_only=True), TradeSampler(INSTRUMENT)],
        start_ts="2026-10-22T13:56:40 GMT",
        end_ts="2026-10-22T13:57:10 GMT",
        output_path=str(output),
        output_format="csv",
    )


class BookActivityImpulseTests(unittest.TestCase):
    def test_ids_round_trip_and_feeds(self):
        default = BookActivityImpulse(INSTRUMENT)
        self.assertEqual(default.id, BookActivityImpulse(
            INSTRUMENT, metric="gross_cancel", levels=3, unit="normalized", passive_only=True
        ).id)
        signals = [
            *(BookActivityImpulse(INSTRUMENT, metric=m) for m in METRICS),
            BookActivityImpulse(INSTRUMENT, levels=1),
            BookActivityImpulse(INSTRUMENT, unit="base"),
            BookActivityImpulse(INSTRUMENT, unit="notional"),
            BookActivityImpulse(INSTRUMENT, passive_only=False),
        ]
        self.assertEqual(len({s.id for s in signals}), len(signals))
        self.assertNotEqual(default.id, BookActivityImpulse("COINBASE.ETHUSD").id)
        self.assertEqual(default.required_instruments, {INSTRUMENT})
        spec = sampling_spec("out.csv", signals).to_dict()
        self.assertEqual([feed["instrument"] for feed in spec["feeds"]], [INSTRUMENT])
        self.assertEqual(len(set(spec["output_signals"])), len(signals) + 6)
        restored = deserialize_signal_closure([s.to_json() for s in signals])
        for signal in signals:
            self.assertEqual(restored[signal.id], signal)

    def test_bad_parameters(self):
        for kwargs in (
            dict(metric="cancel"), dict(levels=0), dict(levels=21), dict(levels=True),
            dict(levels=1.5), dict(unit="usd"), dict(passive_only=1),
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                BookActivityImpulse(INSTRUMENT, **kwargs)
        with self.assertRaises(ValueError):
            BookActivityImpulse(" ")

    def test_linked_kuru2_fill(self):
        instrument = "KURU2.MONUSDC"
        passive = BookActivityImpulse(instrument, unit="base")
        raw = BookActivityImpulse(instrument, unit="base", passive_only=False)
        fields = [*book_level_fields(instrument), *trade_fields(instrument), passive, raw]
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[TradeSampler(instrument)],
                start_ts="2026-10-19T14:47:00 GMT",
                end_ts="2026-10-19T14:57:00 GMT",
                output_path=str(output),
                output_format="csv",
            )
            SignalSampling.run(
                spec,
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={"MARKET_DATA_ROOT": MARKET_DATA_ROOT},
            )
            rows = list(csv.DictReader(output.read_text().splitlines()))
        self.assertEqual(len(rows), 26)
        for row in rows:
            self.assertLessEqual(float(row[passive.id]), float(row[raw.id]) + 1e-9)
        # At 14:48:30 the entire top-three reduction is a linked fill.
        fill = next(row for row in rows if row["timestamp"] == "1792421310000000000")
        self.assertAlmostEqual(float(fill[raw.id]), 523.2364553108)
        self.assertEqual(float(fill[passive.id]), 0.0)

    def test_binance_trade_through(self):
        instrument = "BINANCE.MONUSDTP"
        top, deep, raw = [
            BookActivityImpulse(instrument, unit="base", levels=n, passive_only=passive)
            for n, passive in ((1, True), (3, True), (3, False))
        ]
        narrow, wide = [
            PassiveOFIImpulse(instrument, levels=n, component="cancel", unit="base")
            for n in (1, 3)
        ]
        fields = [*book_level_fields(instrument), *trade_fields(instrument),
                  top, deep, raw, narrow, wide]
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[TradeSampler(instrument, intra_packet=True)],
                init_ts="2026-06-28T14:45:00 GMT",
                start_ts="2026-06-28T15:01:33 GMT",
                end_ts="2026-06-28T15:01:34 GMT",
                feed_settings=trades_lead(instrument),
                output_path=str(output),
                output_format="csv",
            )
            SignalSampling.run(
                spec,
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={"MARKET_DATA_ROOT": MARKET_DATA_ROOT},
            )
            rows = list(csv.DictReader(output.read_text().splitlines()))
        # A sell of 5,279 at 0.01879 also clears 33,772 at 0.01880.
        sweep = next(r for r in rows if r["timestamp"] == "1782658893303980379")
        self.assertEqual(float(sweep[raw.id]), 39051)
        self.assertEqual(float(sweep[wide.id]), -33772)
        self.assertEqual(float(sweep[narrow.id]), -33772)
        self.assertEqual(float(sweep[top.id]), 33772)
        self.assertEqual(float(sweep[deep.id]), 33772)

    def test_binance_batch_changes_at_window_boundary(self):
        instrument = "BINANCE.MONUSDTP"
        bid_cancel, ask_cancel, ask_add = [
            BookActivityImpulse(instrument, metric=metric, levels=1, unit="base")
            for metric in ("bid_cancel", "ask_cancel", "ask_add")
        ]
        fields = [
            *book_level_fields(instrument), *book_level_fields(instrument, 1),
            bid_cancel, ask_cancel, ask_add,
        ]
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[BookSampler(instrument, intra_packet=True)],
                start_ts="2026-10-28T12:59:00 GMT",
                end_ts="2026-10-28T13:01:45 GMT",
                feed_settings=trades_lead(instrument),
                output_path=str(output),
                output_format="csv",
            )
            SignalSampling.run(
                spec,
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={"MARKET_DATA_ROOT": MARKET_DATA_ROOT},
            )
            rows = {r["timestamp"]: r for r in csv.DictReader(output.read_text().splitlines())}

        # The old best ask moves to second place and shrinks in the same batch.
        before, after = rows["1793192433512460720"], rows["1793192433597642799"]
        self.assertEqual(before["best_ask_price_0"], after["best_ask_price_1"])
        self.assertEqual(float(before["best_ask_quantity_0"]), 330676)
        self.assertEqual(float(after["best_ask_quantity_1"]), 279963)
        self.assertEqual(float(after[ask_cancel.id]), 330676 - 279963)
        self.assertEqual(float(after[ask_add.id]), 104334)

        # The old second bid becomes best and shrinks from 247467 to 112006.
        before, after = rows["1793192362909627613"], rows["1793192363319720898"]
        self.assertEqual(before["best_bid_price_1"], after["best_bid_price_0"])
        self.assertEqual(float(before["best_bid_quantity_1"]), 247467)
        self.assertEqual(float(after["best_bid_quantity_0"]), 112006)
        self.assertEqual(float(after[bid_cancel.id]), 70333 + (247467 - 112006))

    def test_coinbase(self):
        activity = [BookActivityImpulse(INSTRUMENT, metric=m) for m in METRICS]
        ofi = PassiveOFIImpulse(INSTRUMENT, levels=3, unit="normalized")
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"

            def replay(signals):
                SignalSampling.run(
                    sampling_spec(output, signals),
                    binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                    env={"MARKET_DATA_ROOT": MARKET_DATA_ROOT},
                )
                return output.read_text()

            produced = replay([*activity, ofi])
            alone = list(csv.DictReader(replay(activity[:1]).splitlines()))

        rows = list(csv.DictReader(produced.splitlines()))
        self.assertGreaterEqual(len(rows), 200)
        self.assertEqual(len(rows), len(alone))
        reference = FIXTURES_DIR / "coinbase_btcusd_top_three_ofi.csv"
        directional = list(csv.DictReader(reference.read_text().splitlines()))
        for row, single, expected in zip(rows, alone, directional, strict=True):
            self.assertEqual(row["timestamp"], expected["timestamp"])
            self.assertEqual(row[ofi.id], expected[ofi.id])
            self.assertEqual({key: row[key] for key in single}, single)
            cancel, add, net, bc, ac, ba, aa = [float(row[s.id]) for s in activity]
            self.assertTrue(all(math.isfinite(x) and x >= 0 for x in (bc, ac, ba, aa)))
            self.assertAlmostEqual(cancel, bc + ac, places=12)
            self.assertAlmostEqual(add, ba + aa, places=12)
            self.assertAlmostEqual(net, add - cancel, places=12)
        for signal in activity:
            self.assertTrue(any(float(row[signal.id]) != 0 for row in rows))
        assert_matches_fixture(
            self, produced, FIXTURES_DIR / "coinbase_btcusd_book_activity.csv", min_rows=200
        )
