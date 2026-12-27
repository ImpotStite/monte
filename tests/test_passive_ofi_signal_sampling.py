"""Sample `PassiveOFIImpulse` on real Binance MON/USDT perp diff-depth data.

Exercises near-touch band mode (`band_bps=15`, `notional`, `normalized` with
`decay_bps=5`, `add`, and `cancel`), canonical BBO mode (`band_bps=0`), and
end-of-packet impulse sampling via `EOPSignalSampler`.
"""
import csv
import math
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    BookSampler,
    EOPSignalSampler,
    SignalSampling,
    SignalSamplingSpec,
    TradeSampler,
)
from monte.signals import (
    BookField,
    Expression,
    PassiveOFIImpulse,
    deserialize_signal,
)
from tests.signal_sampling_fixture import assert_matches_fixture, trades_lead
from tests.venue_sampling import book_level_fields, trade_fields

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures"
STEM = "binance_perp_monusdt_passive_ofi_2026-10-28_125900_130145"
TRADES_STEM = "binance_perp_monusdt_passive_ofi_trades_2026-10-28_125900_130000"
INSTRUMENT = "BINANCE.MONUSDTP"


def sampling_spec(output_path: Path) -> SignalSamplingSpec:
    ofi_band_notional = PassiveOFIImpulse(INSTRUMENT, band_bps=15, unit="notional")
    ofi_band_norm = PassiveOFIImpulse(
        INSTRUMENT, band_bps=15, unit="normalized", decay_bps=5
    )
    ofi_bbo_notional = PassiveOFIImpulse(INSTRUMENT, band_bps=0, unit="notional")
    ofi_band_add = PassiveOFIImpulse(
        INSTRUMENT, band_bps=15, unit="notional", component="add"
    )
    ofi_band_cancel = PassiveOFIImpulse(
        INSTRUMENT, band_bps=15, unit="notional", component="cancel"
    )
    ofi_band_queue_cancel = PassiveOFIImpulse(
        INSTRUMENT, band_bps=15, unit="notional", component="queue_cancel"
    )
    ofi_band_reprice_cancel = PassiveOFIImpulse(
        INSTRUMENT, band_bps=15, unit="notional", component="reprice_cancel"
    )
    significant_ofi = Expression("abs(s0) >= 250", [ofi_band_notional])

    fields = [
        *book_level_fields(INSTRUMENT),
        *trade_fields(INSTRUMENT),
        ofi_band_notional,
        ofi_band_norm,
        ofi_bbo_notional,
        ofi_band_add,
        ofi_band_cancel,
        ofi_band_queue_cancel,
        ofi_band_reprice_cancel,
    ]
    return SignalSamplingSpec(
        signals=[*fields, significant_ofi],
        output_signals=fields,
        samplers=[
            EOPSignalSampler(significant_ofi, 1.0, "absolute"),
        ],
        start_ts="2026-10-28T12:59:00 GMT",
        end_ts="2026-10-28T13:01:45 GMT",
        feed_settings=trades_lead(INSTRUMENT),
        output_path=str(output_path),
        output_format="csv",
    )


def trade_cancel_components_spec(output_path: Path) -> SignalSamplingSpec:
    ofi_cancel = PassiveOFIImpulse(
        INSTRUMENT, band_bps=15, unit="notional", component="cancel"
    )
    ofi_queue_cancel = PassiveOFIImpulse(
        INSTRUMENT, band_bps=15, unit="notional", component="queue_cancel"
    )
    ofi_reprice_cancel = PassiveOFIImpulse(
        INSTRUMENT, band_bps=15, unit="notional", component="reprice_cancel"
    )
    fields = [
        BookField(INSTRUMENT, "bid", "price", 0),
        BookField(INSTRUMENT, "ask", "price", 0),
        *trade_fields(INSTRUMENT),
        ofi_cancel,
        ofi_queue_cancel,
        ofi_reprice_cancel,
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[TradeSampler(INSTRUMENT)],
        start_ts="2026-10-28T12:59:00 GMT",
        end_ts="2026-10-28T13:00:00 GMT",
        feed_settings=trades_lead(INSTRUMENT),
        output_path=str(output_path),
        output_format="csv",
    )


class PassiveOFISignalSamplingTests(unittest.TestCase):
    def test_top_three_directional_flow(self) -> None:
        instrument = "COINBASE.BTCUSD"
        net, add, cancel = (
            PassiveOFIImpulse(instrument, levels=3, unit="normalized", component=component)
            for component in ("net", "add", "cancel")
        )
        fields = [*book_level_fields(instrument), *trade_fields(instrument), net, add, cancel]
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[BookSampler(instrument, bbo_price_only=True), TradeSampler(instrument)],
                start_ts="2026-10-22T13:56:40 GMT",
                end_ts="2026-10-22T13:57:10 GMT",
                output_path=str(output),
                output_format="csv",
            )
            SignalSampling.run(
                spec,
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            produced = output.read_text()
        rows = list(csv.DictReader(produced.splitlines()))
        self.assertGreaterEqual(len(rows), 200)
        for row in rows:
            self.assertAlmostEqual(
                float(row[net.id]), float(row[add.id]) + float(row[cancel.id]), places=12
            )
        assert_matches_fixture(
            self, produced, FIXTURES / "coinbase_btcusd_top_three_ofi.csv", min_rows=200
        )

    def test_kuru2_trade_attribution(self) -> None:
        instrument = "KURU2.MONUSDC"
        fields = [
            *trade_fields(instrument),
            *(
                PassiveOFIImpulse(instrument, component=component, **params)
                for params in (
                    dict(band_bps=50, unit="base"),
                    dict(levels=3, unit="normalized", power=0.5),
                )
                for component in ("cancel", "queue_cancel", "reprice_cancel")
            ),
        ]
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
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            expected = FIXTURES / "kuru2_monusdc_passive_ofi_2026-10-19_144700_145700.csv"
            assert_matches_fixture(self, output.read_text(), expected, min_rows=26)
            with output.open() as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual(len(rows), 26)
            for row in rows:
                cancel, queue, reprice = (float(row[field.id]) for field in fields[2:5])
                self.assertAlmostEqual(cancel, queue + reprice, places=8)
            # At 14:48:30 the fill accounts for the entire reduction. Using
            # post-fill depth to subtract it leaves a false normalized impulse.
            pure_fill = next(row for row in rows if row["timestamp"] == "1792421310000000000")
            for field in fields[2:]:
                self.assertEqual(float(pure_fill[field.id]), 0.0)

    def test_passive_ofi_sampling(self) -> None:
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={
                    "MARKET_DATA_ROOT": FIXTURES / "market_data",
                },
            )
            expected = FIXTURES / f"{STEM}.csv"
            assert_matches_fixture(self, output.read_text(), expected)

    def test_passive_ofi_cancel_components_on_trades(self) -> None:
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            SignalSampling.run(
                trade_cancel_components_spec(output),
                binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
                env={
                    "MARKET_DATA_ROOT": FIXTURES / "market_data",
                },
            )
            expected = FIXTURES / f"{TRADES_STEM}.csv"
            assert_matches_fixture(self, output.read_text(), expected)
            with expected.open() as handle:
                rows = list(csv.DictReader(handle))
            self.assertGreaterEqual(len(rows), 20)
            ofi_can = PassiveOFIImpulse(
                INSTRUMENT, band_bps=15, unit="notional", component="cancel"
            )
            ofi_qcan = PassiveOFIImpulse(
                INSTRUMENT, band_bps=15, unit="notional", component="queue_cancel"
            )
            ofi_rcan = PassiveOFIImpulse(
                INSTRUMENT, band_bps=15, unit="notional", component="reprice_cancel"
            )
            for row in rows:
                can = float(row[ofi_can.id])
                qcan = float(row[ofi_qcan.id])
                rcan = float(row[ofi_rcan.id])
                self.assertAlmostEqual(can, qcan + rcan, places=4)

    def test_fixture_invariants(self) -> None:
        with (FIXTURES / f"{STEM}.csv").open() as handle:
            rows = list(csv.DictReader(handle))
        self.assertGreaterEqual(len(rows), 200)

        ofi_band_notional = PassiveOFIImpulse(INSTRUMENT, band_bps=15, unit="notional")
        ofi_band_norm = PassiveOFIImpulse(
            INSTRUMENT, band_bps=15, unit="normalized", decay_bps=5
        )
        ofi_band_add = PassiveOFIImpulse(
            INSTRUMENT, band_bps=15, unit="notional", component="add"
        )
        ofi_band_cancel = PassiveOFIImpulse(
            INSTRUMENT, band_bps=15, unit="notional", component="cancel"
        )
        ofi_band_queue_cancel = PassiveOFIImpulse(
            INSTRUMENT, band_bps=15, unit="notional", component="queue_cancel"
        )
        ofi_band_reprice_cancel = PassiveOFIImpulse(
            INSTRUMENT, band_bps=15, unit="notional", component="reprice_cancel"
        )

        def col(sig_id: str) -> str:
            return next(name for name in rows[0] if sig_id in name)

        c_net = col(ofi_band_notional.id)
        c_norm = col(ofi_band_norm.id)
        c_add = col(ofi_band_add.id)
        c_can = col(ofi_band_cancel.id)
        c_qcan = col(ofi_band_queue_cancel.id)
        c_rcan = col(ofi_band_reprice_cancel.id)

        pos_count = 0
        neg_count = 0
        for row in rows:
            net = float(row[c_net])
            norm = float(row[c_norm])
            add = float(row[c_add])
            can = float(row[c_can])
            qcan = float(row[c_qcan])
            rcan = float(row[c_rcan])
            self.assertGreaterEqual(abs(net), 250.0)
            self.assertTrue(math.isfinite(norm))
            # Bounded normalized OFI stays well-behaved (at most 1 per update).
            self.assertLessEqual(abs(norm), 2.0)
            # Net equals add + cancel, and cancel equals queue_cancel + reprice_cancel.
            self.assertAlmostEqual(net, add + can, places=4)
            self.assertAlmostEqual(can, qcan + rcan, places=4)
            if net > 0:
                pos_count += 1
            elif net < 0:
                neg_count += 1

        self.assertGreater(pos_count, 50)
        self.assertGreater(neg_count, 50)

    def test_serde_round_trip(self) -> None:
        sig = PassiveOFIImpulse(
            INSTRUMENT,
            band_bps=15.0,
            unit="normalized",
            component="net",
            passive_only=True,
            decay_bps=5.0,
        )
        self.assertEqual(sig.band_bps, 15)
        self.assertEqual(sig.decay_bps, 5)
        self.assertIsNone(sig.levels)
        self.assertEqual(sig.power, 1.0)
        rebuilt = deserialize_signal(sig.id, [sig.to_json()])
        self.assertEqual(rebuilt, sig)

        sig_l3 = PassiveOFIImpulse(
            INSTRUMENT,
            band_bps=0,
            unit="normalized",
            component="queue_cancel",
            levels=3,
            power=0.5,
        )
        self.assertEqual(sig_l3.levels, 3)
        self.assertEqual(sig_l3.power, 0.5)
        self.assertEqual(sig_l3.component, "queue_cancel")
        rebuilt_l3 = deserialize_signal(sig_l3.id, [sig_l3.to_json()])
        self.assertEqual(rebuilt_l3, sig_l3)

    def test_validation_rejects_bad_levels_power_and_component(self) -> None:
        with self.assertRaises(ValueError):
            PassiveOFIImpulse(INSTRUMENT, levels=0)
        with self.assertRaises(ValueError):
            PassiveOFIImpulse(INSTRUMENT, power=-0.5)
        with self.assertRaises(ValueError):
            PassiveOFIImpulse(INSTRUMENT, component="invalid")


if __name__ == "__main__":
    unittest.main()
