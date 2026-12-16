from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.fitting import (
    load_signal,
    save_signal,
    signal_from_dict,
    signal_to_dict,
)
from monte.signals import (
    Accumulator,
    BlockchainAttr,
    BookField,
    Cond,
    Constant,
    EMA,
    Expression,
    ExternalScalar,
    Hold,
    Invalid,
    LinearCombination,
    MarketDataCounter,
    Midpoint,
    PreviousPacket,
    PriceForNotional,
    PriceForRestingQuantity,
    PriceForSize,
    TimeClock,
    TradeAttrImpulse,
    TradePacketAccumulatorImpulse,
    VolumeClockedEMA,
    WeightedEMA,
    deserialize_signal,
    deserialize_signal_closure,
)
from monte.signal_sampling import ClockSampler, SignalSamplingSpec
from monte.strategy import Quoter, Strategy


class SignalSerializationTests(unittest.TestCase):
    def test_save_and_load_signal_closure(self) -> None:
        valuation = LinearCombination(
            weights=[0.8, 0.2],
            signals=[
                Midpoint("COINBASE.MONUSD"),
                PriceForSize("OKX.MONUSDT", target_qty=1000),
            ],
        )

        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "valuation.json"
            saved = save_signal(path, valuation, metadata={"fit": "demo"})
            loaded = load_signal(path)
            payload = json.loads(path.read_text())

        self.assertEqual(saved, valuation)
        self.assertEqual(loaded, valuation)
        self.assertEqual(payload["valuation_id"], valuation.id)
        self.assertEqual(payload["metadata"], {"fit": "demo"})
        self.assertNotIn("pnl_valuation_id", payload)
        self.assertEqual(
            {signal["id"] for signal in payload["signals"]},
            {signal.id for signal in valuation.closure()},
        )

    def test_deserialized_valuation_can_build_strategy(self) -> None:
        valuation = LinearCombination(
            weights=[0.8, 0.2],
            signals=[
                Midpoint("COINBASE.MONUSD"),
                PriceForSize("OKX.MONUSDT", target_qty=1000),
            ],
        )
        loaded = signal_from_dict(signal_to_dict(valuation))
        quoter = Quoter(
            valuation=loaded,
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_widen=3,
            iterations_max=3,
            baseline_edge_bps=0.5,
            prop_skew_entry=0,
            prop_skew_exit=0,
            prop_maintain=0,
        )

        payload = Strategy(
            actors=[quoter],
            pnl_mark_signal=Midpoint("KURU1.MONUSDC"),
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1000},
        ).to_dict()

        self.assertEqual(payload["actors"][0]["valuation"], valuation.id)
        self.assertEqual(
            {signal["id"] for signal in payload["signals"]},
            {signal.id for signal in loaded.closure()} | {Midpoint("KURU1.MONUSDC").id},
        )

    def test_deserializes_supported_signal_types(self) -> None:
        midpoint = Midpoint("COINBASE.MONUSD")
        trade_price = TradeAttrImpulse("BINANCE.MONUSDTP", "price")
        trade_qty = TradeAttrImpulse("BINANCE.MONUSDTP", "quantity")
        trade_clock = Expression("s0 != 0", [trade_qty])
        time_clock = TimeClock(1)
        length = Constant(5)
        weighted = WeightedEMA(
            input=trade_price,
            weight=trade_qty,
            clock=trade_clock,
            length=length,
        )
        volume_ema = VolumeClockedEMA(
            input=trade_price,
            weight=trade_qty,
            half_life=Constant(100),
        )
        ema = EMA(input=midpoint, clock=time_clock, length=length)
        condition = Expression("s0 > s1", [weighted, Constant(0)])

        signals = [
            midpoint,
            BookField("COINBASE.MONUSD", "bid", "price", 0),
            PriceForSize("COINBASE.MONUSD", target_qty=1000),
            PriceForNotional(
                "COINBASE.MONUSD",
                target_notional=1000,
                invalid_if_out_of_size=False,
            ),
            PriceForRestingQuantity("COINBASE.MONUSD", max_depth_bps=25, levels=2),
            trade_price,
            TradePacketAccumulatorImpulse("BINANCE.MONUSDTP", "quantity"),
            BlockchainAttr("KURU1.MONUSDC", "BlockNumber"),
            ExternalScalar("EXT_SYNTH.MONUSDC", "fair_value"),
            MarketDataCounter("KURU1.MONUSDC", "packets"),
            Invalid(),
            time_clock,
            PreviousPacket(trade_price),
            Hold(input_signal=midpoint, update_signal=trade_clock),
            Accumulator(
                input_signal=trade_qty,
                snap_signal=trade_clock,
                reset_signal=Expression("s0 > s1", [trade_qty, Constant(10)]),
            ),
            Cond(condition=condition, signal_if_true=weighted, signal_if_false=ema),
            ema,
            weighted,
            volume_ema,
            Expression("s0+s1", [midpoint, weighted]),
            LinearCombination(weights=[0.25, 0.75], signals=[midpoint, weighted]),
        ]

        for signal in signals:
            with self.subTest(signal=signal.name):
                payload = signal_to_dict(signal)
                self.assertEqual(signal_from_dict(payload), signal)
                self.assertEqual(
                    deserialize_signal(signal.id, payload["signals"]),
                    signal,
                )

    def test_deserialize_rejects_id_mismatch(self) -> None:
        midpoint = Midpoint("COINBASE.MONUSD")
        spec = midpoint.to_json()
        spec["instrument"] = "OKX.MONUSDT"

        with self.assertRaisesRegex(ValueError, "id mismatch"):
            deserialize_signal_closure([spec])

    def test_loads_strategy_payload_using_actor_valuation(self) -> None:
        valuation = Midpoint("COINBASE.MONUSD")
        quoter = Quoter(
            valuation=valuation,
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_widen=3,
            iterations_max=3,
            baseline_edge_bps=0.5,
            prop_skew_entry=0,
            prop_skew_exit=0,
            prop_maintain=0,
        )
        strategy = Strategy(
            actors=[quoter],
            pnl_mark_signal=Midpoint("KURU1.MONUSDC"),
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1000},
        )

        self.assertEqual(signal_from_dict(strategy.to_dict()), valuation)

    def test_load_rejects_missing_root_signal(self) -> None:
        valuation = Midpoint("COINBASE.MONUSD")

        with self.assertRaisesRegex(ValueError, "missing root signal spec"):
            signal_from_dict({"valuation_id": valuation.id, "signals": []})

    def test_load_rejects_missing_referenced_signal(self) -> None:
        child = Midpoint("COINBASE.MONUSD")
        valuation = LinearCombination(weights=[1.0], signals=[child])
        payload = {
            "valuation_id": valuation.id,
            "signals": [
                {
                    "id": valuation.id,
                    "type": "LinearCombination",
                    "weights": [1.0],
                    "signals": [child.id],
                }
            ],
        }

        with self.assertRaisesRegex(ValueError, "missing signal spec"):
            signal_from_dict(json.loads(json.dumps(payload)))

    def test_signal_sampling_spec_serializes_archive_feed_settings(self) -> None:
        mid = Midpoint("BINANCE.BTCUSDT")
        spec = SignalSamplingSpec(
            signals=[mid],
            samplers=[ClockSampler(interval_ms=1000)],
            output_signals=[mid],
            feed_settings={
                "BINANCE.BTCUSDT": {
                    "archive_source": "external",
                    "archive_channel": "bbo",
                }
            },
        )
        payload = json.loads(spec.to_json())
        self.assertEqual(
            payload["feed_settings"],
            {
                "BINANCE.BTCUSDT": {
                    "archive_source": "external",
                    "archive_channel": "bbo",
                }
            },
        )


if __name__ == "__main__":
    unittest.main()
