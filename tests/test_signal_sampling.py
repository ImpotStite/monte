from __future__ import annotations

import contextlib
import csv
import io
import json
import os
from functools import partial
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from monte.signal_sampling import (
    BBOPriceChangeLookahead,
    BBOQuantityChangeLookahead,
    BookSampler,
    ClockSampler,
    SignalSampling,
    SignalSamplingSpec,
    EOPSignalSampler,
    ImpulseSampler,
    SignalLookahead,
    TimeLookahead,
    TradeCountLookahead,
    TradeSampler,
    VolumeLookahead,
)
from monte.fit_signals import CumulativeTradeVolumeFitSignal
from monte.signals import (
    Accumulator,
    BlockchainAttr,
    BollingerBand,
    BookField,
    Cond,
    Constant,
    EMA,
    Expression,
    Hold,
    Invalid,
    LinearCombination,
    MarketDataCounter,
    Midpoint,
    PriceForNotional,
    PriceForRestingQuantity,
    PriceForSize,
    PreviousPacket,
    Signal,
    TimeClock,
    TradeAttrImpulse,
    TradePacketAccumulatorImpulse,
    VolumeClockedEMA,
    WeightedEMA,
)
from tests.signal_sampling_fixture import assert_matches_fixture


class SignalSamplingSpecTests(unittest.TestCase):
    FIXTURES = Path(__file__).parent / "fixtures"

    def assert_matches_fixture(self, produced: str, fixture_stem: str) -> None:
        """Write a sampling to its fixture, and fail if that changed it."""
        assert_matches_fixture(self, produced, self.FIXTURES / f"{fixture_stem}.csv")

    def assert_book_uncrossed(self, produced: str, min_rows: int) -> None:
        """Every sampled row has a two-sided book with its bid below its ask.

        A recorder that keeps orders the venue removed, or files another
        market's orders under this one, shows up as a crossed book; replay
        treats that as an invalid feed and can sample nothing at all.
        """
        rows = list(csv.DictReader(io.StringIO(produced)))
        self.assertGreaterEqual(len(rows), min_rows)
        for row in rows:
            bid, ask = row["best_bid_price_0"], row["best_ask_price_0"]
            self.assertTrue(bid and ask, row["timestamp"])
            self.assertLess(float(bid), float(ask), row["timestamp"])

    def test_signal_arithmetic_operators_return_expressions(self) -> None:
        left = Midpoint("COINBASE.MONUSD")
        right = Constant(2.0)

        cases = [
            (left + right, "s0+s1", [left, right]),
            (left - right, "s0-s1", [left, right]),
            (left * right, "s0*s1", [left, right]),
            (left / right, "s0/s1", [left, right]),
            (10.0 + left, "s0+s1", [Constant(10.0), left]),
            (10.0 - left, "s0-s1", [Constant(10.0), left]),
            (10.0 * left, "s0*s1", [Constant(10.0), left]),
            (10.0 / left, "s0/s1", [Constant(10.0), left]),
            (left**right, "pow(s0,s1)", [left, right]),
            (2.0**left, "pow(s0,s1)", [Constant(2.0), left]),
            (-left, "-s0", [left]),
            (abs(left), "abs(s0)", [left]),
            (left < right, "s0<s1", [left, right]),
            (left <= right, "s0<=s1", [left, right]),
            (left > right, "s0>s1", [left, right]),
            (left >= right, "s0>=s1", [left, right]),
        ]

        for signal, expression, inputs in cases:
            with self.subTest(expression=expression):
                self.assertIsInstance(signal, Expression)
                self.assertEqual(signal.expression, expression)
                self.assertEqual(signal.signals, inputs)

    def test_signal_readable_str_expands_dependencies(self) -> None:
        expression = Midpoint("COINBASE.MONUSD") + Constant(1.0)
        signal = EMA(
            input=expression,
            clock=TimeClock(1.0),
            length=Constant(10),
        )

        self.assertEqual(
            signal.readable_str(),
            "EMA(input=Expression, length=10, clock=TimeClock(1.0s))",
        )
        self.assertEqual(
            signal.readable_str(expand=True),
            "\n".join(
                [
                    "EMA(input=Expression, length=10, clock=TimeClock(1.0s))",
                    "  input: Expression(s0+s1)",
                    "    s0: Midpoint(COINBASE.MONUSD)",
                    "    s1: Constant(1.0)",
                    "  clock: TimeClock(1.0s)",
                    "  length: Constant(10)",
                ]
            ),
        )

    def test_single_input_expression_readable_str_expands_inline(self) -> None:
        instr = "KURU1.MONUSDC"
        signal = Expression("s0 != 0", [TradeAttrImpulse(instr, "quantity")])

        self.assertEqual(
            signal.readable_str(expand=True),
            "Expression(s0 != 0, s0=TradeAttrImpulse(KURU1.MONUSDC, quantity))",
        )

    def test_single_input_expression_readable_str_keeps_nested_child_expanded(
        self,
    ) -> None:
        instr = "KURU1.MONUSDC"
        signal = Expression(
            "s0 != 0",
            [PreviousPacket(TradeAttrImpulse(instr, "quantity"))],
        )

        self.assertEqual(
            signal.readable_str(expand=True),
            "\n".join(
                [
                    "Expression(s0 != 0)",
                    "  s0: PreviousPacket(input=TradeAttrImpulse)",
                    "    input: TradeAttrImpulse(KURU1.MONUSDC, quantity)",
                ]
            ),
        )

    def test_linear_combination_readable_str_expands_as_weighted_terms(self) -> None:
        def trade_average(instrument: str) -> WeightedEMA:
            trade_quantity = TradeAttrImpulse(instrument, "quantity")
            return WeightedEMA(
                input=TradeAttrImpulse(instrument, "price"),
                weight=trade_quantity,
                clock=Expression("s0 != 0", [trade_quantity]),
                length=Constant(5),
            )

        valuation = Expression(
            "s0+s1",
            [
                Midpoint("COINBASE.MONUSD"),
                LinearCombination(
                    weights=[
                        0.2635684378574077,
                        0.1431671729730569,
                        0.05759110656388221,
                        0.06555254621618145,
                        0.007078071463347022,
                        0.042246959068918025,
                        -0.5792042941427934,
                    ],
                    signals=[
                        trade_average("BINANCE.MONUSDTP"),
                        Midpoint("BYBIT.MONUSDT"),
                        Midpoint("BYBIT.MONUSDTP"),
                        PriceForNotional(
                            "COINBASE.MONUSD",
                            10000,
                            invalid_if_out_of_size=False,
                        ),
                        PriceForNotional(
                            "COINBASE.MONUSD",
                            250000,
                            invalid_if_out_of_size=False,
                        ),
                        trade_average("COINBASE.MONUSD"),
                        Midpoint("COINBASE.MONUSD"),
                    ],
                ),
            ],
        )

        self.assertEqual(
            valuation.readable_str(expand=True),
            "\n".join(
                [
                    "Expression(",
                    "  Midpoint(COINBASE.MONUSD)",
                    "  + LinearCombination(",
                    (
                        "      +0.263568 * WeightedEMA("
                        "input=TradeAttrImpulse, "
                        "weight=TradeAttrImpulse, "
                        "length=5, "
                        "clock=Expression)"
                    ),
                    "          input: TradeAttrImpulse(BINANCE.MONUSDTP, price)",
                    "          weight: TradeAttrImpulse(BINANCE.MONUSDTP, quantity)",
                    (
                        "          clock: Expression(s0 != 0, "
                        "s0=TradeAttrImpulse(BINANCE.MONUSDTP, quantity))"
                    ),
                    "          length: Constant(5)",
                    "      +0.143167 * Midpoint(BYBIT.MONUSDT)",
                    "      +0.057591 * Midpoint(BYBIT.MONUSDTP)",
                    (
                        "      +0.065553 * "
                        "PriceForNotional(COINBASE.MONUSD, notional=10000, "
                        "metric=mean, invalid_if_out_of_size=False)"
                    ),
                    (
                        "      +0.007078 * "
                        "PriceForNotional(COINBASE.MONUSD, notional=250000, "
                        "metric=mean, invalid_if_out_of_size=False)"
                    ),
                    (
                        "      +0.042247 * WeightedEMA("
                        "input=TradeAttrImpulse, "
                        "weight=TradeAttrImpulse, "
                        "length=5, "
                        "clock=Expression)"
                    ),
                    "          input: TradeAttrImpulse(COINBASE.MONUSD, price)",
                    "          weight: TradeAttrImpulse(COINBASE.MONUSD, quantity)",
                    (
                        "          clock: Expression(s0 != 0, "
                        "s0=TradeAttrImpulse(COINBASE.MONUSD, quantity))"
                    ),
                    "          length: Constant(5)",
                    "      -0.579204 * Midpoint(COINBASE.MONUSD)",
                    "    )",
                    ")",
                ]
            ),
        )

    def test_linear_combination_expands_expression_terms(self) -> None:
        trade = PriceForNotional(
            "COINBASE.ETHUSD",
            10000,
            invalid_if_out_of_size=False,
        )
        ref = PriceForNotional(
            "BINANCE.ETHUSDTP",
            10000,
            invalid_if_out_of_size=False,
        )
        relative = Expression(
            "s0 + s1 * (s2 - s3)",
            [trade, Constant(2), ref, PreviousPacket(ref)],
        )
        linear = LinearCombination(weights=[0.5], signals=[relative])

        self.assertEqual(
            linear.readable_str(expand=True),
            "\n".join(
                [
                    "LinearCombination(",
                    "  +0.5 * Expression(s0 + s1 * (s2 - s3))",
                    (
                        "      s0: PriceForNotional(COINBASE.ETHUSD, "
                        "notional=10000, metric=mean, "
                        "invalid_if_out_of_size=False)"
                    ),
                    "      s1: Constant(2)",
                    (
                        "      s2: PriceForNotional(BINANCE.ETHUSDTP, "
                        "notional=10000, metric=mean, "
                        "invalid_if_out_of_size=False)"
                    ),
                    "      s3: PreviousPacket(input=PriceForNotional)",
                    (
                        "        input: PriceForNotional(BINANCE.ETHUSDTP, "
                        "notional=10000, metric=mean, "
                        "invalid_if_out_of_size=False)"
                    ),
                    ")",
                ]
            ),
        )

    def test_signals_serialize_their_inputs_by_id(self) -> None:
        trade_price = TradeAttrImpulse("KURU1.MONUSDC", "price")
        trade_quantity = TradeAttrImpulse("KURU1.MONUSDC", "quantity")
        packet_quantity = TradePacketAccumulatorImpulse("KURU1.MONUSDC", "quantity")
        midpoint = Midpoint("COINBASE.MONUSD")
        coinbase_price = TradeAttrImpulse("COINBASE.MONUSD", "price")
        coinbase_quantity = TradeAttrImpulse("COINBASE.MONUSD", "quantity")
        one = Constant(1.0)
        three = Constant(3.0)
        traded = Expression("s0 != 0", [coinbase_quantity])
        half_life = Constant(1000.0)
        signed_qty = TradePacketAccumulatorImpulse("KURU1.MONUSDC", "signed_quantity")
        zero = Constant(0)
        clock, twenty, two = TimeClock(1), Constant(20.0), Constant(2.0)
        # (signal, type, params naming inputs by id or holding a value,
        # dependencies, required instruments)
        cases = [
            (
                Hold(trade_price, trade_quantity),
                "Hold",
                {"input_signal": trade_price.id, "update_signal": trade_quantity.id},
                [trade_price, trade_quantity],
                {"KURU1.MONUSDC"},
            ),
            (
                PreviousPacket(packet_quantity),
                "PreviousPacket",
                {"input_signal": packet_quantity.id},
                [packet_quantity],
                {"KURU1.MONUSDC"},
            ),
            (
                EMA(midpoint, one, three),
                "EMA",
                {"input": midpoint.id, "clock": one.id, "length": three.id},
                [midpoint, one, three],
                {"COINBASE.MONUSD"},
            ),
            (
                TimeClock(0.1),
                "TimeClock",
                {"interval_seconds": 0.1},
                [],
                set(),
            ),
            (
                WeightedEMA(
                    input=coinbase_price, weight=coinbase_quantity, clock=traded, length=three
                ),
                "WeightedEMA",
                {
                    "input": coinbase_price.id,
                    "weight": coinbase_quantity.id,
                    "clock": traded.id,
                    "length": three.id,
                },
                [coinbase_price, coinbase_quantity, traded, three],
                {"COINBASE.MONUSD"},
            ),
            (
                VolumeClockedEMA(
                    input=coinbase_price, weight=coinbase_quantity, half_life=half_life
                ),
                "VolumeClockedEMA",
                {
                    "input": coinbase_price.id,
                    "weight": coinbase_quantity.id,
                    "half_life": half_life.id,
                },
                [coinbase_price, coinbase_quantity, half_life],
                {"COINBASE.MONUSD"},
            ),
            (
                PriceForNotional(instrument="COINBASE.MONUSD", target_notional=1000, metric="bid"),
                "PriceForNotional",
                {
                    "instrument": "COINBASE.MONUSD",
                    "target_notional": 1000,
                    "metric": "bid",
                    "invalid_if_out_of_size": True,
                },
                [],
                {"COINBASE.MONUSD"},
            ),
            (
                PriceForRestingQuantity(
                    "COINBASE.MONUSD", max_depth_bps=25, metric="ask", levels=3, max_size=1000
                ),
                "PriceForRestingQuantity",
                {
                    "instrument": "COINBASE.MONUSD",
                    "metric": "ask",
                    "levels": 3,
                    "max_depth_bps": 25,
                    "max_size": 1000,
                },
                [],
                {"COINBASE.MONUSD"},
            ),
            (
                MarketDataCounter("KURU1.MONUSDC", "packets"),
                "MarketDataCounter",
                {"instrument": "KURU1.MONUSDC", "mode": "packets"},
                [],
                {"KURU1.MONUSDC"},
            ),
            (
                signed_qty,
                "TradePacketAccumulatorImpulse",
                {"instrument": "KURU1.MONUSDC", "attr": "signed_quantity"},
                [],
                {"KURU1.MONUSDC"},
            ),
            (
                Accumulator(signed_qty, signed_qty),
                "Accumulator",
                {
                    "input_signal": signed_qty.id,
                    "snap_signal": signed_qty.id,
                    "reset_signal": None,
                },
                [signed_qty],
                {"KURU1.MONUSDC"},
            ),
            (
                Accumulator(signed_qty, signed_qty, zero),
                "Accumulator",
                {
                    "input_signal": signed_qty.id,
                    "snap_signal": signed_qty.id,
                    "reset_signal": zero.id,
                },
                [signed_qty, zero],
                {"KURU1.MONUSDC"},
            ),
            (
                BollingerBand(midpoint, clock, twenty, two, "percent_b"),
                "BollingerBand",
                {
                    "input": midpoint.id,
                    "clock": clock.id,
                    "length": twenty.id,
                    "num_std": two.id,
                    "output": "percent_b",
                },
                [midpoint, clock, twenty, two],
                {"COINBASE.MONUSD"},
            ),
        ]

        for signal, signal_type, params, dependencies, instruments in cases:
            with self.subTest(signal_type=signal_type, params=params):
                payload = signal.to_json()
                self.assertEqual(payload["id"], signal.id)
                self.assertTrue(payload["id"].startswith(f"{signal_type}:"))
                self.assertEqual(payload["type"], signal_type)
                for key, value in params.items():
                    self.assertEqual(payload[key], value)
                self.assertEqual(signal.dependencies(), dependencies)
                self.assertEqual(signal.required_instruments, instruments)

    def test_signals_accept_and_default_optional_params(self) -> None:
        cb, kuru = "COINBASE.MONUSD", "KURU1.MONUSDC"
        # (signal constructor, attribute, expected value)
        cases = [
            (partial(PriceForSize, cb, 1000, metric="bid"), "metric", "bid"),
            (partial(PriceForSize, cb, 1000, metric="ask"), "metric", "ask"),
            (partial(PriceForSize, cb, 1000), "metric", "mean"),
            (partial(PriceForSize, cb, 1000), "invalid_if_out_of_size", True),
            (
                partial(PriceForSize, cb, 1000, invalid_if_out_of_size=False),
                "invalid_if_out_of_size",
                False,
            ),
            (partial(PriceForNotional, cb, 1000), "metric", "mean"),
            (
                partial(PriceForNotional, cb, 1000, invalid_if_out_of_size=False),
                "invalid_if_out_of_size",
                False,
            ),
            (partial(PriceForRestingQuantity, cb, max_depth_bps=25), "metric", "mean"),
            (partial(PriceForRestingQuantity, cb, max_depth_bps=25), "levels", 1),
            (partial(PriceForRestingQuantity, cb, max_depth_bps=25), "max_size", None),
            (partial(MarketDataCounter, kuru, "updates"), "mode", "updates"),
            (partial(TradePacketAccumulatorImpulse, kuru, "count"), "attr", "count"),
            (partial(TradePacketAccumulatorImpulse, kuru, "quantity"), "attr", "quantity"),
            (
                partial(TradePacketAccumulatorImpulse, kuru, "average_price"),
                "attr",
                "average_price",
            ),
        ]

        for construct, attr, expected in cases:
            with self.subTest(signal=construct, attr=attr):
                actual = getattr(construct(), attr)
                if expected is None or isinstance(expected, bool):
                    self.assertIs(actual, expected)
                else:
                    self.assertEqual(actual, expected)

    def test_signals_reject_invalid_params(self) -> None:
        cb, kuru = "COINBASE.MONUSD", "KURU1.MONUSDC"
        band_inputs = (Midpoint(cb), TimeClock(1), Constant(20.0), Constant(2.0))
        # (signal constructor, expected ValueError message pattern)
        cases = [
            (partial(PriceForSize, cb, 1000, metric="mid"), "metric"),
            (
                partial(PriceForSize, cb, 1000, invalid_if_out_of_size="false"),
                "invalid_if_out_of_size",
            ),
            (partial(PriceForNotional, cb, 1000, metric="mid"), "metric"),
            (
                partial(PriceForNotional, cb, 1000, invalid_if_out_of_size="false"),
                "invalid_if_out_of_size",
            ),
            (partial(PriceForRestingQuantity, cb, max_depth_bps=25, metric="mid"), "metric"),
            (partial(PriceForRestingQuantity, cb, max_depth_bps=25, levels=0), "levels"),
            (partial(PriceForRestingQuantity, cb, max_depth_bps=25, levels="1"), "levels"),
            (partial(PriceForRestingQuantity, cb, max_depth_bps=-1), "max_depth_bps"),
            (partial(PriceForRestingQuantity, cb, max_depth_bps=25, max_size=0), "max_size"),
            (partial(MarketDataCounter, kuru, "events"), "mode"),
            (partial(TradePacketAccumulatorImpulse, kuru, "price"), "attr"),
            (partial(BollingerBand, *band_inputs, "width"), "output must be"),
        ]

        for construct, message in cases:
            with self.subTest(signal=construct):
                with self.assertRaisesRegex(ValueError, message):
                    construct()

    def test_accumulator_invalid_as_zero_defaults_to_existing_id(self) -> None:
        clock = TimeClock(1)
        default = Accumulator(clock, clock)
        self.assertTrue(default.invalid_as_zero)
        self.assertNotIn("invalid_as_zero", default.params)
        self.assertEqual(default.id, Accumulator(clock, clock, invalid_as_zero=True).id)
        strict = Accumulator(clock, clock, invalid_as_zero=False)
        self.assertFalse(strict.invalid_as_zero)
        self.assertNotEqual(default.id, strict.id)
        with self.assertRaisesRegex(TypeError, "invalid_as_zero"):
            Accumulator(clock, clock, invalid_as_zero="false")

    def test_bollinger_band_id_depends_on_output(self) -> None:
        inputs = (Midpoint("COINBASE.MONUSD"), TimeClock(1), Constant(20.0), Constant(2.0))

        self.assertNotEqual(
            BollingerBand(*inputs, "percent_b").id, BollingerBand(*inputs, "upper").id
        )

    def test_signal_id_is_deterministic_for_same_params(self) -> None:
        first = Signal(
            name="PriceForSize",
            params={"instrument": "COINBASE.MONUSD", "target_qty": 1000},
        )
        second = Signal(
            name="PriceForSize",
            params={"target_qty": 1000, "instrument": "COINBASE.MONUSD"},
        )
        different = Signal(
            name="PriceForSize",
            params={"instrument": "COINBASE.MONUSD", "target_qty": 5000},
        )

        self.assertEqual(first.id, second.id)
        self.assertNotEqual(first.id, different.id)
        self.assertTrue(first.id.startswith("PriceForSize:"))

    def test_sampler_id_is_deterministic_for_same_params(self) -> None:
        first = BookSampler(instrument="COINBASE.MONUSD", bbo_price_only=True)
        second = BookSampler(instrument="COINBASE.MONUSD", bbo_price_only=True)
        different = BookSampler(instrument="COINBASE.MONUSD", bbo_quantity_only=True)

        self.assertEqual(first.id, second.id)
        self.assertNotEqual(first.id, different.id)
        self.assertTrue(first.id.startswith("BookSampler:"))
        self.assertEqual(first.instrument, "COINBASE.MONUSD")
        self.assertTrue(first.bbo_price_only)
        self.assertFalse(first.bbo_quantity_only)
        self.assertFalse(first.intra_packet)
        self.assertEqual(first.required_instruments, {"COINBASE.MONUSD"})
        intra_packet_book_sampler = BookSampler(
            "COINBASE.MONUSD", bbo_price_only=True, intra_packet=True
        )
        self.assertTrue(intra_packet_book_sampler.intra_packet)
        self.assertNotEqual(first.id, intra_packet_book_sampler.id)
        with self.assertRaisesRegex(ValueError, "intra_packet"):
            BookSampler("COINBASE.MONUSD", intra_packet="true")  # type: ignore[arg-type]
        self.assertEqual(
            TradeSampler("COINBASE.MONUSD", min_quantity=1000).required_instruments,
            {"COINBASE.MONUSD"},
        )
        default_trade_sampler = TradeSampler("COINBASE.MONUSD")
        self.assertEqual(default_trade_sampler.instrument, "COINBASE.MONUSD")
        self.assertEqual(default_trade_sampler.min_quantity, 0)
        self.assertFalse(default_trade_sampler.intra_packet)
        self.assertNotIn("end_of_packet", default_trade_sampler.to_json())
        self.assertFalse(default_trade_sampler.to_json()["intra_packet"])
        intra_packet_trade_sampler = TradeSampler("COINBASE.MONUSD", intra_packet=True)
        self.assertTrue(intra_packet_trade_sampler.intra_packet)
        self.assertTrue(intra_packet_trade_sampler.to_json()["intra_packet"])
        self.assertNotEqual(default_trade_sampler.id, intra_packet_trade_sampler.id)
        with self.assertRaisesRegex(ValueError, "intra_packet"):
            TradeSampler("COINBASE.MONUSD", intra_packet="true")  # type: ignore[arg-type]
        self.assertEqual(ClockSampler(interval_ms=500).required_instruments, set())
        self.assertEqual(
            EOPSignalSampler(
                input_signal=Midpoint("COINBASE.MONUSD"),
                threshold=0.01,
                mode="absolute",
            ).required_instruments,
            {"COINBASE.MONUSD"},
        )

    def test_eop_signal_sampler_serializes_signal_refs_and_dependencies(self) -> None:
        input_signal = Midpoint("COINBASE.MONUSD")
        threshold = Constant(0.01)
        sampler = EOPSignalSampler(
            input_signal=input_signal,
            threshold=0.01,
            mode="relative",
        )

        self.assertEqual(sampler.threshold, threshold)

        spec = SignalSamplingSpec(
            signals=[],
            samplers=[sampler],
            output_signals=[input_signal],
            start_ts=1,
            end_ts=2,
        )
        payload = spec.to_dict()

        self.assertEqual(
            payload["samplers"],
            [
                {
                    "id": sampler.id,
                    "type": "EOPSignalSampler",
                    "input_signal": input_signal.id,
                    "threshold": threshold.id,
                    "mode": "relative",
                }
            ],
        )
        self.assertEqual(
            payload["signals"],
            [input_signal.to_json(), threshold.to_json()],
        )
        self.assertEqual(payload["output_signals"], [input_signal.id])
        self.assertEqual(payload["feeds"], [{"instrument": "COINBASE.MONUSD"}])

    def test_impulse_sampler_serializes_signal_ref_and_dependencies(self) -> None:
        input_signal = TradeAttrImpulse("COINBASE.MONUSD", "signed_quantity")
        sampler = ImpulseSampler(input_signal)

        spec = SignalSamplingSpec(
            signals=[],
            samplers=[sampler],
            output_signals=[input_signal],
            start_ts=1,
            end_ts=2,
        )
        payload = spec.to_dict()

        self.assertEqual(
            payload["samplers"],
            [
                {
                    "id": sampler.id,
                    "type": "ImpulseSampler",
                    "input_signal": input_signal.id,
                }
            ],
        )
        self.assertEqual(payload["signals"], [input_signal.to_json()])
        self.assertEqual(payload["output_signals"], [input_signal.id])
        self.assertEqual(payload["feeds"], [{"instrument": "COINBASE.MONUSD"}])

    def test_inferred_feeds_name_a_renamed_venue_once(self) -> None:
        midpoint = Midpoint("KURU.MONUSDC")
        spec = SignalSamplingSpec(
            signals=[midpoint],
            output_signals=[midpoint],
            samplers=[BookSampler("KURU.MONUSDC")],
            start_ts="2026-06-01T00:00:00Z",
            end_ts="2026-06-01T00:01:00Z",
        )

        self.assertEqual(spec.to_dict()["feeds"], [{"instrument": "KURU1.MONUSDC"}])

    def test_renamed_venue_preserves_sampler_and_lookahead_identity(self) -> None:
        midpoint = Midpoint("KURU1.MONUSDC")
        old = "KURU.MONUSDC"
        current = "KURU1.MONUSDC"
        sampler = BookSampler(old)
        lookahead = TradeCountLookahead(midpoint, old, 1)
        current_sampler = BookSampler(current)
        current_lookahead = TradeCountLookahead(midpoint, current, 1)

        for legacy, canonical in [(sampler, current_sampler), (lookahead, current_lookahead)]:
            self.assertEqual(legacy.required_instruments, {current})
            self.assertEqual(legacy.id, canonical.id)
            self.assertEqual(legacy.to_json(), canonical.to_json())

        def spec_json(book, trades):
            return SignalSamplingSpec(
                signals=[midpoint],
                output_signals=[midpoint],
                samplers=[book],
                lookaheads=[trades],
            ).to_json()

        expected = spec_json(current_sampler, current_lookahead)
        self.assertEqual(spec_json(sampler, lookahead), expected)

        class InstrumentMapping(dict):
            @property
            def required_instruments(self):
                return {self["instrument"]}

        self.assertEqual(
            spec_json(
                InstrumentMapping(current_sampler.to_json(), instrument=old),
                InstrumentMapping(current_lookahead.to_json(), instrument=old),
            ),
            expected,
        )

    def test_builtin_signals_declare_required_instruments(self) -> None:
        coinbase = PriceForSize("COINBASE.MONUSD", 10000)
        okx = Midpoint("OKX.MONUSDT")
        kuru_trade = TradeAttrImpulse("KURU1.MONUSDC", "signed_quantity")
        clock = Constant(1.0)
        length = Constant(3.0)

        cases = [
            (coinbase, {"COINBASE.MONUSD"}),
            (Invalid(), set()),
            (okx, {"OKX.MONUSDT"}),
            (BookField("KURU1.MONUSDC", "bid", "price"), {"KURU1.MONUSDC"}),
            (BlockchainAttr("KURU1.MONUSDC", "BlockNumber"), {"KURU1.MONUSDC"}),
            (BlockchainAttr("KURU1.MONUSDC", "TransactionHash"), {"KURU1.MONUSDC"}),
            (kuru_trade, {"KURU1.MONUSDC"}),
            (clock, set()),
            (
                Cond(coinbase, okx, kuru_trade),
                {"COINBASE.MONUSD", "OKX.MONUSDT", "KURU1.MONUSDC"},
            ),
            (
                Expression("a + b", [coinbase, okx]),
                {"COINBASE.MONUSD", "OKX.MONUSDT"},
            ),
            (EMA(coinbase, clock, length), {"COINBASE.MONUSD"}),
            (
                LinearCombination(weights=[0.8, 0.2], signals=[coinbase, okx]),
                {"COINBASE.MONUSD", "OKX.MONUSDT"},
            ),
        ]

        for signal, instruments in cases:
            with self.subTest(signal=signal.name):
                self.assertEqual(signal.required_instruments, instruments)

    def test_generates_signal_sampling_json_from_objects(self) -> None:
        sizes = [1000, 5000, 10000]
        signals = [
            PriceForSize(instrument="COINBASE.MONUSD", target_qty=size)
            for size in sizes
        ]
        samplers = [
            BookSampler(instrument="COINBASE.MONUSD", bbo_price_only=True),
            TradeSampler(instrument="COINBASE.MONUSD", min_quantity=1000),
            ClockSampler(interval_ms=500),
        ]

        spec = SignalSamplingSpec(
            signals=signals,
            samplers=samplers,
            output_signals=signals,
            init_ts=1_699_999_900,
            start_ts=1_700_000_000,
            end_ts=1_700_003_600,
        )

        self.assertEqual(
            json.loads(spec.to_json()),
            {
                "samplers": [
                    {
                        "id": samplers[0].id,
                        "type": "BookSampler",
                        "instrument": "COINBASE.MONUSD",
                        "bbo_price_only": True,
                        "bbo_quantity_only": False,
                        "intra_packet": False,
                    },
                    {
                        "id": samplers[1].id,
                        "type": "TradeSampler",
                        "instrument": "COINBASE.MONUSD",
                        "min_quantity": 1000,
                        "intra_packet": False,
                    },
                    {
                        "id": samplers[2].id,
                        "type": "ClockSampler",
                        "interval_ms": 500,
                    },
                ],
                "signals": [
                    {
                        "id": signals[0].id,
                        "type": "PriceForSize",
                        "instrument": "COINBASE.MONUSD",
                        "target_qty": 1000,
                        "metric": "mean",
                        "invalid_if_out_of_size": True,
                    },
                    {
                        "id": signals[1].id,
                        "type": "PriceForSize",
                        "instrument": "COINBASE.MONUSD",
                        "target_qty": 5000,
                        "metric": "mean",
                        "invalid_if_out_of_size": True,
                    },
                    {
                        "id": signals[2].id,
                        "type": "PriceForSize",
                        "instrument": "COINBASE.MONUSD",
                        "target_qty": 10000,
                        "metric": "mean",
                        "invalid_if_out_of_size": True,
                    },
                ],
                "output_signals": [
                    signals[0].id,
                    signals[1].id,
                    signals[2].id,
                ],
                "feeds": [{"instrument": "COINBASE.MONUSD"}],
                "init_ts": 1_699_999_900,
                "start_ts": 1_700_000_000,
                "end_ts": 1_700_003_600,
            },
        )

    def test_literal_dicts_must_declare_required_instruments(self) -> None:
        signals = [
            {
                "type": "PriceForSize",
                "instrument": "COINBASE.MONUSD",
                "target_qty": size,
            }
            for size in [1000, 5000, 10000]
        ]
        samplers = [
            {
                "type": "BookSampler",
                "instrument": "COINBASE.MONUSD",
                "bbo_price_only": False,
                "bbo_quantity_only": True,
                "intra_packet": False,
            },
            {
                "type": "TradeSampler",
                "instrument": "COINBASE.MONUSD",
                "min_quantity": 1000,
            },
        ]

        spec = SignalSamplingSpec(signals=signals, samplers=samplers, output_signals=[])
        with self.assertRaisesRegex(TypeError, "required_instruments"):
            spec.to_dict()

    def test_generic_signal_and_nested_signal_serialize(self) -> None:
        okx = Midpoint("OKX.MONUSDT")
        coinbase = PriceForSize("COINBASE.MONUSD", 10000)
        kuru = Midpoint("KURU1.MONUSDC")
        linear = LinearCombination(
            weights=[0.75, 0.25],
            signals=[coinbase, kuru],
        )
        custom = Signal(
            name="WeightedFairValue",
            params={"signals": [okx, linear]},
        )

        self.assertEqual(
            custom.required_instruments,
            {"OKX.MONUSDT", "COINBASE.MONUSD", "KURU1.MONUSDC"},
        )
        self.assertEqual(custom.instruments(), custom.required_instruments)
        self.assertEqual(custom.to_json()["signals"], [okx.id, linear.id])

    def test_signal_sampling_expands_nested_signal_dependencies_once(self) -> None:
        coinbase = PriceForSize("COINBASE.MONUSD", 10000)
        okx = Midpoint("OKX.MONUSDT")
        fair_value = LinearCombination(weights=[0.8, 0.2], signals=[coinbase, okx])

        payload = SignalSamplingSpec(
            signals=[fair_value, coinbase],
            output_signals=[fair_value],
            samplers=[ClockSampler(interval_ms=1000)],
        ).to_dict()

        signal_ids = [signal["id"] for signal in payload["signals"]]
        self.assertEqual(signal_ids, [coinbase.id, okx.id, fair_value.id])
        self.assertEqual(payload["signals"][2]["signals"], [coinbase.id, okx.id])
        self.assertEqual(payload["output_signals"], [fair_value.id])
        self.assertEqual(
            payload["feeds"],
            [{"instrument": "COINBASE.MONUSD"}, {"instrument": "OKX.MONUSDT"}],
        )

    def test_signal_sampling_spec_accepts_sampling_name(self) -> None:
        signal = PriceForSize("COINBASE.MONUSD", 10000)

        with TemporaryDirectory() as tmpdir:
            with patch.dict(os.environ, {"SIGNAL_SAMPLING_ROOT": tmpdir}):
                spec = SignalSamplingSpec(
                    name="coinbase_mon_features",
                    signals=[signal],
                    output_signals=[signal],
                    samplers=[
                        BookSampler(
                            instrument="COINBASE.MONUSD",
                            bbo_price_only=True,
                        )
                    ],
                )
                payload = spec.to_dict()

                self.assertEqual(payload["name"], "coinbase_mon_features")
                self.assertNotIn("output_path", payload)
                self.assertEqual(
                    spec.output_path,
                    str(Path(tmpdir) / "coinbase_mon_features" / "samples.csv"),
                )

    def test_signal_sampling_spec_keeps_explicit_output_path_with_sampling_name(self) -> None:
        signal = PriceForSize("COINBASE.MONUSD", 10000)

        spec = SignalSamplingSpec(
            name="coinbase_mon_features",
            signals=[signal],
            output_signals=[signal],
            samplers=[BookSampler(instrument="COINBASE.MONUSD", bbo_price_only=True)],
            output_path="/tmp/explicit_sampling.csv",
        )
        payload = spec.to_dict()

        self.assertEqual(payload["name"], "coinbase_mon_features")
        self.assertEqual(payload["output_path"], "/tmp/explicit_sampling.csv")
        self.assertEqual(spec.output_path, "/tmp/explicit_sampling.csv")

    def test_sampling_data_uses_deterministic_hash_folder_without_name(self) -> None:
        script = """
from pathlib import Path
import os
import sys

output_path = Path(sys.argv[sys.argv.index("--output-path") + 1])
output_path.parent.mkdir(parents=True, exist_ok=True)
count_path = Path(os.environ["COUNT_PATH"])
count = int(count_path.read_text()) if count_path.exists() else 0
count_path.write_text(str(count + 1))
output_path.write_text("timestamp,value\\n1,2\\n")
"""
        with TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            sampling_root = tmp_path / "sampling_runs"
            count_path = tmp_path / "count.txt"
            binary_path = tmp_path / "fake_signal_sampling.py"
            binary_path.write_text(script)
            spec = SignalSamplingSpec(
                signals=[],
                output_signals=[],
                samplers=[],
                start_ts=1,
                end_ts=2,
            )
            env = {
                "COUNT_PATH": count_path,
                "MARKET_DATA_ROOT": tmp_path / "market_data",
                "SIGNAL_SAMPLING_ROOT": sampling_root,
            }
            command = [sys.executable, binary_path]

            first = SignalSampling.run(spec, binary_path=command, env=env)
            output_path = Path(first.args[first.args.index("--output-path") + 1])
            sampling_id = output_path.parent.name

            self.assertRegex(sampling_id, r"^[0-9a-f]{15}$")
            self.assertEqual(output_path, sampling_root / sampling_id / "samples.csv")
            self.assertTrue((sampling_root / sampling_id / "spec.json").exists())
            metadata_path = sampling_root / sampling_id / "sampling_metadata.json"
            metadata = json.loads(metadata_path.read_text())
            self.assertEqual(metadata["sampling_id"], sampling_id)
            self.assertEqual(metadata["output_path"], str(output_path))

            reused = SignalSampling.run(spec, binary_path=command, env=env)
            reused_output_path = Path(
                reused.args[reused.args.index("--output-path") + 1]
            )
            self.assertEqual(count_path.read_text(), "1")
            self.assertEqual(reused_output_path, output_path)
            self.assertIn("reused sampling", reused.stdout)

            changed_spec = SignalSamplingSpec(
                signals=[],
                output_signals=[],
                samplers=[],
                start_ts=1,
                end_ts=3,
            )
            SignalSampling.run(changed_spec, binary_path=command, env=env)
            sampling_dirs = [path for path in sampling_root.iterdir() if path.is_dir()]
            self.assertEqual(len(sampling_dirs), 2)

    def test_signal_sampling_spec_rejects_path_like_sampling_name(self) -> None:
        with self.assertRaisesRegex(ValueError, "single directory name"):
            SignalSamplingSpec(
                name="../coinbase_mon_features",
                signals=[],
                output_signals=[],
                samplers=[],
            )

    def test_kuru_monusdc_bbo_csv_signal_sampling_uses_rust_engine(self) -> None:
        instrument = "KURU1.MONUSDC"
        fields = [
            BookField(instrument, "bid", "price", 0),
            BookField(instrument, "bid", "quantity", 0),
            BookField(instrument, "ask", "price", 0),
            BookField(instrument, "ask", "quantity", 0),
            BlockchainAttr(instrument, "BlockNumber"),
            BlockchainAttr(instrument, "TransactionIndex"),
            BlockchainAttr(instrument, "LogIndex"),
            BlockchainAttr(instrument, "TransactionHash"),
            TradeAttrImpulse(instrument, "price"),
            TradeAttrImpulse(instrument, "signed_quantity"),
        ]
        fixture_stem = "kuru_monusdc_bbo_2026-05-26_000000_000300"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    BookSampler(instrument=instrument, bbo_price_only=True, intra_packet=True),
                    BookSampler(instrument=instrument, bbo_quantity_only=True, intra_packet=True),
                    TradeSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-05-26T00:00:00 GMT",
                end_ts="2026-05-26T00:03:00 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)
            spec_path = output_path.parent / "spec.json"
            metadata_path = output_path.parent / "sampling_metadata.json"
            self.assertFalse(spec_path.exists())
            self.assertFalse(metadata_path.exists())

    def test_named_signal_sampling_writes_under_signal_sampling_root(self) -> None:
        instrument = "KURU1.MONUSDC"
        signal = BookField(instrument, "bid", "price", 0)

        with TemporaryDirectory() as tmpdir:
            sampling_root = Path(tmpdir) / "sampling_runs"
            spec = SignalSamplingSpec(
                name="kuru_bid_price",
                signals=[signal],
                output_signals=[signal],
                samplers=[BookSampler(instrument=instrument, bbo_price_only=True)],
                start_ts="2026-05-26T00:00:00 GMT",
                end_ts="2026-05-26T00:03:00 GMT",
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                    "SIGNAL_SAMPLING_ROOT": sampling_root,
                },
            )

            output_path = sampling_root / "kuru_bid_price" / "samples.csv"
            spec_path = sampling_root / "kuru_bid_price" / "spec.json"
            metadata_path = sampling_root / "kuru_bid_price" / "sampling_metadata.json"
            self.assertTrue(output_path.exists())
            self.assertTrue(spec_path.exists())
            self.assertTrue(metadata_path.exists())
            self.assertIn("best_bid_price_0", output_path.read_text().splitlines()[0])
            self.assertEqual(json.loads(spec_path.read_text())["name"], "kuru_bid_price")
            self.assertEqual(
                json.loads(metadata_path.read_text())["output_path"],
                str(output_path),
            )

    def test_sampling_data_reuses_matching_sampling_metadata(self) -> None:
        script = """
from pathlib import Path
import json
import os
import sys

spec_path = Path(sys.argv[sys.argv.index("--spec") + 1])
spec = json.loads(spec_path.read_text())
output_path = Path(
    spec.get("output_path")
    or Path(os.environ["SIGNAL_SAMPLING_ROOT"]) / spec["name"] / "samples.csv"
)
output_path.parent.mkdir(parents=True, exist_ok=True)
count_path = Path(os.environ["COUNT_PATH"])
count = int(count_path.read_text()) if count_path.exists() else 0
count_path.write_text(str(count + 1))
output_path.write_text("timestamp,value\\n1,2\\n")
"""
        with TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            sampling_root = tmp_path / "sampling_runs"
            count_path = tmp_path / "count.txt"
            binary_path = tmp_path / "fake_signal_sampling.py"
            binary_path.write_text(script)
            spec = SignalSamplingSpec(
                name="cached_sampling",
                signals=[],
                output_signals=[],
                samplers=[],
                start_ts=1,
                end_ts=2,
            )
            env = {
                "COUNT_PATH": count_path,
                "MARKET_DATA_ROOT": tmp_path / "market_data",
                "SIGNAL_SAMPLING_ROOT": sampling_root,
            }
            command = [sys.executable, binary_path]

            SignalSampling.run(spec, binary_path=command, env=env)
            reused = SignalSampling.run(spec, binary_path=command, env=env)

            self.assertEqual(count_path.read_text(), "1")
            self.assertIn("reused sampling", reused.stdout)
            metadata_path = sampling_root / "cached_sampling" / "sampling_metadata.json"
            metadata = json.loads(metadata_path.read_text())
            self.assertEqual(
                set(metadata["hashes"]),
                {"spec", "sampling_params", "binary"},
            )

            changed_env = {**env, "MARKET_DATA_ROOT": tmp_path / "other_market_data"}
            miss_log = io.StringIO()
            with contextlib.redirect_stderr(miss_log):
                SignalSampling.run(spec, binary_path=command, env=changed_env)
            self.assertEqual(count_path.read_text(), "2")
            self.assertIn("sampling env changed: MARKET_DATA_ROOT", miss_log.getvalue())

            binary_path.write_text(f"{script}\n# changed\n")
            miss_log = io.StringIO()
            with contextlib.redirect_stderr(miss_log):
                SignalSampling.run(spec, binary_path=command, env=changed_env)
            self.assertEqual(count_path.read_text(), "3")
            self.assertIn(
                f"binary input file changed: {binary_path.resolve()}",
                miss_log.getvalue(),
            )

    def test_sampling_updates_dependent_signals_before_sampling(self) -> None:
        instrument = "KURU1.MONUSDC"
        mid = Midpoint(instrument)
        mid1 = LinearCombination(weights=[1.0], signals=[mid])

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=[mid1],
                output_signals=[mid, mid1],
                samplers=[BookSampler(instrument=instrument, bbo_price_only=True)],
                start_ts="2026-05-26T00:00:00 GMT",
                end_ts="2026-05-26T00:03:00 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            rows = list(csv.DictReader(output_path.read_text().splitlines()))

        self.assertGreater(len(rows), 0)
        for row in rows:
            self.assertEqual(row[mid.id], row[mid1.id])

    def test_price_for_resting_quantity_csv_signal_sampling_uses_rust_engine(self) -> None:
        instrument = "KURU1.MONUSDC"
        bid_price = BookField(instrument, "bid", "price", 0)
        bid_quantity = BookField(instrument, "bid", "quantity", 0)
        ask_price = BookField(instrument, "ask", "price", 0)
        ask_quantity = BookField(instrument, "ask", "quantity", 0)
        resting_bid = PriceForRestingQuantity(instrument, max_depth_bps=25, metric="bid")
        resting_ask = PriceForRestingQuantity(instrument, max_depth_bps=25, metric="ask")
        resting_mean = PriceForRestingQuantity(instrument, max_depth_bps=25)
        resting_ask_two_levels = PriceForRestingQuantity(
            instrument,
            max_depth_bps=25,
            metric="ask",
            levels=2,
        )
        signals = [
            bid_price,
            bid_quantity,
            ask_price,
            ask_quantity,
            resting_bid,
            resting_ask,
            resting_mean,
            resting_ask_two_levels,
        ]
        fixture_stem = "kuru_monusdc_price_for_resting_quantity_2026-05-26_000000_000005"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=signals,
                output_signals=signals,
                samplers=[
                    BookSampler(instrument=instrument, bbo_price_only=True, intra_packet=True),
                    BookSampler(instrument=instrument, bbo_quantity_only=True, intra_packet=True),
                ],
                start_ts="2026-05-26T00:00:00 GMT",
                end_ts="2026-05-26T00:00:05 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_hyperliquid_mon_bbo_csv_signal_sampling_uses_rust_engine(self) -> None:
        instrument = "HYPERLIQUID.MONUSDCP"
        fields = [
            BookField(instrument, "bid", "price", 0),
            BookField(instrument, "bid", "quantity", 0),
            BookField(instrument, "ask", "price", 0),
            BookField(instrument, "ask", "quantity", 0),
            Midpoint(instrument),
            PriceForNotional(
                instrument, target_notional=1000, invalid_if_out_of_size=True
            ),
            TradeAttrImpulse(instrument, "price"),
            TradeAttrImpulse(instrument, "signed_quantity"),
        ]
        fixture_stem = "hyperliquid_mon_bbo_2026-06-02_165726_165732"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    BookSampler(instrument=instrument, bbo_price_only=True, intra_packet=True),
                    BookSampler(instrument=instrument, bbo_quantity_only=True, intra_packet=True),
                    TradeSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-06-02T16:57:26 GMT",
                end_ts="2026-06-02T16:57:32 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_lighter_mon_bbo_csv_signal_sampling_uses_rust_engine(self) -> None:
        instrument = "LIGHTER.MONUSDCP"
        fields = [
            BookField(instrument, "bid", "price", 0),
            BookField(instrument, "bid", "quantity", 0),
            BookField(instrument, "ask", "price", 0),
            BookField(instrument, "ask", "quantity", 0),
            Midpoint(instrument),
            PriceForNotional(
                instrument, target_notional=1000, invalid_if_out_of_size=True
            ),
            TradeAttrImpulse(instrument, "price"),
            TradeAttrImpulse(instrument, "signed_quantity"),
        ]
        fixture_stem = "lighter_mon_bbo_2026-06-23_142839_142847"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    BookSampler(instrument=instrument, bbo_price_only=True, intra_packet=True),
                    BookSampler(instrument=instrument, bbo_quantity_only=True, intra_packet=True),
                    TradeSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-06-23T14:28:39 GMT",
                end_ts="2026-06-23T14:28:47 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_lighter_mon_bbo_csv_signal_sampling_around_live_timestamp(self) -> None:
        instrument = "LIGHTER.MONUSDCP"
        fields = [
            BookField(instrument, "bid", "price", 0),
            BookField(instrument, "bid", "quantity", 0),
            BookField(instrument, "ask", "price", 0),
            BookField(instrument, "ask", "quantity", 0),
            Midpoint(instrument),
            PriceForNotional(
                instrument, target_notional=1000, invalid_if_out_of_size=True
            ),
            TradeAttrImpulse(instrument, "price"),
            TradeAttrImpulse(instrument, "signed_quantity"),
        ]
        fixture_stem = "lighter_mon_bbo_2026-06-23_143616_143618"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    BookSampler(instrument=instrument, bbo_price_only=True, intra_packet=True),
                    BookSampler(instrument=instrument, bbo_quantity_only=True, intra_packet=True),
                    TradeSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-06-23T14:36:16 GMT",
                end_ts="2026-06-23T14:36:18 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)
            # The receive time of the L2Update whose exchange time is
            # 1782225376789117000, 74ms earlier. Live and replay both stamp
            # off-chain packets with receive time, so a timestamp seen on the
            # live stream has to appear in the sample table.
            self.assertIn("1782225376863303000", output_path.read_text())
            self.assertNotIn("1782225376789117000", output_path.read_text())

    def test_coinbase_monusd_bbo_csv_signal_sampling_uses_rust_engine(self) -> None:
        instrument = "COINBASE.MONUSD"
        fields = [
            BookField(instrument, "bid", "price", 0),
            BookField(instrument, "bid", "quantity", 0),
            BookField(instrument, "ask", "price", 0),
            BookField(instrument, "ask", "quantity", 0),
            Midpoint(instrument),
            PriceForNotional(
                instrument, target_notional=1000, invalid_if_out_of_size=True
            ),
            TradeAttrImpulse(instrument, "side"),
            TradeAttrImpulse(instrument, "price"),
            TradeAttrImpulse(instrument, "signed_quantity"),
        ]
        fixture_stem = "coinbase_monusd_bbo_2026-06-03_094948_094954"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    BookSampler(instrument=instrument, bbo_price_only=True, intra_packet=True),
                    BookSampler(instrument=instrument, bbo_quantity_only=True, intra_packet=True),
                    TradeSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-06-03T09:49:48 GMT",
                end_ts="2026-06-03T09:49:54 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_databento_spy_bbo_and_trades_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "DB.EQUSM.SPY"
        fields = [
            BookField(instrument, "bid", "price", 0),
            BookField(instrument, "bid", "quantity", 0),
            BookField(instrument, "ask", "price", 0),
            BookField(instrument, "ask", "quantity", 0),
            Midpoint(instrument),
            TradeAttrImpulse(instrument, "side"),
            TradeAttrImpulse(instrument, "price"),
            TradeAttrImpulse(instrument, "signed_quantity"),
        ]
        book_price_sampler = BookSampler(
            instrument=instrument,
            bbo_price_only=True,
            intra_packet=True,
        )
        book_quantity_sampler = BookSampler(
            instrument=instrument,
            bbo_quantity_only=True,
            intra_packet=True,
        )
        trade_sampler = TradeSampler(instrument=instrument, intra_packet=True)

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    book_price_sampler,
                    book_quantity_sampler,
                    trade_sampler,
                ],
                start_ts="2026-09-18T14:30:00 GMT",
                end_ts="2026-09-18T14:31:00 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            with output_path.open(encoding="utf-8") as output_file:
                rows = list(csv.DictReader(output_file))

        self.assertGreaterEqual(len(rows), 3000)
        self.assertGreaterEqual(
            sum(
                1
                for row in rows
                if row[book_price_sampler.id] == "1"
                or row[book_quantity_sampler.id] == "1"
            ),
            3000,
        )
        trade_rows = [row for row in rows if row[trade_sampler.id] == "1"]
        self.assertEqual(len(trade_rows), 46)
        self.assertTrue(
            any(float(row["best_bid_price_0"]) > 0 for row in rows),
        )
        self.assertTrue(
            any(float(row["best_ask_price_0"]) > 0 for row in rows),
        )
        self.assertTrue(any(float(row["trade_price"]) > 0 for row in trade_rows))
        self.assertTrue(
            any(abs(float(row["trade_side"])) > 0 for row in trade_rows),
        )
        self.assertTrue(
            any(abs(float(row["trade_signed_quantity"])) > 0 for row in trade_rows),
        )
        self.assertTrue(
            any(float(row["trade_signed_quantity"]) < 0 for row in trade_rows),
        )

    def test_databento_one_share_from_two_datasets(self) -> None:
        """ANT from Nasdaq Basic (`XNAS.DBCMBP1.ANT`, Nasdaq's own best bid and
        ask, recorded from `cmbp-1`) and from EQUS.MINI (`DB.EQUSM.ANT`, a
        composite of smaller venues) over the same five seconds: two
        instruments with their own books and prints. Nasdaq Basic's archive
        also holds the FINRA/Nasdaq TRFs' off-exchange prints, some far from
        the book; `XNAS.DBCMBP1.ANT` carries only Nasdaq's own, like its quotes.
        The segments are synthetic, from
        `tests/fixtures/market_data/db/generate_synthetic.py`."""
        cases = [
            ("XNAS.DBCMBP1.ANT", "databento_xnas_dbcmbp1_ant_bbo_2026-11-23_144500_144505"),
            ("DB.EQUSM.ANT", "databento_equsm_ant_bbo_2026-11-23_144500_144505"),
        ]
        for instrument, fixture_stem in cases:
            with self.subTest(instrument=instrument):
                fields = [
                    BookField(instrument, "bid", "price", 0),
                    BookField(instrument, "bid", "quantity", 0),
                    BookField(instrument, "ask", "quantity", 0),
                    BookField(instrument, "ask", "price", 0),
                    Midpoint(instrument),
                    TradeAttrImpulse(instrument, "signed_quantity"),
                    TradeAttrImpulse(instrument, "price"),
                ]
                with TemporaryDirectory() as tmpdir:
                    output_path = Path(tmpdir) / "samples.csv"
                    spec = SignalSamplingSpec(
                        signals=fields,
                        output_signals=fields,
                        samplers=[
                            BookSampler(instrument=instrument, intra_packet=True),
                            TradeSampler(instrument=instrument, intra_packet=True),
                        ],
                        start_ts="2026-11-23T14:45:00 GMT",
                        end_ts="2026-11-23T14:45:05 GMT",
                        output_path=str(output_path),
                        output_format="csv",
                    )

                    SignalSampling.run(
                        spec,
                        env={"MARKET_DATA_ROOT": self.FIXTURES / "market_data"},
                    )

                    produced = output_path.read_text()
                    self.assertGreaterEqual(len(produced.splitlines()), 201)
                    self.assert_matches_fixture(produced, fixture_stem)

    def test_bybit_mon_bbo_csv_signal_sampling_uses_rust_engine(self) -> None:
        cases = [
            ("BYBIT.MONUSDT", "bybit_spot_monusdt_bbo_2026-06-04_145100_145102"),
            ("BYBIT.MONUSDTP", "bybit_perp_monusdt_bbo_2026-06-04_145100_145102"),
        ]

        for instrument, fixture_stem in cases:
            with self.subTest(instrument=instrument):
                fields = [
                    BookField(instrument, "bid", "price", 0),
                    BookField(instrument, "bid", "quantity", 0),
                    BookField(instrument, "ask", "price", 0),
                    BookField(instrument, "ask", "quantity", 0),
                    Midpoint(instrument),
                    PriceForNotional(
                        instrument, target_notional=1000, invalid_if_out_of_size=True
                    ),
                    TradeAttrImpulse(instrument, "price"),
                    TradeAttrImpulse(instrument, "signed_quantity"),
                ]

                with TemporaryDirectory() as tmpdir:
                    output_path = Path(tmpdir) / "samples.csv"
                    spec = SignalSamplingSpec(
                        signals=fields,
                        output_signals=fields,
                        samplers=[
                            BookSampler(
                                instrument=instrument,
                                bbo_price_only=True,
                                intra_packet=True,
                            ),
                            BookSampler(
                                instrument=instrument,
                                bbo_quantity_only=True,
                                intra_packet=True,
                            ),
                            TradeSampler(instrument=instrument, intra_packet=True),
                        ],
                        start_ts="2026-06-04T14:51:00 GMT",
                        end_ts="2026-06-04T14:51:02 GMT",
                        output_path=str(output_path),
                        output_format="csv",
                    )

                    SignalSampling.run(
                        spec,
                        env={
                            "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                        },
                    )

                    self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_binance_bbo_csv_signal_sampling_uses_rust_engine(self) -> None:
        cases = [
            (
                "BINANCE.BTCUSDT",
                "binance_spot_btcusdt_bbo_2026-06-04_173822_173823",
                "2026-06-04T17:38:22 GMT",
                "2026-06-04T17:38:23 GMT",
            ),
            (
                "BINANCE.MONUSDTP",
                "binance_perp_monusdt_bbo_2026-06-04_181000_181001",
                "2026-06-04T18:10:00 GMT",
                "2026-06-04T18:10:01 GMT",
            ),
        ]

        for instrument, fixture_stem, start_ts, end_ts in cases:
            with self.subTest(instrument=instrument):
                fields = [
                    BookField(instrument, "bid", "price", 0),
                    BookField(instrument, "bid", "quantity", 0),
                    BookField(instrument, "ask", "price", 0),
                    BookField(instrument, "ask", "quantity", 0),
                    Midpoint(instrument),
                    TradeAttrImpulse(instrument, "price"),
                    TradeAttrImpulse(instrument, "signed_quantity"),
                ]

                with TemporaryDirectory() as tmpdir:
                    output_path = Path(tmpdir) / "samples.csv"
                    spec = SignalSamplingSpec(
                        signals=fields,
                        output_signals=fields,
                        samplers=[
                            BookSampler(
                                instrument=instrument,
                                bbo_price_only=True,
                                intra_packet=True,
                            ),
                            BookSampler(
                                instrument=instrument,
                                bbo_quantity_only=True,
                                intra_packet=True,
                            ),
                            TradeSampler(instrument=instrument, intra_packet=True),
                        ],
                        start_ts=start_ts,
                        end_ts=end_ts,
                        output_path=str(output_path),
                        output_format="csv",
                    )

                    SignalSampling.run(
                        spec,
                        env={
                            "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                        },
                    )

                    self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_binance_mon_trade_eop_signal_sampler_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "BINANCE.MONUSDTP"
        bp = BookField(instrument, "bid", "price", 0)
        bq = BookField(instrument, "bid", "quantity", 0)
        aq = BookField(instrument, "ask", "quantity", 0)
        ap = BookField(instrument, "ask", "price", 0)
        sqty = TradeAttrImpulse(instrument, "signed_quantity")
        px = TradeAttrImpulse(instrument, "price")
        sqty_ge_100 = Expression("abs(s0)>=100", [sqty])
        div2 = Expression("s0/2", [sqty])
        lc = LinearCombination(weights=[0.5, 0.5, 100.0], signals=[bp, ap, div2])
        signals = [bp, bq, aq, ap, sqty, px, sqty_ge_100, div2, lc]
        fixture_stem = "binance_perp_monusdt_trade_eop_2026-06-23_090000_090500"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=signals,
                output_signals=signals,
                samplers=[
                    ClockSampler(interval_ms=10_000),
                    TradeSampler(instrument, intra_packet=True),
                    EOPSignalSampler(sqty, 0.000001, "absolute"),
                    EOPSignalSampler(sqty_ge_100, 1.0, "absolute"),
                ],
                start_ts="2026-06-23T09:00:00 GMT",
                end_ts="2026-06-23T09:05:00 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_binance_xaut_price_for_resting_quantity_eop_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "BINANCE.XAUTUSDTP"
        bp0 = BookField(instrument, "bid", "price", 0)
        bq0 = BookField(instrument, "bid", "quantity", 0)
        aq0 = BookField(instrument, "ask", "quantity", 0)
        ap0 = BookField(instrument, "ask", "price", 0)
        bp1 = BookField(instrument, "bid", "price", 1)
        bq1 = BookField(instrument, "bid", "quantity", 1)
        aq1 = BookField(instrument, "ask", "quantity", 1)
        ap1 = BookField(instrument, "ask", "price", 1)
        trade_sqty = TradeAttrImpulse(instrument, "signed_quantity")
        trade_price = TradeAttrImpulse(instrument, "price")
        liquidity_ok = Expression("max(s0+s1,s2+s3)>=10", [bq0, bq1, aq0, aq1])
        pfrq_mean_l1_d25 = PriceForRestingQuantity(
            instrument,
            max_depth_bps=25,
        )
        pfrq_mean_l2_d25 = PriceForRestingQuantity(
            instrument,
            max_depth_bps=25,
            levels=2,
        )
        pfrq_mean_l2_d5 = PriceForRestingQuantity(
            instrument,
            max_depth_bps=5,
            levels=2,
        )
        pfrq_mean_l2_d25_max10 = PriceForRestingQuantity(
            instrument,
            max_depth_bps=25,
            levels=2,
            max_size=10,
        )
        pfrq_bid_l2_d25 = PriceForRestingQuantity(
            instrument,
            max_depth_bps=25,
            metric="bid",
            levels=2,
        )
        pfrq_ask_l2_d25 = PriceForRestingQuantity(
            instrument,
            max_depth_bps=25,
            metric="ask",
            levels=2,
        )
        signals = [
            bp0,
            bq0,
            aq0,
            ap0,
            bp1,
            bq1,
            aq1,
            ap1,
            trade_sqty,
            trade_price,
            liquidity_ok,
            pfrq_mean_l1_d25,
            pfrq_mean_l2_d25,
            pfrq_mean_l2_d5,
            pfrq_mean_l2_d25_max10,
            pfrq_bid_l2_d25,
            pfrq_ask_l2_d25,
        ]
        fixture_stem = (
            "binance_perp_xautusdt_price_for_resting_quantity_"
            "2026-07-11_015500_015633"
        )

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=signals,
                output_signals=signals,
                samplers=[
                    EOPSignalSampler(liquidity_ok, 1, "absolute"),
                ],
                start_ts="2026-07-11T01:55:00 GMT",
                end_ts="2026-07-11T01:56:33 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            output = output_path.read_text()
            lines = output.splitlines()
            self.assertGreaterEqual(len(lines) - 1, 200)
            self.assertIn("EOPSignalSampler:", lines[0])
            self.assert_matches_fixture(output, fixture_stem)

    def test_binance_mon_trade_packet_accumulator_impulse_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "BINANCE.MONUSDTP"
        bp = BookField(instrument, "bid", "price", 0)
        bq = BookField(instrument, "bid", "quantity", 0)
        aq = BookField(instrument, "ask", "quantity", 0)
        ap = BookField(instrument, "ask", "price", 0)
        trade_sqty = TradeAttrImpulse(instrument, "signed_quantity")
        trade_price = TradeAttrImpulse(instrument, "price")
        packet_count = TradePacketAccumulatorImpulse(instrument, "count")
        packet_quantity = TradePacketAccumulatorImpulse(instrument, "quantity")
        packet_sqty = TradePacketAccumulatorImpulse(instrument, "signed_quantity")
        packet_avg_price = TradePacketAccumulatorImpulse(instrument, "average_price")
        signals = [
            bp,
            bq,
            aq,
            ap,
            trade_sqty,
            trade_price,
            packet_count,
            packet_quantity,
            packet_sqty,
            packet_avg_price,
        ]
        fixture_stem = (
            "binance_perp_monusdt_trade_packet_accumulator_impulse_2026-06-23_090000_090500"
        )

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=signals,
                output_signals=signals,
                samplers=[
                    TradeSampler(instrument, intra_packet=True),
                    TradeSampler(instrument, intra_packet=False),
                    EOPSignalSampler(packet_count, 1, "absolute"),
                ],
                start_ts="2026-06-23T09:00:00 GMT",
                end_ts="2026-06-23T09:05:00 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            output = output_path.read_text()
            lines = output.splitlines()
            self.assertGreaterEqual(len(lines) - 1, 200)
            self.assertIn("TradeSampler:", lines[0])
            self.assertEqual(lines[0].count("TradeSampler:"), 2)
            self.assertIn("EOPSignalSampler:", lines[0])
            self.assert_matches_fixture(output, fixture_stem)

    def test_binance_mon_hold_last_trade_price_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "BINANCE.MONUSDTP"
        trade_quantity = TradeAttrImpulse(instrument, "quantity")
        trade_price = TradeAttrImpulse(instrument, "price")
        last_trade_price = Hold(trade_price, trade_quantity)
        clock = ClockSampler(interval_ms=10_000)
        signals = [trade_quantity, trade_price, last_trade_price]
        fixture_stem = "binance_perp_monusdt_hold_trade_price_2026-06-23_090000_090020"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=signals,
                output_signals=signals,
                samplers=[
                    clock,
                    TradeSampler(instrument, intra_packet=True),
                    TradeSampler(instrument, intra_packet=False),
                ],
                start_ts="2026-06-23T09:00:00 GMT",
                end_ts="2026-06-23T09:00:20 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            output = output_path.read_text()
            rows = list(csv.DictReader(io.StringIO(output)))
            self.assertGreaterEqual(len(rows), 10)
            clock_rows = 0
            last_nonzero_trade_price: str | None = None
            for row in rows:
                if row["trade_price"] != "0":
                    last_nonzero_trade_price = row["trade_price"]
                    self.assertEqual(row[last_trade_price.id], row["trade_price"])
                if row[clock.id] == "1":
                    clock_rows += 1
                    self.assertEqual(row["trade_price"], "0")
                    self.assertIsNotNone(last_nonzero_trade_price)
                    self.assertEqual(row[last_trade_price.id], last_nonzero_trade_price)
            self.assertGreater(clock_rows, 0)
            self.assert_matches_fixture(output, fixture_stem)

    def test_binance_mon_accumulator_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "BINANCE.MONUSDTP"
        bp = BookField(instrument, "bid", "price", 0)
        bq = BookField(instrument, "bid", "quantity", 0)
        aq = BookField(instrument, "ask", "quantity", 0)
        ap = BookField(instrument, "ask", "price", 0)
        trade_sqty = TradeAttrImpulse(instrument, "signed_quantity")
        trade_price = TradeAttrImpulse(instrument, "price")
        packet_sqty = TradePacketAccumulatorImpulse(instrument, "signed_quantity")
        accumulator = Accumulator(packet_sqty, packet_sqty)
        signals = [
            bp,
            bq,
            aq,
            ap,
            trade_sqty,
            trade_price,
            packet_sqty,
            accumulator,
        ]
        fixture_stem = "binance_perp_monusdt_accumulator_2026-06-23_090000_090500"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=signals,
                output_signals=signals,
                samplers=[
                    TradeSampler(instrument, intra_packet=True),
                    EOPSignalSampler(accumulator, 1, "relative"),
                ],
                start_ts="2026-06-23T09:00:00 GMT",
                end_ts="2026-06-23T09:05:00 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            output = output_path.read_text()
            lines = output.splitlines()
            self.assertGreaterEqual(len(lines) - 1, 200)
            self.assertIn("TradeSampler:", lines[0])
            self.assertIn("EOPSignalSampler:", lines[0])
            self.assert_matches_fixture(output, fixture_stem)

    def test_binance_mon_lookahead_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "BINANCE.MONUSDTP"
        bp = BookField(instrument, "bid", "price", 0)
        bq = BookField(instrument, "bid", "quantity", 0)
        aq = BookField(instrument, "ask", "quantity", 0)
        ap = BookField(instrument, "ask", "price", 0)
        sqty = TradeAttrImpulse(instrument, "signed_quantity")
        px = TradeAttrImpulse(instrument, "price")
        mid = Midpoint(instrument)
        packet_count = MarketDataCounter(instrument, "packets")
        threshold = Constant(2)
        signals = [bp, bq, aq, ap, sqty, px, mid, packet_count, threshold]
        fixture_stem = "binance_perp_monusdt_lookahead_2026-06-23_090000_090500"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=signals,
                output_signals=[bp, bq, aq, ap, sqty, px, mid, packet_count],
                lookaheads=[
                    TimeLookahead(mid, seconds=1.0),
                    BBOPriceChangeLookahead(
                        mid,
                        instrument,
                        length=5,
                    ),
                    BBOQuantityChangeLookahead(
                        mid,
                        instrument,
                        length=5,
                    ),
                    VolumeLookahead(mid, instrument=instrument, volume=10_000),
                    SignalLookahead(
                        observation_signal=mid,
                        clock_signal=packet_count,
                        threshold_signal=threshold,
                    ),
                ],
                samplers=[
                    ClockSampler(interval_ms=10_000),
                    TradeSampler(instrument, intra_packet=True),
                ],
                start_ts="2026-06-23T09:00:00 GMT",
                end_ts="2026-06-23T09:05:00 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_weth_sampler_lookahead_profile_fixture_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instruments = [
            "BINANCE.ETHUSDTP",
            "BINANCE.ETHUSDT",
            "BYBIT.ETHUSDTP",
            "COINBASE.ETHUSD",
            "OKX.ETHUSDT",
            "OKX.ETHUSDTP",
        ]
        baseline = Midpoint("COINBASE.ETHUSD")
        cumulative_volume = CumulativeTradeVolumeFitSignal(
            "BINANCE.ETHUSDTP"
        ).get_signal()
        samplers = []
        for instrument in instruments:
            samplers.extend(
                [
                    BookSampler(instrument=instrument, bbo_price_only=True, intra_packet=True),
                    TradeSampler(instrument=instrument, intra_packet=False),
                ]
            )
        fixture_stem = (
            "weth_sampler_lookahead_profile_2026-06-29_060000_060100"
        )

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=[baseline],
                output_signals=[],
                lookaheads=[
                    TimeLookahead(baseline, seconds=1.0),
                    TimeLookahead(baseline, seconds=2.0),
                    TimeLookahead(baseline, seconds=4.0),
                    TimeLookahead(baseline, seconds=8.0),
                    TimeLookahead(baseline, seconds=16.0),
                    TradeCountLookahead(
                        baseline,
                        "COINBASE.ETHUSD",
                        length=10,
                    ),
                    VolumeLookahead(
                        baseline,
                        instrument="BINANCE.ETHUSDT",
                        volume=100,
                    ),
                    SignalLookahead(
                        observation_signal=baseline,
                        clock_signal=cumulative_volume,
                        threshold_signal=Constant(10),
                    ),
                    SignalLookahead(
                        observation_signal=baseline,
                        clock_signal=cumulative_volume,
                        threshold_signal=Constant(20),
                    ),
                ],
                samplers=samplers,
                start_ts="2026-06-29T06:00:00 GMT",
                end_ts="2026-06-29T06:01:00 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_binance_mon_volume_and_accumulator_lookahead_match_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "BINANCE.MONUSDTP"
        target_volume = 10_000
        bp = BookField(instrument, "bid", "price", 0)
        bq = BookField(instrument, "bid", "quantity", 0)
        aq = BookField(instrument, "ask", "quantity", 0)
        ap = BookField(instrument, "ask", "price", 0)
        trade_sqty = TradeAttrImpulse(instrument, "signed_quantity")
        trade_price = TradeAttrImpulse(instrument, "price")
        packet_qty = TradePacketAccumulatorImpulse(instrument, "quantity")
        cumulative_qty = Accumulator(packet_qty, packet_qty)
        packet_count = MarketDataCounter(instrument, "packets")
        mid = Midpoint(instrument)
        threshold = Constant(target_volume)
        volume_lookahead = VolumeLookahead(
            packet_count,
            instrument=instrument,
            volume=target_volume,
        )
        accumulator_lookahead = SignalLookahead(
            observation_signal=packet_count,
            clock_signal=cumulative_qty,
            threshold_signal=threshold,
        )
        signals = [
            bp,
            bq,
            aq,
            ap,
            trade_sqty,
            trade_price,
            packet_qty,
            cumulative_qty,
            packet_count,
            mid,
            threshold,
        ]
        fixture_stem = (
            "binance_perp_monusdt_volume_accumulator_lookahead_2026-06-23_090000_090500"
        )

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=signals,
                output_signals=[
                    bp,
                    bq,
                    aq,
                    ap,
                    trade_sqty,
                    trade_price,
                    packet_qty,
                    cumulative_qty,
                    packet_count,
                    mid,
                ],
                lookaheads=[volume_lookahead, accumulator_lookahead],
                samplers=[
                    ClockSampler(interval_ms=1_000),
                    TradeSampler(instrument, intra_packet=False),
                ],
                start_ts="2026-06-23T09:00:00 GMT",
                end_ts="2026-06-23T09:05:00 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            output = output_path.read_text()
            lines = output.splitlines()
            self.assertGreaterEqual(len(lines) - 1, 200)
            rows = list(csv.DictReader(io.StringIO(output)))
            self.assertGreater(sum(row[volume_lookahead.id] != "" for row in rows), 0)
            for row in rows:
                self.assertEqual(
                    row[volume_lookahead.id],
                    row[accumulator_lookahead.id],
                    row["timestamp"],
                )
            self.assert_matches_fixture(output, fixture_stem)

    def test_okx_mon_bbo_csv_signal_sampling_uses_rust_engine(self) -> None:
        cases = [
            (
                "OKX.MONUSDT",
                "okx_spot_monusdt_bbo_2026-06-04_182921_183221",
            ),
            (
                "OKX.MONUSDTP",
                "okx_perp_monusdt_bbo_2026-06-04_182921_183221",
            ),
        ]

        for instrument, fixture_stem in cases:
            with self.subTest(instrument=instrument):
                fields = [
                    BookField(instrument, "bid", "price", 0),
                    BookField(instrument, "bid", "quantity", 0),
                    BookField(instrument, "ask", "price", 0),
                    BookField(instrument, "ask", "quantity", 0),
                    Midpoint(instrument),
                    PriceForNotional(
                        instrument, target_notional=1000, invalid_if_out_of_size=True
                    ),
                    TradeAttrImpulse(instrument, "price"),
                    TradeAttrImpulse(instrument, "signed_quantity"),
                ]

                with TemporaryDirectory() as tmpdir:
                    output_path = Path(tmpdir) / "samples.csv"
                    spec = SignalSamplingSpec(
                        signals=fields,
                        output_signals=fields,
                        samplers=[
                            BookSampler(
                                instrument=instrument,
                                bbo_price_only=True,
                                intra_packet=True,
                            ),
                            BookSampler(
                                instrument=instrument,
                                bbo_quantity_only=True,
                                intra_packet=True,
                            ),
                            TradeSampler(instrument=instrument, intra_packet=True),
                        ],
                        start_ts="2026-06-04T18:29:21 GMT",
                        end_ts="2026-06-04T18:32:21 GMT",
                        output_path=str(output_path),
                        output_format="csv",
                    )

                    SignalSampling.run(
                        spec,
                        env={
                            "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                        },
                    )

                    self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_kuru_monusdc_trade_csv_signal_sampling_uses_rust_engine(self) -> None:
        instrument = "KURU1.MONUSDC"
        fields = [
            BookField(instrument, "bid", "price", 0),
            BookField(instrument, "bid", "quantity", 0),
            BookField(instrument, "ask", "price", 0),
            BookField(instrument, "ask", "quantity", 0),
            BlockchainAttr(instrument, "BlockNumber"),
            BlockchainAttr(instrument, "TransactionIndex"),
            BlockchainAttr(instrument, "LogIndex"),
            BlockchainAttr(instrument, "TransactionHash"),
            TradeAttrImpulse(instrument, "price"),
            TradeAttrImpulse(instrument, "signed_quantity"),
        ]
        fixture_stem = "kuru_monusdc_trade_2026-05-26_000000_000500"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    TradeSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-05-26T00:00:00 GMT",
                end_ts="2026-05-26T00:05:00 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_kuru_monusdc_trade_attr_impulse_csv_signal_sampling_uses_rust_engine(self) -> None:
        instrument = "KURU1.MONUSDC"
        tai = TradeAttrImpulse(instrument, "signed_quantity")
        tai1 = LinearCombination(weights=[1.0], signals=[tai])
        fields = [
            TradeAttrImpulse(instrument, "side"),
            TradeAttrImpulse(instrument, "price"),
            TradeAttrImpulse(instrument, "quantity"),
            tai,
            tai1,
        ]
        fixture_stem = "kuru_monusdc_trade_attr_impulse_2026-05-26_000000_000005"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    BookSampler(instrument=instrument, bbo_price_only=True, intra_packet=True),
                    TradeSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-05-26T00:00:00 GMT",
                end_ts="2026-05-26T00:00:05 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_kuru_monusdc_trade_attr_impulse_and_bbo_sampling_2026_06_21(
        self,
    ) -> None:
        instrument = "KURU1.MONUSDC"
        fields = [
            TradeAttrImpulse(instrument, "side"),
            TradeAttrImpulse(instrument, "price"),
            TradeAttrImpulse(instrument, "quantity"),
            TradeAttrImpulse(instrument, "signed_quantity"),
            BookField(instrument, "bid", "price", 0),
            BookField(instrument, "bid", "quantity", 0),
            BookField(instrument, "ask", "quantity", 0),
            BookField(instrument, "ask", "price", 0),
        ]
        fixture_stem = "kuru_monusdc_trade_attr_bbo_2026-06-21_190000_190030"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    BookSampler(instrument=instrument, bbo_quantity_only=True, intra_packet=True),
                    TradeSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-06-21T19:00:00 GMT",
                end_ts="2026-06-21T19:00:30 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_kuru_monusdc_eop_signal_sampler_csv_signal_sampling_uses_rust_engine(self) -> None:
        instrument = "KURU1.MONUSDC"
        signed_quantity = TradeAttrImpulse(instrument, "signed_quantity")
        price = TradeAttrImpulse(instrument, "price")
        block_number = BlockchainAttr(instrument, "BlockNumber")
        transaction_index = BlockchainAttr(instrument, "TransactionIndex")
        transaction_hash = BlockchainAttr(instrument, "TransactionHash")
        signals = [
            signed_quantity,
            price,
            block_number,
            transaction_index,
            transaction_hash,
        ]
        sampler = EOPSignalSampler(signed_quantity, 5, "absolute")
        fixture_stem = "kuru_monusdc_eop_signal_sampler_2026-05-26_000000_000100"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=signals,
                output_signals=signals,
                samplers=[sampler],
                start_ts="2026-05-26T00:00:00 GMT",
                end_ts="2026-05-26T00:01:00 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_kuru_monusdc_cond_on_trade_attr_impulse_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "KURU1.MONUSDC"
        trade_size = TradeAttrImpulse(instrument, "signed_quantity")
        trade_price = TradeAttrImpulse(instrument, "price")
        is_trade = Cond(
            condition=trade_size,
            signal_if_true=Constant(2.0),
            signal_if_false=Constant(0.0),
        )
        fixture_stem = "kuru_monusdc_cond_trade_attr_impulse_2026-05-26_000000_000005"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=[is_trade, trade_price],
                output_signals=[is_trade, trade_price],
                samplers=[
                    BookSampler(instrument=instrument, bbo_price_only=True, intra_packet=True),
                    TradeSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-05-26T00:00:00 GMT",
                end_ts="2026-05-26T00:00:05 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            header = output_path.read_text().splitlines()[0]
            self.assertIn(is_trade.id, header)
            self.assertIn("trade_price", header)
            self.assertNotIn("trade_signed_quantity", header)
            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_kuru_monusdc_expression_on_trade_attr_impulse_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "KURU1.MONUSDC"
        trade_size = TradeAttrImpulse(instrument, "signed_quantity")
        trade_price = TradeAttrImpulse(instrument, "price")
        is_trade = Expression("!(s0 == 0)", [trade_size])
        arithmetic = Expression("s0+s1-s2+1", [Constant(1.0), Constant(2.0), Constant(3.0)])
        mul_div_neg = Expression("-(s0*s1/s2)", [Constant(2.0), Constant(3.0), Constant(3.0)])
        functions = Expression(
            "min(max(s0,s1,s2), exp(0)+s3, s4)",
            [Constant(1.0), Constant(2.0), Constant(3.0), Constant(1.0), Constant(4.0)],
        )
        comparisons = Expression(
            "(s0>s1)+(s0>=s0)+(s1<s0)+(s1<=s1)+(s0==s0)",
            [Constant(2.0), Constant(1.0)],
        )
        fields = [trade_price, is_trade, arithmetic, mul_div_neg, functions, comparisons]
        fixture_stem = "kuru_monusdc_expression_trade_attr_impulse_2026-05-26_000000_000005"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    BookSampler(instrument=instrument, bbo_price_only=True, intra_packet=True),
                    TradeSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-05-26T00:00:00 GMT",
                end_ts="2026-05-26T00:00:05 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            header = output_path.read_text().splitlines()[0]
            for field in fields:
                if field is trade_price:
                    self.assertIn("trade_price", header)
                else:
                    self.assertIn(field.id, header)
            self.assertNotIn("trade_signed_quantity", header)
            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_kuru_monusdc_ema_trade_price_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "KURU1.MONUSDC"
        trade_price = TradeAttrImpulse(instrument, "price")
        trade_size = TradeAttrImpulse(instrument, "signed_quantity")
        clock = Expression("!(s0 == 0)", [trade_size])
        ema = EMA(input=trade_price, clock=clock, length=Constant(3.0))
        fields = [trade_price, clock, ema]
        fixture_stem = "kuru_monusdc_ema_trade_price_2026-05-26_000000_000005"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    BookSampler(instrument=instrument, bbo_price_only=True, intra_packet=True),
                    TradeSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-05-26T00:00:00 GMT",
                end_ts="2026-05-26T00:00:05 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            header = output_path.read_text().splitlines()[0]
            self.assertIn(ema.id, header)
            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_kuru_monusdc_weighted_ema_trade_price_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "KURU1.MONUSDC"
        trade_price = TradeAttrImpulse(instrument, "price")
        trade_quantity = TradeAttrImpulse(instrument, "quantity")
        clock = Expression("s0 != 0", [trade_quantity])
        weighted_ema = WeightedEMA(
            input=trade_price,
            weight=trade_quantity,
            clock=clock,
            length=Constant(3.0),
        )
        fields = [trade_price, trade_quantity, clock, weighted_ema]
        fixture_stem = "kuru_monusdc_weighted_ema_trade_price_2026-05-26_000000_000005"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    TradeSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-05-26T00:00:00 GMT",
                end_ts="2026-05-26T00:00:05 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            header = output_path.read_text().splitlines()[0]
            self.assertIn(weighted_ema.id, header)
            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_kuru_monusdc_volume_clocked_ema_trade_price_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "KURU1.MONUSDC"
        trade_price = TradeAttrImpulse(instrument, "price")
        trade_quantity = TradeAttrImpulse(instrument, "quantity")
        volume_clocked_ema = VolumeClockedEMA(
            input=trade_price,
            weight=trade_quantity,
            half_life=Constant(1000.0),
        )
        fields = [trade_price, trade_quantity, volume_clocked_ema]
        fixture_stem = "kuru_monusdc_volume_clocked_ema_trade_price_2026-05-26_000000_000005"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    TradeSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-05-26T00:00:00 GMT",
                end_ts="2026-05-26T00:00:05 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            header = output_path.read_text().splitlines()[0]
            self.assertIn(volume_clocked_ema.id, header)
            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_kuru_monusdc_time_clock_and_trade_sampler_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "KURU1.MONUSDC"
        x = TimeClock(1)
        doubled_clock = Expression("s0 * 2", [x])
        accumulator = Accumulator(input_signal=x, snap_signal=x)
        signed_quantity = TradeAttrImpulse(instrument, "signed_quantity")
        fields = [x, doubled_clock, accumulator, signed_quantity]
        fixture_stem = "kuru_monusdc_time_clock_trade_sampler_2026-05-26_000000_000010"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    ClockSampler(500),
                    TradeSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-05-26T00:00:00 GMT",
                end_ts="2026-05-26T00:00:10 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            header = output_path.read_text().splitlines()[0]
            self.assertEqual(
                header.split(",")[3:],
                [x.id, doubled_clock.id, accumulator.id, "trade_signed_quantity"],
            )
            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_binance_mon_accumulator_invalidation_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "BINANCE.MONUSDTP"
        clock = TimeClock(1)
        tick_count = Accumulator(input_signal=clock, snap_signal=clock)
        maybe_invalid = Cond(
            condition=Expression("s0 == 13", [tick_count]),
            signal_if_true=Invalid(),
            signal_if_false=Constant(10.0),
        )
        reset_at_fifteen = Expression("s0 == 15", [tick_count])
        maybe_snap = Cond(Expression("s0 == 13", [tick_count]), Invalid(), clock)
        maybe_reset = Cond(Expression("s0 == 13", [tick_count]), Invalid(), reset_at_fifteen)
        acc_default = Accumulator(input_signal=maybe_invalid, snap_signal=clock)
        acc_no_reset = Accumulator(
            input_signal=maybe_invalid, snap_signal=clock, invalid_as_zero=False
        )
        acc_with_reset = Accumulator(
            input_signal=maybe_invalid,
            snap_signal=clock,
            reset_signal=reset_at_fifteen,
            invalid_as_zero=False,
        )
        bid_price = BookField(instrument, "bid", "price", 0)
        fields = [
            clock,
            tick_count,
            maybe_invalid,
            reset_at_fifteen,
            acc_default,
            acc_no_reset,
            acc_with_reset,
            Accumulator(Constant(10.0), maybe_snap),
            Accumulator(maybe_snap, maybe_snap),
            Accumulator(maybe_snap, maybe_snap, invalid_as_zero=False),
            Accumulator(Constant(10.0), clock, maybe_reset),
            Accumulator(Constant(10.0), clock, maybe_reset, invalid_as_zero=False),
            bid_price,
        ]
        fixture_stem = "binance_perp_monusdt_accumulator_invalidation_2026-06-23_090000_090007"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[ClockSampler(500)],
                start_ts="2026-06-23T09:00:00 GMT",
                end_ts="2026-06-23T09:00:07 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)

    def test_kuru_monusdc_flip_order_created_csv_signal_sampling_uses_rust_engine(
        self,
    ) -> None:
        instrument = "KURU1.MONUSDC"
        fields = [
            BlockchainAttr(instrument, "BlockNumber"),
            BlockchainAttr(instrument, "TransactionIndex"),
            BlockchainAttr(instrument, "LogIndex"),
            BlockchainAttr(instrument, "TransactionHash"),
        ]
        fixture_stem = "kuru_monusdc_flip_order_2026-05-29_170932_170933"

        with TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "samples.csv"
            spec = SignalSamplingSpec(
                signals=fields,
                output_signals=fields,
                samplers=[
                    BookSampler(instrument=instrument, intra_packet=True),
                ],
                start_ts="2026-05-29T17:09:32 GMT",
                end_ts="2026-05-29T17:09:33 GMT",
                output_path=str(output_path),
                output_format="csv",
            )

            SignalSampling.run(
                spec,
                env={
                    "MARKET_DATA_ROOT": self.FIXTURES / "market_data",
                },
            )

            self.assert_matches_fixture(output_path.read_text(), fixture_stem)


if __name__ == "__main__":
    unittest.main()
