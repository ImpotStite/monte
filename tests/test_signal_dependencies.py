import unittest

from monte.signals import (
    Accumulator,
    Aggregate,
    BollingerBand,
    RollingRank,
    BookField,
    Cond,
    Constant,
    EMA,
    EWCovariance,
    Expression,
    Hold,
    ImpliedApy,
    RealizedApy,
    LinearCombination,
    Midpoint,
    PreviousPacket,
    PriceForNotional,
    PriceForRestingQuantity,
    PriceForSize,
    Signal,
    TimeClock,
    TreeEnsemble,
    VolumeClockedEMA,
    WeightedEMA,
    deserialize_signal,
)


class SignalDependencyTests(unittest.TestCase):
    def test_exclude_own_orders_is_a_different_signal_only_when_set(self) -> None:
        name = "BINANCE.BTCUSDTP"
        for plain, excluding in (
            (Midpoint(name), Midpoint(name, exclude_own_orders=True)),
            (
                BookField(name, "bid", "price"),
                BookField(name, "bid", "price", exclude_own_orders=True),
            ),
            (PriceForSize(name, 1), PriceForSize(name, 1, exclude_own_orders=True)),
            (PriceForNotional(name, 1000), PriceForNotional(name, 1000, exclude_own_orders=True)),
            (
                PriceForRestingQuantity(name, 25),
                PriceForRestingQuantity(name, 25, exclude_own_orders=True),
            ),
        ):
            with self.subTest(signal=plain.name):
                # Left out when unset, so existing signal IDs stay the same.
                self.assertNotIn("exclude_own_orders", plain.params)
                self.assertIs(excluding.params["exclude_own_orders"], True)
                self.assertNotEqual(plain.id, excluding.id)
                self.assertEqual(
                    deserialize_signal(excluding.id, [excluding.to_json()]), excluding
                )

        with self.assertRaisesRegex(ValueError, "'price' and 'quantity' only"):
            BookField(name, "bid", "near_price", exclude_own_orders=True)

    def test_dependencies_require_signal_instances(self) -> None:
        price = Midpoint("KURU2.MONUSDC")
        clock = TimeClock(1)
        length = Constant(10)
        weight = Constant(2)
        signals = [
            Accumulator(price, clock, clock),
            Aggregate(price, "sum", clock),
            Hold(price, clock),
            PreviousPacket(price),
            Cond(clock, price, weight),
            EMA(price, clock, length),
            EWCovariance(price, weight, clock),
            WeightedEMA(price, weight, clock, length),
            BollingerBand(price, clock, length, weight, "upper"),
            BollingerBand(price, clock, length, weight, "percent_b", min_std=weight),
            RollingRank(price, clock, 20),
            VolumeClockedEMA(price, weight, length),
            ImpliedApy(price, expiry_s=1_900_000_000),
            RealizedApy(price, window_s=604_800, min_window_s=3_600),
            Expression("s0 + s1", [price, weight]),
            LinearCombination([1, 2], [price, weight]),
            TreeEnsemble([price, weight], trees=[], clock=clock),
        ]
        for signal in signals:
            with self.subTest(signal=signal.name):
                specs = [s.to_json() for s in signal.closure()]
                self.assertEqual(deserialize_signal(signal.id, specs), signal)

            for field, value in signal.params.items():
                if isinstance(value, Signal):
                    invalid = value.to_json()
                    message = rf"{field} must be a Signal"
                elif field == "signals":
                    invalid = [price, weight.to_json()]
                    message = r"signals\[1\] must be a Signal"
                else:
                    continue
                with self.subTest(signal=signal.name, field=field):
                    with self.assertRaisesRegex(TypeError, message):
                        type(signal)(**{**signal.params, field: invalid})

    def test_rejects_mappings_in_place_of_signal_sequences(self) -> None:
        for signals in ({}, {"price": Constant(1)}):
            with self.subTest(signals=signals):
                with self.assertRaisesRegex(TypeError, "signals must be a sequence"):
                    Expression("s0", signals)
                with self.assertRaisesRegex(TypeError, "signals must be a sequence"):
                    LinearCombination([1] * len(signals), signals)

    def test_only_optional_dependencies_accept_none(self) -> None:
        price = Midpoint("KURU2.MONUSDC")
        clock = TimeClock(1)
        self.assertIsNone(Accumulator(price, clock, None).reset_signal)
        self.assertIsNone(Aggregate(price, "sum", None).sample_signal)
        with self.assertRaisesRegex(TypeError, "clock must be a Signal"):
            EMA(price, None, Constant(10))
