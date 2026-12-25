import unittest

from monte.signals import EWCovariance, Midpoint, TimeClock, deserialize_signal_closure


class EWCovarianceTests(unittest.TestCase):
    def setUp(self):
        self.x = Midpoint("BINANCE.BTCUSDTP")
        self.y = Midpoint("HYPERLIQUID.MONUSDCP")
        self.clock = TimeClock(1.0)

    def test_ids_and_round_trip(self):
        args = (self.x, self.y, self.clock)
        default = EWCovariance(*args)
        self.assertEqual(default.id, EWCovariance(
            *args, output="beta", half_life_s=300, min_samples=10,
            min_var=1e-12, demean=True, min_w_sum=0,
        ).id)
        variants = [
            default, EWCovariance(self.y, self.x, self.clock),
            EWCovariance(self.x, self.y, TimeClock(2.0)),
            *(EWCovariance(*args, output=k) for k in ("corr", "cov", "residual", "r2")),
            EWCovariance(*args, half_life_s=60),
            EWCovariance(*args, min_samples=20),
            EWCovariance(*args, min_var=0),
            EWCovariance(*args, demean=False),
            EWCovariance(*args, min_w_sum=5),
        ]
        self.assertEqual(len({s.id for s in variants}), len(variants))
        for signal in variants:
            restored = deserialize_signal_closure([s.to_json() for s in signal.closure()])
            self.assertEqual(restored[signal.id], signal)
            self.assertEqual(signal.required_instruments, {"BINANCE.BTCUSDTP", "HYPERLIQUID.MONUSDCP"})

    def test_invalid_dependencies(self):
        for name in ("x", "y", "clock"):
            args = dict(x=self.x, y=self.y, clock=self.clock)
            args[name] = None
            with self.subTest(name=name), self.assertRaisesRegex(TypeError, name):
                EWCovariance(**args)

    def test_invalid_parameters(self):
        for key, values in {
            "output": ["invalid", ["beta"]],
            "half_life_s": [0, -5, True, float("nan")],
            "min_samples": [1, True, 2.5],
            "min_var": [-1e-6, False, float("inf")],
            "demean": ["false", 0],
            "min_w_sum": [-1, float("inf"), True],
        }.items():
            for value in values:
                with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, key):
                    EWCovariance(self.x, self.y, self.clock, **{key: value})
