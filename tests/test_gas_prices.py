"""`scripts/simulation/gas_prices.py`, without a network."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import unittest
from unittest import mock

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/simulation/gas_prices.py"


def load():
    spec = importlib.util.spec_from_file_location("gas_prices", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class GasPricesTests(unittest.TestCase):
    def setUp(self) -> None:
        self.script = load()

    def test_finds_a_past_block_without_reading_the_oldest(self) -> None:
        latest = 1_000_000

        def read(number):
            number = latest if number == "latest" else number
            self.assertGreater(number, 500_000, "a public RPC may have dropped it")
            # Blocks every 12 s, with 1 s of jitter.
            return number, (12 * number + number % 2, 7)

        wanted = 12 * 900_000
        block = self.script.first_block_from(read, wanted)
        self.assertLessEqual(abs(read(block)[1][0] - wanted), 12)
        with self.assertRaises(ValueError):
            self.script.first_block_from(read, 12 * latest + 100)

    def test_each_step_takes_its_median_fee_or_the_one_before(self) -> None:
        gwei = 10**9
        blocks = [(99, 50 * gwei), (100, 1 * gwei), (150, 9 * gwei), (199, 2 * gwei), (300, 4 * gwei)]
        self.assertEqual(
            self.script.base_fees_gwei(blocks, [100, 200, 300]), [2.0, 2.0, 4.0]
        )
        with self.assertRaises(RuntimeError):
            self.script.base_fees_gwei(blocks, [0, 50, 100])

    def test_token_price_never_comes_from_the_future(self) -> None:
        points = [{"timestamp": t, "price": p} for t, p in [(3590, 10.0), (7210, 20.0)]]
        answer = {"coins": {"coingecko:monad": {"prices": points}}}
        with mock.patch.object(self.script, "fetch_json", return_value=answer):
            self.assertEqual(
                self.script.token_prices("monad", [3600, 7200, 10800], 3600),
                [10.0, 10.0, 20.0],
            )
            with self.assertRaises(RuntimeError):
                self.script.token_prices("monad", [0, 3600], 3600)


if __name__ == "__main__":
    unittest.main()
