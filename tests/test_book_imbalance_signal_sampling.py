"""Sample top-of-book imbalance, microprice, and trade flow imbalance.

Runs on synthetic Binance MON/USDT perpetual data. `TopOfBookImbalanceFitSignal`
and `MicropriceFitSignal` read the best level; `TradeFlowImbalanceFitSignal`
averages trade side weighted by quantity, bias-corrected, with a half-life of
50,000 MON of traded volume. Prices print in ticks of 0.00001, since sample tables print six
decimals and the microprice on a $0.02 instrument moves by fractions of a tick.
Rows come from every trade, and from every packet where the imbalance has moved
by at least 0.5 since the last such row.
"""
import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.fit_signals import (
    MicropriceFitSignal,
    TopOfBookImbalanceFitSignal,
    TradeFlowImbalanceFitSignal,
)
from monte.signal_sampling import (
    EOPSignalSampler, SignalSampling, SignalSamplingSpec, TradeSampler,
)
from monte.signals import BookField, Expression, Midpoint, TradeAttrImpulse
from tests.signal_sampling_fixture import assert_matches_fixture, trades_lead

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures"
STEM = "binance_perp_monusdt_book_imbalance_2026-06-23_090000_090500"
INSTRUMENT = "BINANCE.MONUSDTP"

BID = BookField(INSTRUMENT, "bid", "price", 0)
BID_QUANTITY = BookField(INSTRUMENT, "bid", "quantity", 0)
ASK_QUANTITY = BookField(INSTRUMENT, "ask", "quantity", 0)
ASK = BookField(INSTRUMENT, "ask", "price", 0)
TOP_IMBALANCE = TopOfBookImbalanceFitSignal(INSTRUMENT).get_signal()
MIDPOINT_TICKS = Expression("s0 * 100000", [Midpoint(INSTRUMENT)])
MICROPRICE_TICKS = Expression(
    "s0 * 100000", [MicropriceFitSignal(INSTRUMENT).get_signal()]
)
TRADE_FLOW = TradeFlowImbalanceFitSignal(INSTRUMENT, 50_000).get_signal()


def sampling_spec(output_path):
    fields = [
        BID,
        BID_QUANTITY,
        ASK_QUANTITY,
        ASK,
        TradeAttrImpulse(INSTRUMENT, "signed_quantity"),
        TradeAttrImpulse(INSTRUMENT, "price"),
        TOP_IMBALANCE,
        MIDPOINT_TICKS,
        MICROPRICE_TICKS,
        TRADE_FLOW,
    ]
    return SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[
            TradeSampler(instrument=INSTRUMENT),
            EOPSignalSampler(TOP_IMBALANCE, 0.5, "relative"),
        ],
        start_ts="2026-06-23T09:00:00 GMT",
        end_ts="2026-06-23T09:05:00 GMT",
        feed_settings=trades_lead(INSTRUMENT),
        output_path=str(output_path),
        output_format="csv",
    )


class BookImbalanceSignalSamplingTests(unittest.TestCase):
    def test_book_imbalance_sampling(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "samples.csv"
            SignalSampling.run(
                sampling_spec(output),
                env={"MARKET_DATA_ROOT": FIXTURES / "market_data"},
            )
            expected = FIXTURES / f"{STEM}.csv"
            assert_matches_fixture(self, output.read_text(), expected)

    def test_fixture_values_match_their_definitions(self):
        with (FIXTURES / f"{STEM}.csv").open() as handle:
            rows = list(csv.DictReader(handle))
        self.assertGreaterEqual(len(rows), 200)

        columns = {
            BID.id: "best_bid_price_0",
            BID_QUANTITY.id: "best_bid_quantity_0",
            ASK_QUANTITY.id: "best_ask_quantity_0",
            ASK.id: "best_ask_price_0",
        }

        def number(row, signal):
            value = row[columns.get(signal.id, signal.id)]
            return float(value) if value not in ("", "nan") else None

        flow_signs = set()
        for row in rows:
            flow = number(row, TRADE_FLOW)
            if flow is not None:
                self.assertTrue(-1 <= flow <= 1)
                flow_signs.add(flow > 0)

            bid, ask = number(row, BID), number(row, ASK)
            bid_quantity = number(row, BID_QUANTITY)
            ask_quantity = number(row, ASK_QUANTITY)
            imbalance = number(row, TOP_IMBALANCE)
            microprice = number(row, MICROPRICE_TICKS)
            usable = (
                None not in (bid, ask, bid_quantity, ask_quantity)
                and min(bid, ask, bid_quantity, ask_quantity) > 0
                and bid <= ask
            )
            if not usable:
                # An empty side or a crossed book invalidates both signals.
                self.assertIsNone(imbalance, row)
                self.assertIsNone(microprice, row)
                continue
            self.assertAlmostEqual(
                imbalance,
                (bid_quantity - ask_quantity) / (bid_quantity + ask_quantity),
                places=5,
            )
            # The microprice sits between the best prices, on the side of the
            # midpoint with less resting quantity.
            midpoint = number(row, MIDPOINT_TICKS)
            self.assertLessEqual(bid * 100000, microprice + 1e-6)
            self.assertLessEqual(microprice, ask * 100000 + 1e-6)
            self.assertAlmostEqual(
                microprice - midpoint,
                imbalance * (ask - bid) * 100000 / 2,
                places=5,
            )
        # The window has both net buying and net selling.
        self.assertEqual(flow_signs, {True, False})


if __name__ == "__main__":
    unittest.main()
