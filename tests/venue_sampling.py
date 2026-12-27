"""Shared replay and best bid and ask checks for recorded venue fixtures."""

from __future__ import annotations

import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    BookSampler,
    Sampler,
    SignalSampling,
    SignalSamplingSpec,
    TradeSampler,
)
from monte.signals import BookField, Microprice, Signal, TradeAttrImpulse
from tests.signal_sampling_fixture import assert_matches_fixture

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"
MARKET_DATA_ROOT = FIXTURES_DIR / "market_data"


def book_level_fields(instrument: str, level: int = 0) -> tuple[Signal, ...]:
    """Return both sides of one book level in fixture column order."""
    return (
        BookField(instrument, "bid", "price", level),
        BookField(instrument, "bid", "quantity", level),
        BookField(instrument, "ask", "quantity", level),
        BookField(instrument, "ask", "price", level),
    )


def trade_fields(instrument: str) -> tuple[Signal, Signal]:
    return (
        TradeAttrImpulse(instrument, "signed_quantity"),
        TradeAttrImpulse(instrument, "price"),
    )


def replay_book(
    test: unittest.TestCase,
    instrument: str,
    start_ns: int,
    end_ns: int,
    *,
    samplers: list[Sampler],
    min_rows: int,
    extra_signals: tuple[Signal, ...] = (),
    init_ns: int | None = None,
    market_data_root: Path = MARKET_DATA_ROOT,
    feed_settings: dict | None = None,
) -> tuple[str, list[dict[str, str]]]:
    """Replay twice and validate the top of the book before checking the fixture."""
    signals = [*book_level_fields(instrument), *extra_signals]

    def sample(path: Path) -> str:
        spec = SignalSamplingSpec(
            signals=signals,
            output_signals=signals,
            samplers=samplers,
            init_ts=init_ns,
            start_ts=start_ns,
            end_ts=end_ns,
            output_path=str(path),
            output_format="csv",
            feed_settings=feed_settings,
        )
        SignalSampling.run(spec, env={"MARKET_DATA_ROOT": str(market_data_root)})
        return path.read_text(encoding="utf-8")

    with TemporaryDirectory() as tmp:
        produced = sample(Path(tmp) / "run1.csv")
        test.assertEqual(produced, sample(Path(tmp) / "run2.csv"))

    rows = list(csv.DictReader(produced.splitlines()))
    test.assertGreaterEqual(len(rows), min_rows, f"{instrument} needs >= {min_rows} rows")
    for row in rows:
        bid = float(row["best_bid_price_0"])
        ask = float(row["best_ask_price_0"])
        test.assertGreater(bid, 0.0)
        test.assertGreater(ask, bid, f"{instrument} crossed/locked at {row['timestamp']}")
        test.assertGreater(float(row["best_bid_quantity_0"]), 0.0)
        test.assertGreater(float(row["best_ask_quantity_0"]), 0.0)
    return produced, rows


def assert_trade_sampling(
    test: unittest.TestCase,
    instrument: str,
    start_ns: int,
    end_ns: int,
    fixture_name: str,
    *,
    intra_packet: bool = False,
    init_ns: int | None = None,
    feed_settings: dict | None = None,
) -> None:
    produced, rows = replay_book(
        test,
        instrument,
        start_ns,
        end_ns,
        samplers=[TradeSampler(instrument, intra_packet=intra_packet)],
        extra_signals=trade_fields(instrument),
        min_rows=200,
        init_ns=init_ns,
        feed_settings=feed_settings,
    )
    has_buy = has_sell = False
    for row in rows:
        quantity = float(row["trade_signed_quantity"])
        test.assertGreater(float(row["trade_price"]), 0.0)
        test.assertNotEqual(quantity, 0.0)
        if quantity > 0.0:
            has_buy = True
        else:
            has_sell = True
    test.assertTrue(has_buy, f"{instrument} missing buy trades")
    test.assertTrue(has_sell, f"{instrument} missing sell trades")
    assert_matches_fixture(test, produced, FIXTURES_DIR / fixture_name)


def assert_book_and_trade_sampling(
    test: unittest.TestCase,
    instrument: str,
    start_ns: int,
    end_ns: int,
    fixture_name: str,
    *,
    min_rows: int,
    min_trades: int,
) -> None:
    produced, rows = replay_book(
        test,
        instrument,
        start_ns,
        end_ns,
        samplers=[BookSampler(instrument), TradeSampler(instrument)],
        extra_signals=(Microprice(instrument, exclude_own_orders=True), *trade_fields(instrument)),
        min_rows=min_rows,
    )
    trade_rows = 0
    for row in rows:
        if float(row["trade_signed_quantity"]) != 0.0:
            trade_rows += 1
            test.assertGreater(float(row["trade_price"]), 0.0)
    test.assertGreaterEqual(
        trade_rows, min_trades, f"{instrument} needs >= {min_trades} trade rows"
    )
    assert_matches_fixture(test, produced, FIXTURES_DIR / fixture_name)
