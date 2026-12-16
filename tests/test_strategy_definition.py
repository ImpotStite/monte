from __future__ import annotations

import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest

from monte.fit_signals import SpreadFilteredMidpointFitSignal
from monte.signal_sampling import SignalSampling, SignalSamplingSpec, TradeSampler
from monte.signals import BookField, LinearCombination, Midpoint, PriceForSize
from monte.strategy import Aggressor, LinearProjector, Quoter, Strategy, StrategyRun, TradingHours


class StrategyDefinitionTests(unittest.TestCase):
    def test_strategy_formulation_from_doc_generates_json(self) -> None:
        instr = "KURU1.MONUSDC"
        coinbase = PriceForSize(instrument="COINBASE.MONUSD", target_qty=10000)
        okx = Midpoint(instrument="OKX.MONUSDT")
        fair_value = LinearCombination(weights=[0.8, 0.2], signals=[coinbase, okx])

        quoter = Quoter(
            valuation=fair_value,
            instrument=instr,
            quantity=1000,
            iterations_widen=100,
            iterations_max=100,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
        )
        aggressor = Aggressor(
            valuation=fair_value,
            instrument=instr,
            quantity=1000,
            iterations_max=100,
            baseline_edge_bps=1,
            prop_skew_entry=0.3,
            prop_skew_exit=0.15,
        )

        strategy = Strategy(
            actors=[quoter, aggressor],
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1500},
        )
        payload = json.loads(strategy.to_json())

        self.assertEqual(
            payload,
            {
                "actors": [
                    {
                        "id": quoter.id,
                        "type": "Quoter",
                        "valuation": fair_value.id,
                        "instrument": instr,
                        "quantity": 1000,
                        "iterations_widen": 100,
                        "iterations_max": 100,
                        "baseline_edge_bps": 2,
                        "prop_skew_entry": 0.5,
                        "prop_skew_exit": 0.25,
                        "prop_maintain": 0.3,
                        "price_change_mode": "cancel_and_submit",
                    },
                    {
                        "id": aggressor.id,
                        "type": "Aggressor",
                        "valuation": fair_value.id,
                        "instrument": instr,
                        "quantity": 1000,
                        "iterations_max": 100,
                        "baseline_edge_bps": 1,
                        "prop_skew_entry": 0.3,
                        "prop_skew_exit": 0.15,
                    },
                ],
                "signals": [
                    {
                        "id": coinbase.id,
                        "type": "PriceForSize",
                        "instrument": "COINBASE.MONUSD",
                        "target_qty": 10000,
                        "metric": "mean",
                        "invalid_if_out_of_size": True,
                    },
                    {
                        "id": okx.id,
                        "type": "Midpoint",
                        "instrument": "OKX.MONUSDT",
                    },
                    {
                        "id": fair_value.id,
                        "type": "LinearCombination",
                        "weights": [0.8, 0.2],
                        "signals": [coinbase.id, okx.id],
                    },
                ],
                "feeds": [
                    {"instrument": "COINBASE.MONUSD"},
                    {"instrument": "KURU1.MONUSDC"},
                    {"instrument": "OKX.MONUSDT"},
                ],
                "pnl_monitor_params": {
                    "drawdown_reduce": 500,
                    "drawdown_shutdown": 1500,
                },
            },
        )

    def test_quoter_options_serialize_only_when_set(self) -> None:
        fair_value = Midpoint("COINBASE.MONUSD")

        def quoter(**options):
            return Quoter(
                valuation=fair_value,
                instrument="KURU1.MONUSDC",
                quantity=1000,
                iterations_widen=100,
                iterations_max=100,
                baseline_edge_bps=2,
                prop_skew_entry=0.5,
                prop_skew_exit=0.25,
                prop_maintain=0.3,
                **options,
            )

        default_quoter = quoter()
        for option, value in [("post_only", True), ("prop_improve", 0.5)]:
            with self.subTest(option=option):
                configured = quoter(**{option: value})
                self.assertNotIn(option, default_quoter.to_json())
                self.assertEqual(configured.to_json()[option], value)
                self.assertNotEqual(default_quoter.id, configured.id)

    def test_quoter_levels_serialize_only_when_set(self) -> None:
        params = {
            "valuation": Midpoint("COINBASE.MONUSD"),
            "instrument": "KURU1.MONUSDC",
            "quantity": 1000,
            "iterations_widen": 100,
            "iterations_max": 100,
            "baseline_edge_bps": 2,
            "prop_skew_entry": 0.5,
            "prop_skew_exit": 0.25,
            "prop_maintain": 0.3,
        }
        default_quoter = Quoter(**params)
        depth_quoter = Quoter(num_levels=3, level_spacing=0.00002, **params)

        self.assertNotIn("num_levels", default_quoter.to_json())
        self.assertNotIn("level_spacing", default_quoter.to_json())
        self.assertEqual(depth_quoter.to_json()["num_levels"], 3)
        self.assertEqual(depth_quoter.to_json()["level_spacing"], 0.00002)
        self.assertNotEqual(default_quoter.id, depth_quoter.id)
        with self.assertRaisesRegex(ValueError, "level_spacing is required"):
            Quoter(num_levels=3, **params)
        with self.assertRaisesRegex(ValueError, "modify is not supported"):
            Quoter(
                num_levels=3,
                level_spacing=0.00002,
                price_change_mode="modify",
                **params,
            )
        with self.assertRaisesRegex(ValueError, "positive integer"):
            Quoter(num_levels=0, **params)

    def test_quoter_side_valuations_serialize_only_when_set_and_bring_their_signals(
        self,
    ) -> None:
        fair_value = Midpoint("COINBASE.MONUSD")
        okx = Midpoint("OKX.MONUSDT")
        ask_valuation = LinearCombination(weights=[0.5, 0.5], signals=[fair_value, okx])
        params = {
            "valuation": fair_value,
            "instrument": "KURU1.MONUSDC",
            "quantity": 1000,
            "iterations_widen": 100,
            "iterations_max": 100,
            "baseline_edge_bps": 2,
            "prop_skew_entry": 0.5,
            "prop_skew_exit": 0.25,
            "prop_maintain": 0.3,
        }
        default_quoter = Quoter(**params)
        quoter = Quoter(ask_valuation=ask_valuation, **params)

        self.assertNotIn("bid_valuation", default_quoter.to_json())
        self.assertNotIn("ask_valuation", default_quoter.to_json())
        self.assertNotIn("bid_valuation", quoter.to_json())
        self.assertEqual(quoter.to_json()["ask_valuation"], ask_valuation.id)
        self.assertNotEqual(default_quoter.id, quoter.id)

        strategy = Strategy(
            actors=[quoter],
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1500},
        )
        payload = json.loads(strategy.to_json())
        self.assertEqual(
            {signal["id"] for signal in payload["signals"]},
            {fair_value.id, okx.id, ask_valuation.id},
        )
        self.assertIn({"instrument": "OKX.MONUSDT"}, payload["feeds"])

    def test_feed_settings_serialize_only_when_set(self) -> None:
        valuation = Midpoint("COINBASE.MONUSD")
        quoter = Quoter(
            valuation=valuation,
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_widen=100,
            iterations_max=100,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
        )

        plain = Strategy(actors=[quoter], pnl_monitor_params={}).to_dict()
        self.assertNotIn("feed_settings", plain)

        configured = Strategy(
            actors=[quoter],
            pnl_monitor_params={},
            feed_settings={"COINBASE.MONUSD": {"max_book_depth_bps": 0}},
        ).to_dict()

        self.assertEqual(
            configured["feed_settings"],
            {"COINBASE.MONUSD": {"max_book_depth_bps": 0}},
        )
        # The feeds themselves stay generated, carrying no settings.
        self.assertEqual(
            configured["feeds"],
            [{"instrument": "COINBASE.MONUSD"}, {"instrument": "KURU1.MONUSDC"}],
        )

    def test_max_order_price_deviation_bps_serializes_only_when_set(self) -> None:
        valuation = Midpoint("COINBASE.MONUSD")
        quoter = Quoter(
            valuation=valuation,
            instrument="KURU.MONUSDC",
            quantity=1000,
            iterations_widen=100,
            iterations_max=100,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
        )

        plain = Strategy(actors=[quoter], pnl_monitor_params={}).to_dict()
        self.assertNotIn("max_order_price_deviation_bps", plain)

        configured = Strategy(
            actors=[quoter],
            pnl_monitor_params={},
            max_order_price_deviation_bps={"KURU.MONUSDC": 500},
        ).to_dict()

        self.assertEqual(
            configured["max_order_price_deviation_bps"],
            {"KURU1.MONUSDC": 500},
        )

    def test_trading_hours_serialize_only_when_set(self) -> None:
        quoter = Quoter(
            valuation=Midpoint("COINBASE.MONUSD"),
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_widen=100,
            iterations_max=100,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
        )
        self.assertNotIn(
            "trading_hours", Strategy(actors=[quoter], pnl_monitor_params={}).to_dict()
        )

        every_day = Strategy(
            actors=[quoter],
            pnl_monitor_params={},
            trading_hours=TradingHours("America/New_York", "09:00", "16:00"),
        ).to_dict()
        self.assertEqual(
            every_day["trading_hours"],
            {"time_zone": "America/New_York", "start": "09:00", "end": "16:00"},
        )
        weekdays = Strategy(
            actors=[quoter],
            pnl_monitor_params={},
            trading_hours=TradingHours(
                "Europe/London", "22:00:30", "02:00", days=("Mon", "Fri")
            ),
        ).to_dict()
        self.assertEqual(
            weekdays["trading_hours"],
            {
                "time_zone": "Europe/London",
                "start": "22:00:30",
                "end": "02:00",
                "days": ["Mon", "Fri"],
            },
        )

    def test_trading_hours_reject_invalid_values(self) -> None:
        for kwargs, message in [
            ({"time_zone": "Eastern"}, "IANA time zone"),
            ({"start": "9:00"}, "start must be a 24-hour local time"),
            ({"end": "24:00"}, "end must be a 24-hour local time"),
            ({"start": "16:00", "end": "16:00:00"}, "start and end must differ"),
            ({"days": ()}, "at least one day"),
            ({"days": "Mon"}, "at least one day"),
            ({"days": ("Monday",)}, "days must be among"),
        ]:
            arguments = {
                "time_zone": "America/New_York",
                "start": "09:00",
                "end": "16:00",
                **kwargs,
            }
            with self.subTest(kwargs=kwargs):
                with self.assertRaisesRegex(ValueError, message):
                    TradingHours(**arguments)

    def test_actor_ids_are_deterministic(self) -> None:
        valuation = Midpoint("OKX.MONUSDT")
        first = Quoter(
            valuation=valuation,
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_widen=100,
            iterations_max=100,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
        )
        second = Quoter(
            valuation=valuation,
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_widen=100,
            iterations_max=100,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
        )
        different = Quoter(
            valuation=valuation,
            instrument="KURU1.MONUSDC",
            quantity=2000,
            iterations_widen=50,
            iterations_max=50,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
        )
        different_mode = Quoter(
            valuation=valuation,
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_widen=100,
            iterations_max=100,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
            price_change_mode="modify",
        )

        self.assertEqual(first.id, second.id)
        self.assertNotEqual(first.id, different.id)
        self.assertNotEqual(first.id, different_mode.id)
        self.assertTrue(first.id.startswith("Quoter:"))

    def test_linear_projector_serializes_once_for_global_position_actor(self) -> None:
        valuation = Midpoint("OKX.MONUSDT")
        projector = LinearProjector(
            instruments=["KURU1.MONUSDC", "EXCH.BIGMONUSD"],
            weights=[1, 100],
        )
        same_projector = LinearProjector(
            instruments=["KURU1.MONUSDC", "EXCH.BIGMONUSD"],
            weights=[1, 100],
        )
        quoter = Quoter(
            valuation=valuation,
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_widen=100,
            iterations_max=100,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
            global_iterations_widen=10,
            global_iterations_max=10,
            prop_skew_global_entry=1,
            prop_skew_global_exit=0.5,
            global_position_projector=projector,
        )

        payload = Strategy(
            actors=[quoter],
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1500},
            global_position_projectors=[same_projector],
        ).to_dict()

        self.assertEqual(projector.id, same_projector.id)
        self.assertEqual(
            payload["global_position_projectors"],
            [
                {
                    "id": projector.id,
                    "type": "LinearProjector",
                    "instruments": ["KURU1.MONUSDC", "EXCH.BIGMONUSD"],
                    "weights": [1, 100],
                }
            ],
        )
        self.assertEqual(payload["actors"][0]["global_position_projector"], projector.id)
        self.assertEqual(
            payload["actors"][0]["global_position_projector_output_index"],
            0,
        )

    def test_iteration_limits_are_checked_and_serialized(self) -> None:
        projector = LinearProjector(["KURU1.MONUSDC", "EXCH.BIGMONUSD"], [1, 100])
        base = {
            "valuation": Midpoint("COINBASE.MONUSD"),
            "instrument": "KURU1.MONUSDC",
            "quantity": 1000,
            "iterations_widen": 2,
            "iterations_max": 4,
            "baseline_edge_bps": 2,
            "prop_skew_entry": 0.5,
            "prop_skew_exit": 0.25,
            "prop_maintain": 0.3,
        }
        global_params = {
            "global_iterations_widen": 1,
            "global_iterations_max": 3,
            "prop_skew_global_entry": 0.2,
            "prop_skew_global_exit": 0.1,
            "global_position_projector": projector,
        }

        quoter = Quoter(**base, **global_params).to_json()
        # Widens default to 0 and are written only when set.
        self.assertNotIn("prop_skew_entry_widen", quoter)
        self.assertNotIn("prop_skew_global_entry_widen", quoter)
        self.assertEqual(
            (quoter["global_iterations_widen"], quoter["global_iterations_max"]), (1, 3)
        )
        widened = Quoter(
            **base,
            **global_params,
            prop_skew_entry_widen=0.5,
            prop_skew_global_entry_widen=0.25,
        ).to_json()
        self.assertEqual(widened["prop_skew_entry_widen"], 0.5)
        self.assertEqual(widened["prop_skew_global_entry_widen"], 0.25)
        self.assertNotIn("global_iterations_widen", Quoter(**base).to_json())
        # Equal thresholds are allowed: the old max_position behavior.
        Quoter(**{**base, "iterations_widen": 4})

        for changes, message in [
            ({"iterations_max": 1}, "^iterations_max must be at least iterations_widen"),
            ({"iterations_widen": 0}, "^iterations_widen must be positive"),
            ({"prop_skew_entry_widen": -0.1}, "^prop_skew_entry_widen must be"),
            ({"quantity": 0}, "^quantity must be positive"),
            (
                {**global_params, "global_iterations_max": 0.5},
                "^global_iterations_max must be at least global_iterations_widen",
            ),
            (
                {**global_params, "prop_skew_global_entry_widen": -0.1},
                "^prop_skew_global_entry_widen must be",
            ),
            (
                {**global_params, "global_iterations_widen": None},
                "requires global_iterations_widen",
            ),
        ]:
            with self.subTest(changes=changes):
                with self.assertRaisesRegex(ValueError, message):
                    Quoter(**{**base, **changes})

        aggressor = {
            key: value
            for key, value in base.items()
            if key not in ("iterations_widen", "prop_maintain")
        }
        self.assertEqual(Aggressor(**aggressor).to_json()["iterations_max"], 4)
        self.assertNotIn("iterations_widen", Aggressor(**aggressor).to_json())
        with self.assertRaises(TypeError):
            Aggressor(**aggressor, iterations_widen=2)
        with self.assertRaisesRegex(ValueError, "^iterations_max must be positive"):
            Aggressor(**{**aggressor, "iterations_max": 0})

        # The in-flight limits default to iterations_max and are written only
        # when set, so an Aggressor without them keeps its id.
        plain = Aggressor(**aggressor).to_json()
        self.assertNotIn("iterations_max_with_inflights", plain)
        self.assertNotIn("global_iterations_max_with_inflights", plain)
        global_aggressor = {
            key: value
            for key, value in global_params.items()
            if key != "global_iterations_widen"
        }
        buffered = Aggressor(
            **aggressor,
            **global_aggressor,
            iterations_max_with_inflights=6,
            global_iterations_max_with_inflights=4,
        ).to_json()
        self.assertEqual(buffered["iterations_max_with_inflights"], 6)
        self.assertEqual(buffered["global_iterations_max_with_inflights"], 4)
        unbuffered = Aggressor(**aggressor, **global_aggressor).to_json()
        self.assertNotEqual(buffered["id"], unbuffered["id"])
        for changes, message in [
            (
                {"iterations_max_with_inflights": 3},
                "^iterations_max_with_inflights must be at least iterations_max",
            ),
            (
                {**global_aggressor, "global_iterations_max_with_inflights": 2},
                "^global_iterations_max_with_inflights must be at least global_iterations_max",
            ),
            (
                {"global_iterations_max_with_inflights": 4},
                "require global_position_projector",
            ),
        ]:
            with self.subTest(changes=changes):
                with self.assertRaisesRegex(ValueError, message):
                    Aggressor(**{**aggressor, **changes})

    def test_actor_global_position_params_require_projector(self) -> None:
        with self.assertRaisesRegex(ValueError, "global_position_projector"):
            Quoter(
                valuation=Midpoint("OKX.MONUSDT"),
                instrument="KURU1.MONUSDC",
                quantity=1000,
                iterations_widen=100,
                iterations_max=100,
                baseline_edge_bps=2,
                prop_skew_entry=0.5,
                prop_skew_exit=0.25,
                prop_maintain=0.3,
                global_iterations_widen=10,
                global_iterations_max=10,
            )

    def test_strategy_signals_are_derived_from_actor_dependencies(self) -> None:
        midpoint = Midpoint("OKX.MONUSDT")
        quoter = Quoter(
            valuation=midpoint,
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_widen=100,
            iterations_max=100,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
        )

        payload = Strategy(
            actors=[quoter],
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1500},
            max_short_position=10_000,
        ).to_dict()

        self.assertEqual([signal["id"] for signal in payload["signals"]], [midpoint.id])
        self.assertEqual(
            payload["feeds"],
            [{"instrument": "KURU1.MONUSDC"}, {"instrument": "OKX.MONUSDT"}],
        )
        self.assertEqual(payload["actors"][0]["valuation"], midpoint.id)
        # Where a run starts belongs to the run, not the strategy.
        self.assertNotIn("starting_position", payload)
        self.assertNotIn("starting_positions", payload)
        self.assertEqual(payload["max_short_position"], 10_000)
        self.assertNotIn("init_ts", payload)
        self.assertNotIn("start_ts", payload)
        self.assertNotIn("end_ts", payload)

    def test_strategy_pnl_mark_signal_adds_signal_closure_and_feeds(self) -> None:
        actor_valuation = Midpoint("OKX.MONUSDT")
        pnl_mark_signal = SpreadFilteredMidpointFitSignal("COINBASE.MONUSDC").get_signal()
        quoter = Quoter(
            valuation=actor_valuation,
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_widen=100,
            iterations_max=100,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
        )

        payload = Strategy(
            actors=[quoter],
            pnl_mark_signal=pnl_mark_signal,
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1500},
        ).to_dict()

        signal_ids = {signal["id"] for signal in payload["signals"]}
        self.assertEqual(payload["pnl_mark_signal"], pnl_mark_signal.id)
        self.assertIn(actor_valuation.id, signal_ids)
        self.assertTrue({signal.id for signal in pnl_mark_signal.closure()} <= signal_ids)
        self.assertEqual(
            payload["feeds"],
            [
                {"instrument": "COINBASE.MONUSDC"},
                {"instrument": "KURU1.MONUSDC"},
                {"instrument": "OKX.MONUSDT"},
            ],
        )

    def test_strategy_pnl_mark_signal_map_adds_all_signal_closures(self) -> None:
        actor_valuation = Midpoint("OKX.MONUSDT")
        kuru_pnl = SpreadFilteredMidpointFitSignal("COINBASE.MONUSDC").get_signal()
        crystal_pnl = Midpoint("CRYSTAL.MONUSDC")
        quoter = Quoter(
            valuation=actor_valuation,
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_widen=100,
            iterations_max=100,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
        )

        payload = Strategy(
            actors=[quoter],
            pnl_mark_signal={
                "KURU1.MONUSDC": kuru_pnl,
                "CRYSTAL.MONUSDC": crystal_pnl,
            },
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1500},
        ).to_dict()

        signal_ids = {signal["id"] for signal in payload["signals"]}
        self.assertEqual(
            payload["pnl_mark_signal"],
            {
                "KURU1.MONUSDC": kuru_pnl.id,
                "CRYSTAL.MONUSDC": crystal_pnl.id,
            },
        )
        self.assertTrue({signal.id for signal in kuru_pnl.closure()} <= signal_ids)
        self.assertIn(crystal_pnl.id, signal_ids)
        self.assertEqual(
            payload["feeds"],
            [
                {"instrument": "COINBASE.MONUSDC"},
                {"instrument": "CRYSTAL.MONUSDC"},
                {"instrument": "KURU1.MONUSDC"},
                {"instrument": "OKX.MONUSDT"},
            ],
        )

    def test_strategy_run_wraps_strategy_with_window(self) -> None:
        midpoint = Midpoint("OKX.MONUSDT")
        quoter = Quoter(
            valuation=midpoint,
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_widen=100,
            iterations_max=100,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
        )
        strategy = Strategy(
            actors=[quoter],
            pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1500},
        )

        payload = StrategyRun(
            strategy=strategy,
            init_ts="2026-06-03T09:00:00 GMT",
            start_ts="2026-06-03T09:49:48 GMT",
            end_ts="2026-06-03T09:49:58 GMT",
        ).to_dict()

        self.assertEqual(payload["init_ts"], "2026-06-03T09:00:00 GMT")
        self.assertEqual(payload["start_ts"], "2026-06-03T09:49:48 GMT")
        self.assertEqual(payload["end_ts"], "2026-06-03T09:49:58 GMT")
        self.assertEqual(payload["strategy"]["actors"][0]["valuation"], midpoint.id)
        self.assertNotIn("init_ts", payload["strategy"])

    def test_feed_settings_policy_fields_serialize_and_validate_on_strategy_and_sampling(
        self,
    ) -> None:
        valuation = Midpoint("BINANCE.MONUSDTP")
        quoter = Quoter(
            valuation=valuation,
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_widen=100,
            iterations_max=100,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
        )
        valid_settings = {
            "BINANCE.MONUSDTP": {
                "max_book_depth_bps": 500,
                "archive_source": "external",
                "archive_channel": "bbo",
                "seeding_mode": "immediate",
                "trades_lead_the_book": False,
                "caps_book_depth": False,
            },
            "KURU.MONUSDC": {
                "seeding_mode": "wait_for_snapshot",
                "trades_lead_the_book": None,
            },
        }
        expected_serialized = {
            "BINANCE.MONUSDTP": {
                "max_book_depth_bps": 500,
                "archive_source": "external",
                "archive_channel": "bbo",
                "seeding_mode": "immediate",
                "trades_lead_the_book": False,
                "caps_book_depth": False,
            },
            "KURU1.MONUSDC": {
                "seeding_mode": "wait_for_snapshot",
            },
        }

        strategy_dict = Strategy(
            actors=[quoter],
            pnl_monitor_params={},
            feed_settings=valid_settings,
        ).to_dict()
        self.assertEqual(strategy_dict["feed_settings"], expected_serialized)

        sampling_dict = SignalSamplingSpec(
            signals=[valuation],
            samplers=[TradeSampler("BINANCE.MONUSDTP")],
            output_signals=[valuation],
            feed_settings=valid_settings,
        ).to_dict()
        self.assertEqual(sampling_dict["feed_settings"], expected_serialized)

        bad_cases = [
            {"BINANCE.MONUSDTP": {"channel": "bbo"}},
            {"BINANCE.MONUSDTP": {"archive_source": "native", "archive_channel": "bbo"}},
            {"BINANCE.MONUSDTP": {"archive_channel": "_bbo"}},
            {"BINANCE.MONUSDTP": {"archive_source": "invalid"}},
            {"BINANCE.MONUSDTP": {"seeding_mode": "fast"}},
            {"BINANCE.MONUSDTP": {"seeding_mode": 1}},
            {"BINANCE.MONUSDTP": {"trades_lead_the_book": 0}},
            {"BINANCE.MONUSDTP": {"caps_book_depth": "false"}},
            {"BINANCE.MONUSDTP": {"max_book_depth_bps": -1}},
            {"BINANCE.MONUSDTP": {"max_book_depth_bps": True}},
            {"BINANCE.MONUSDTP": {"max_book_depth_bps": float("nan")}},
            {"BINANCE.MONUSDTP": {"max_book_depth_bps": float("inf")}},
            {"": {"seeding_mode": "immediate"}},
        ]
        for bad in bad_cases:
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    Strategy(actors=[quoter], pnl_monitor_params={}, feed_settings=bad)
                with self.assertRaises(ValueError):
                    SignalSamplingSpec(
                        signals=[valuation],
                        samplers=[TradeSampler("BINANCE.MONUSDTP")],
                        output_signals=[valuation],
                        feed_settings=bad,
                    )

    def test_signal_sampling_feed_settings_trades_lead_the_book_parity(self) -> None:
        if shutil.which("cargo") is None:
            self.skipTest("cargo is required to run signal_sampling")
        fixture_root = Path(__file__).parent / "fixtures/market_data"
        bid_qty = BookField("BINANCE.MONUSDTP", "bid", "quantity", 0)
        ask_qty = BookField("BINANCE.MONUSDTP", "ask", "quantity", 0)
        signals = [bid_qty, ask_qty]
        window = {
            "init_ts": 1796396390000000000,
            "start_ts": 1796396400000000000,
            "end_ts": 1796396460000000000,
        }
        with TemporaryDirectory() as tmpdir:
            default_out = Path(tmpdir) / "default.csv"
            override_out = Path(tmpdir) / "override.csv"
            SignalSampling.run(
                SignalSamplingSpec(
                    signals=signals,
                    samplers=[TradeSampler("BINANCE.MONUSDTP")],
                    output_signals=signals,
                    output_path=default_out,
                    output_format="csv",
                    **window,
                ),
                env={"MARKET_DATA_ROOT": fixture_root},
            )
            SignalSampling.run(
                SignalSamplingSpec(
                    signals=signals,
                    samplers=[TradeSampler("BINANCE.MONUSDTP")],
                    output_signals=signals,
                    output_path=override_out,
                    output_format="csv",
                    feed_settings={
                        "BINANCE.MONUSDTP": {
                            "seeding_mode": "immediate",
                            "trades_lead_the_book": False,
                            "caps_book_depth": False,
                        }
                    },
                    **window,
                ),
                env={"MARKET_DATA_ROOT": fixture_root},
            )
            default_csv = default_out.read_text(encoding="utf-8")
            override_csv = override_out.read_text(encoding="utf-8")
            self.assertGreater(len(default_csv.splitlines()), 2)
            # Disabling trades_lead_the_book leaves touch quantities untouched on trade prints.
            self.assertNotEqual(default_csv, override_csv)


if __name__ == "__main__":
    unittest.main()
