from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import sys


def find_repo_root(start: Path) -> Path:
    current = start.resolve()
    for candidate in [current, *current.parents]:
        if (candidate / "src" / "monte" / "strategy" / "simulation.py").exists():
            return candidate
    raise RuntimeError("Run this script from inside the monte repo.")


REPO_ROOT = find_repo_root(Path(__file__))
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from monte.fit_signals import SpreadFilteredMidpointFitSignal  # noqa: E402
from monte.fitting import load_signal  # noqa: E402
from monte.strategy import Quoter, Strategy  # noqa: E402


TARGET_INSTRUMENT = "KURU1.XAUT0USDC"
REFERENCE_INSTRUMENTS = ["OKX.XAUUSDTP", "BINANCE.XAUTUSDTP"]
DEFAULT_VALUATION_PATH = Path(__file__).with_name("kuru_xaut0usdc_valuation.json")
QUANTITIES = [0.002, 0.004]
BASELINE_EDGE_BPS = [2, 4, 6, 8, 10]
MAX_POSITION = 0.016
PROP_SKEW_ENTRY = 0.30
PROP_SKEW_EXIT = 0.15
PROP_MAINTAIN = 0.10
PROP_IMPROVE = 0.20


@dataclass(frozen=True)
class StrategyCaseConfig:
    name: str
    quantity: float
    max_position: float
    baseline_edge_bps: float
    prop_skew_entry: float
    prop_skew_exit: float
    prop_maintain: float
    prop_improve: float


def case_name(quantity: float, edge_bps: int | float) -> str:
    quantity_text = f"{quantity:g}".replace(".", "p")
    edge_text = f"{edge_bps:g}".replace(".", "p")
    return f"qty_{quantity_text}_edge_{edge_text}bps"


CASE_CONFIGS = [
    StrategyCaseConfig(
        name=case_name(quantity, edge_bps),
        quantity=quantity,
        max_position=MAX_POSITION,
        baseline_edge_bps=edge_bps,
        prop_skew_entry=PROP_SKEW_ENTRY,
        prop_skew_exit=PROP_SKEW_EXIT,
        prop_maintain=PROP_MAINTAIN,
        prop_improve=PROP_IMPROVE,
    )
    for quantity in QUANTITIES
    for edge_bps in BASELINE_EDGE_BPS
]


def build_strategy(config: StrategyCaseConfig, valuation_path: Path) -> Strategy:
    valuation = load_signal(valuation_path)
    pnl_valuation = SpreadFilteredMidpointFitSignal(TARGET_INSTRUMENT).get_signal()
    return Strategy(
        actors=[
            Quoter(
                valuation=valuation,
                instrument=TARGET_INSTRUMENT,
                quantity=config.quantity,
                # Full skew and one-sided at MAX_POSITION.
                iterations_widen=config.max_position / config.quantity,
                iterations_max=config.max_position / config.quantity,
                baseline_edge_bps=config.baseline_edge_bps,
                prop_skew_entry=config.prop_skew_entry,
                prop_skew_exit=config.prop_skew_exit,
                prop_maintain=config.prop_maintain,
                prop_improve=config.prop_improve,
                price_change_mode="submit_then_cancel",
                post_only=True,
            )
        ],
        pnl_mark_signal=pnl_valuation,
        pnl_monitor_params={
            "drawdown_reduce": 1_000,
            "drawdown_shutdown": 2_500,
            "pnl_valuation_resume_delay_seconds": 0,
        },
        max_short_position=config.max_position,
        # The valuation walks these books with no depth limit.
        feed_settings={
            instrument: {"max_book_depth_bps": 0} for instrument in REFERENCE_INSTRUMENTS
        },
    )
