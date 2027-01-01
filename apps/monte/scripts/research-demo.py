"""Create four synthetic review folders without external data or simulation jobs."""

from pathlib import Path
from tempfile import mkdtemp

from monte.simulation_research import SimulationResearch

INSTRUMENT = "DEMO.MONUSDC"
DAY = 86_400_000_000_000
START = 1_767_225_600_000_000_000


def example(pnl: int, fills: int, passive: int, rejects: int) -> dict:
    return {
        "pnl": pnl,
        "instr_stats": {
            INSTRUMENT: {
                "num_fills": fills,
                "volume": fills,
                "pass_volume": passive,
                "aggr_volume": fills - passive,
                "num_submit_attempts": 200,
                "num_submit_rejects": rejects,
                "min_position": -3,
                "max_position": 4,
                "ending_position": 0,
            }
        },
    }


def main() -> None:
    root = Path(mkdtemp(prefix="monte-review-"))
    for i, (name, phase, pnl) in enumerate([
        ("01-training", "training", 13),
        ("02-validation", "validation", 11),
        ("03-out-of-sample", "out_of_sample", 7),
        ("04-other", "training", 9),
    ]):
        day = i if i < 3 else 0
        research = SimulationResearch(
            directory=root / name,
            title=f"Demo · {name[3:].replace('-', ' ').capitalize()}",
            hypothesis="Does the variant improve PnL?" if i < 3 else "Does the variant reduce rejects?",
            baseline="Control",
            phase=phase,
            training_end_ns=START + DAY,
            dataset="Synthetic demonstration",
            limitations="Illustrative figures only. No strategy was run.",
        )
        research.publish(
            {
                "start_ns": START + day * DAY,
                "end_ns": START + (day + 1) * DAY,
                "instruments": [INSTRUMENT],
                "strategy_cases": [{"name": "Variant"}, {"name": "Control"}],
            },
            {"strategies": {
                "Variant": example(pnl, 120, 102, 2),
                "Control": example(10, 100, 80, 4),
            }},
        )
    print(root)


if __name__ == "__main__":
    main()
