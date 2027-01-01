"""Run a batch of strategies across multiple simulator scenarios and compare results."""

from __future__ import annotations

from dataclasses import dataclass, replace
import hashlib
import json
import math
import os
from pathlib import Path
import re
from typing import Any, Literal, Mapping, Sequence, get_args
import warnings

from .simulation import (
    JsonObject,
    SimulationBatchResult,
    SimulationCase,
    SimulationOutput,
    SimulatorConfig,
    SimulatorConfigInput,
    StrategySimulationBatch,
)

StressMetric = Literal["pnl", "pnl_after_gas", "pnl_all_in"]

_TIE_EPS = 1e-12
#: What the summary reports outside ``pnl`` and counts in ``pnl_all_in``.
_BESIDE_PNL = (
    "maker_rewards_quote",
    "holder_rewards_quote",
    "gas_quote",
    "order_quota_quote",
)
_SAFE_SEGMENT_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _safe_dir_segment(name: str, used_lower: set[str]) -> str:
    """Turn an arbitrary scenario name into a case-insensitively unique directory name."""
    cleaned = _SAFE_SEGMENT_RE.sub("_", name.strip()).strip("._-")
    if not cleaned:
        cleaned = "scenario"
    # Append a short hash if the name was sanitized or collides case-insensitively
    # so names like "a/b" vs "a_b" or "Slow" vs "slow" never collide on any OS.
    candidate = cleaned
    if candidate != name or candidate.lower() in used_lower:
        digest = hashlib.sha256(name.encode("utf-8")).hexdigest()[:8]
        candidate = f"{cleaned}_{digest}"
    suffix = 2
    while candidate.lower() in used_lower:
        candidate = f"{cleaned}_{suffix}"
        suffix += 1
    used_lower.add(candidate.lower())
    return candidate


def _expanded_case_name(strategy_name: str, scenario_name: str) -> str:
    return f"{strategy_name} [{scenario_name}]"


def _normalize_simulators(
    scenario_name: str, simulator: SimulatorConfigInput
) -> tuple[SimulatorConfig, ...]:
    if isinstance(simulator, SimulatorConfig):
        return (simulator,)
    items = tuple(simulator)
    if not items:
        raise ValueError(f"scenario {scenario_name!r} requires at least one simulator")
    return items


def _pnl_mark_signature(case: SimulationCase) -> str:
    mark = case.strategy.to_dict().get("pnl_mark_signal")
    return json.dumps(mark, sort_keys=True)


def _extract_metric(
    summary: Mapping[str, Any],
    metric: StressMetric,
    strategy: str,
    scenario: str,
) -> float:
    raw = summary.get(metric)
    if raw is None and metric == "pnl_all_in":
        # Falling back to ``pnl`` is right only when nothing was left out of it.
        left_out = [name for name in _BESIDE_PNL if name in summary]
        if left_out:
            raise ValueError(
                f"strategy {strategy!r} under scenario {scenario!r} reports "
                f"{', '.join(left_out)} but no pnl_all_in; run it again with a Monte "
                "version that reports pnl_all_in"
            )
    if raw is None and metric != "pnl":
        raw = summary.get("pnl")
    if isinstance(raw, bool) or not isinstance(raw, (int, float)) or not math.isfinite(raw):
        raise ValueError(
            f"strategy {strategy!r} under scenario {scenario!r} has invalid {metric}: {raw!r}"
        )
    return float(raw)


def _check_metric(metric: str | None) -> None:
    if metric is not None and metric not in get_args(StressMetric):
        raise ValueError(
            f"metric must be one of {', '.join(get_args(StressMetric))}, not {metric!r}"
        )


@dataclass(frozen=True)
class StrategyStressRow:
    """Sensitivity summary for one strategy across all scenarios."""

    strategy: str
    base_pnl: float
    min_pnl: float
    min_scenario: str
    max_pnl: float
    max_scenario: str
    sign_changes: bool
    wins: int
    scenario_count: int
    worst_gap_to_best: float
    worst_gap_scenario: str


@dataclass(frozen=True)
class StressReport:
    """Cross-scenario comparison of a strategy batch."""

    base: str
    scenarios: tuple[str, ...]
    strategies: tuple[str, ...]
    metric: StressMetric
    rows: tuple[StrategyStressRow, ...]
    winners_by_scenario: Mapping[str, tuple[str, ...]]
    consistent_winner: str | None
    summaries: Mapping[str, Mapping[str, JsonObject]]
    outputs: Mapping[str, Mapping[str, SimulationOutput]] | None = None
    batch_result: SimulationBatchResult | None = None

    @classmethod
    def from_summaries(
        cls,
        summaries: Mapping[str, Mapping[str, JsonObject]],
        *,
        base: str,
        scenarios: Sequence[str] | None = None,
        strategies: Sequence[str] | None = None,
        outputs: Mapping[str, Mapping[str, SimulationOutput]] | None = None,
        batch_result: SimulationBatchResult | None = None,
        metric: StressMetric | None = None,
    ) -> StressReport:
        _check_metric(metric)
        strategy_names = tuple(strategies) if strategies is not None else tuple(summaries.keys())
        if not strategy_names:
            raise ValueError("stress report requires at least one strategy")

        if scenarios is not None:
            scenario_names = tuple(scenarios)
        else:
            first_strategy = summaries[strategy_names[0]]
            scenario_names = tuple(first_strategy.keys())
        if not scenario_names:
            raise ValueError("stress report requires at least one scenario")
        if base not in scenario_names:
            raise ValueError(f"base scenario {base!r} is not in scenarios {list(scenario_names)}")

        for strategy in strategy_names:
            if strategy not in summaries:
                raise ValueError(f"missing summaries for strategy {strategy!r}")
            for scenario in scenario_names:
                if scenario not in summaries[strategy]:
                    raise ValueError(
                        f"missing summary for strategy {strategy!r} under scenario {scenario!r}"
                    )

        if metric is None:
            has_gas = any(
                summaries[strategy][scenario].get("pnl_after_gas") is not None
                for strategy in strategy_names
                for scenario in scenario_names
            )
            metric = "pnl_after_gas" if has_gas else "pnl"

        pnls: dict[str, dict[str, float]] = {}
        for strategy in strategy_names:
            pnls[strategy] = {}
            for scenario in scenario_names:
                pnls[strategy][scenario] = _extract_metric(
                    summaries[strategy][scenario], metric, strategy, scenario
                )

        best_by_scenario: dict[str, float] = {}
        winners_by_scenario: dict[str, tuple[str, ...]] = {}
        for scenario in scenario_names:
            best = max(pnls[strategy][scenario] for strategy in strategy_names)
            best_by_scenario[scenario] = best
            winners_by_scenario[scenario] = tuple(
                strategy
                for strategy in strategy_names
                if abs(pnls[strategy][scenario] - best) <= _TIE_EPS
            )

        rows: list[StrategyStressRow] = []
        for strategy in strategy_names:
            values = pnls[strategy]
            min_scenario = min(scenario_names, key=lambda s: values[s])
            max_scenario = max(scenario_names, key=lambda s: values[s])
            min_pnl = values[min_scenario]
            max_pnl = values[max_scenario]
            wins = sum(1 for s in scenario_names if strategy in winners_by_scenario[s])

            worst_gap = -1.0
            worst_gap_scenario = scenario_names[0]
            for scenario in scenario_names:
                gap = max(0.0, best_by_scenario[scenario] - values[scenario])
                if gap <= _TIE_EPS:
                    gap = 0.0
                if gap > worst_gap:
                    worst_gap = gap
                    worst_gap_scenario = scenario

            rows.append(
                StrategyStressRow(
                    strategy=strategy,
                    base_pnl=values[base],
                    min_pnl=min_pnl,
                    min_scenario=min_scenario,
                    max_pnl=max_pnl,
                    max_scenario=max_scenario,
                    sign_changes=(min_pnl < 0.0 < max_pnl),
                    wins=wins,
                    scenario_count=len(scenario_names),
                    worst_gap_to_best=worst_gap,
                    worst_gap_scenario=worst_gap_scenario,
                )
            )

        all_scenario_winners = [
            row.strategy for row in rows if row.wins == len(scenario_names)
        ]
        consistent_winner = (
            all_scenario_winners[0] if len(all_scenario_winners) == 1 else None
        )

        frozen_summaries = {
            strategy: {scenario: dict(summaries[strategy][scenario]) for scenario in scenario_names}
            for strategy in strategy_names
        }
        return cls(
            base=base,
            scenarios=scenario_names,
            strategies=strategy_names,
            metric=metric,
            rows=tuple(rows),
            winners_by_scenario=winners_by_scenario,
            consistent_winner=consistent_winner,
            summaries=frozen_summaries,
            outputs=outputs,
            batch_result=batch_result,
        )

    def _not_counted(self) -> list[str]:
        """The summary amounts that ``metric`` leaves out."""
        counted: tuple[str, ...] = ()
        if self.metric == "pnl_all_in":
            counted = _BESIDE_PNL
        elif self.metric == "pnl_after_gas":
            counted = ("gas_quote",)
        reported = [s for by_scenario in self.summaries.values() for s in by_scenario.values()]
        return [
            name
            for name in _BESIDE_PNL
            if name not in counted and any(summary.get(name) for summary in reported)
        ]

    def table(self) -> str:
        """Render a plain-text comparison table and winner summary."""
        headers = (
            "Strategy",
            f"Base ({self.base})",
            "Min",
            "Max",
            "Sign?",
            "Wins",
            "Worst gap to best",
        )
        formatted_rows: list[tuple[str, ...]] = []
        for row in self.rows:
            formatted_rows.append(
                (
                    row.strategy,
                    f"{row.base_pnl:+.4f}",
                    f"{row.min_pnl:+.4f} ({row.min_scenario})",
                    f"{row.max_pnl:+.4f} ({row.max_scenario})",
                    "yes" if row.sign_changes else "no",
                    f"{row.wins}/{row.scenario_count}",
                    f"{row.worst_gap_to_best:.4f} ({row.worst_gap_scenario})",
                )
            )

        widths = [
            max(len(headers[i]), *(len(r[i]) for r in formatted_rows))
            for i in range(len(headers))
        ]
        right_align = {1, 5}

        def fmt_row(cells: Sequence[str]) -> str:
            parts = [
                cells[i].rjust(widths[i]) if i in right_align else cells[i].ljust(widths[i])
                for i in range(len(cells))
            ]
            return "  ".join(parts).rstrip()

        lines = [
            f"Metric: {self.metric} ({len(self.scenarios)} scenarios, base={self.base})",
            fmt_row(headers),
            fmt_row(["-" * w for w in widths]),
            *(fmt_row(r) for r in formatted_rows),
        ]

        if len(self.strategies) > 1:
            every_winners = [r.strategy for r in self.rows if r.wins == len(self.scenarios)]
            if len(every_winners) == 1:
                lines.append(
                    f"Winner: {every_winners[0]} wins every scenario "
                    f"({len(self.scenarios)}/{len(self.scenarios)})."
                )
            elif len(every_winners) > 1:
                tied = ", ".join(every_winners)
                lines.append(
                    f"Winner: {tied} tie for best in every scenario "
                    f"({len(self.scenarios)}/{len(self.scenarios)})."
                )
            else:
                best_gap = min(r.worst_gap_to_best for r in self.rows)
                safest = [
                    r.strategy
                    for r in self.rows
                    if abs(r.worst_gap_to_best - best_gap) <= _TIE_EPS
                ]
                lines.append(
                    "Winner: no single strategy wins every scenario "
                    f"(smallest worst gap: {', '.join(safest)} at {best_gap:.4f})."
                )
        not_counted = self._not_counted()
        if not_counted:
            lines.append(
                f"Not counted in {self.metric}: {', '.join(not_counted)}. "
                'Set metric="pnl_all_in" to include them.'
            )
        return "\n".join(lines)


def _is_same_or_within(path: Path, other: Path) -> bool:
    p = Path(os.path.normcase(str(path.resolve())))
    o = Path(os.path.normcase(str(other.resolve())))
    return p == o or o in p.parents


def _paths_overlap(a: Path, b: Path) -> bool:
    return _is_same_or_within(a, b) or _is_same_or_within(b, a)


def _is_disk_root(path: Path) -> bool:
    resolved = path.resolve()
    return resolved == resolved.parent


@dataclass(frozen=True)
class StressTest:
    """Run every strategy in a batch under each named simulator scenario in one batch."""

    batch: StrategySimulationBatch
    scenarios: Mapping[str, SimulatorConfigInput]
    base: str | None = None
    config_json: Path | None = None
    output_dir: Path | str | None = None
    #: What to rank by. ``None`` uses ``pnl_after_gas`` when a summary has it,
    #: else ``pnl``. ``"pnl_all_in"`` also counts the rewards and order quota
    #: the batch asks for.
    metric: StressMetric | None = None

    def __post_init__(self) -> None:
        _check_metric(self.metric)
        if not self.batch.cases:
            raise ValueError("stress test requires at least one strategy case")
        seen_names: set[str] = set()
        for case in self.batch.cases:
            if not case.name:
                raise ValueError("stress test strategy case names cannot be empty")
            if case.name in seen_names:
                raise ValueError(f"duplicate strategy case name {case.name!r}")
            seen_names.add(case.name)
            if case.simulator is not None:
                raise ValueError(
                    f"strategy case {case.name!r} already sets a simulator; "
                    "remove per-case simulators before passing the batch to StressTest"
                )
        if not self.scenarios:
            raise ValueError("stress test requires at least one scenario")
        for name, sim in self.scenarios.items():
            if not name:
                raise ValueError("scenario names cannot be empty")
            _normalize_simulators(name, sim)
        resolved_base = self.base if self.base is not None else next(iter(self.scenarios))
        if resolved_base not in self.scenarios:
            raise ValueError(
                f"base scenario {resolved_base!r} is not in scenarios {list(self.scenarios)}"
            )
        expanded_names: set[str] = set()
        for case in self.batch.cases:
            for scenario_name in self.scenarios:
                expanded = _expanded_case_name(case.name, scenario_name)
                if expanded in expanded_names:
                    raise ValueError(f"ambiguous expanded case name {expanded!r}")
                expanded_names.add(expanded)
        object.__setattr__(self, "base", resolved_base)
        self._stress_root()

    def _stress_root(self) -> Path:
        dirs = [case.output.directory.resolve() for case in self.batch.cases]
        if self.output_dir is not None:
            chosen = Path(self.output_dir).resolve()
            if _is_disk_root(chosen):
                raise ValueError(
                    f"stress test output_dir cannot be a filesystem root ({chosen}); "
                    "choose a dedicated subdirectory"
                )
            for orig in dirs:
                if _paths_overlap(chosen, orig):
                    raise ValueError(
                        f"stress test output_dir {chosen} overlaps original run output "
                        f"directory {orig}; choose a separate output_dir"
                    )
            return chosen

        try:
            common_parent = Path(os.path.commonpath([str(d) for d in dirs])).resolve()
        except ValueError as exc:
            raise ValueError(
                "stress test strategy output directories have no common parent directory; "
                "set output_dir on StressTest"
            ) from exc

        if len(dirs) > 1:
            while not _is_disk_root(common_parent) and any(
                _is_same_or_within(common_parent, orig) for orig in dirs
            ):
                common_parent = common_parent.parent

        if _is_disk_root(common_parent):
            raise ValueError(
                f"stress test strategy output directories only share the filesystem root "
                f"({common_parent}); set output_dir on StressTest"
            )

        candidate = common_parent / "stress"
        suffix = 2
        if len(dirs) > 1:
            while any(_paths_overlap(candidate, orig) for orig in dirs):
                candidate = common_parent / f"stress_{suffix}"
                suffix += 1
        return candidate

    def _stress_config_path(self, stress_root: Path) -> Path:
        if self.config_json is not None:
            return Path(self.config_json)
        if self.batch.config_json is not None:
            base_cfg = Path(self.batch.config_json)
            suffix = base_cfg.suffix or ".json"
            return stress_root / f"{base_cfg.stem}_stress{suffix}"
        return stress_root / "stress_simulation.json"

    def to_batch(self) -> StrategySimulationBatch:
        """Return an expanded ``StrategySimulationBatch`` covering every
        ``(strategy, scenario)`` pair.

        Can be run locally or passed to ``run_simulation_batch`` on remote data,
        then summarized with :meth:`report`.
        """
        marks = {_pnl_mark_signature(case) for case in self.batch.cases}
        if len(marks) > 1:
            warnings.warn(
                "strategies in stress test use different pnl_mark_signal values; "
                "their PnLs are not directly comparable",
                UserWarning,
                stacklevel=2,
            )

        stress_root = self._stress_root()
        scenario_names = list(self.scenarios.keys())
        used_strategy_segments_lower: set[str] = set()
        expanded_cases: list[SimulationCase] = []

        for case in self.batch.cases:
            strategy_segment = _safe_dir_segment(case.name, used_strategy_segments_lower)
            strategy_dir = stress_root / strategy_segment
            used_scenario_segments_lower: set[str] = set()
            for scenario_name in scenario_names:
                scenario_segment = _safe_dir_segment(scenario_name, used_scenario_segments_lower)
                out_dir = strategy_dir / scenario_segment
                expanded_cases.append(
                    SimulationCase(
                        name=_expanded_case_name(case.name, scenario_name),
                        strategy=case.strategy,
                        output=SimulationOutput(out_dir, case.output.csvs),
                        strategy_json=None,
                        starting_positions=case.starting_positions,
                        simulator=self.scenarios[scenario_name],
                    )
                )

        base_name = self.base
        assert base_name is not None
        return replace(
            self.batch,
            cases=tuple(expanded_cases),
            simulator=self.scenarios[base_name],
            config_json=self._stress_config_path(stress_root),
        )

    def report(self, batch_result: SimulationBatchResult) -> StressReport:
        """Build a :class:`StressReport` from a :class:`SimulationBatchResult`
        produced by running :meth:`to_batch` (locally or remotely).
        """
        strategy_names = tuple(case.name for case in self.batch.cases)
        scenario_names = tuple(self.scenarios.keys())
        if (
            len(strategy_names) == 1
            and len(scenario_names) == 1
            and "strategies" not in batch_result.summary
        ):
            single_name = _expanded_case_name(strategy_names[0], scenario_names[0])
            raw_strategies = {single_name: batch_result.summary}
        else:
            raw_strategies = batch_result.summary.get("strategies", {})

        summaries: dict[str, dict[str, JsonObject]] = {}
        outputs: dict[str, dict[str, SimulationOutput]] = {}
        for strategy_name in strategy_names:
            summaries[strategy_name] = {}
            outputs[strategy_name] = {}
            for scenario_name in scenario_names:
                expanded_name = _expanded_case_name(strategy_name, scenario_name)
                if expanded_name not in raw_strategies:
                    raise RuntimeError(
                        f"missing summary for strategy {strategy_name!r} "
                        f"under scenario {scenario_name!r}"
                    )
                summaries[strategy_name][scenario_name] = raw_strategies[expanded_name]
                if expanded_name in batch_result.outputs:
                    outputs[strategy_name][scenario_name] = batch_result.outputs[expanded_name]

        assert self.base is not None
        return StressReport.from_summaries(
            summaries,
            base=self.base,
            scenarios=scenario_names,
            strategies=strategy_names,
            outputs=outputs,
            batch_result=batch_result,
            metric=self.metric,
        )

    def run(
        self,
        repo_root: Path,
        *,
        cargo: str = "cargo",
        env: Mapping[str, str] | None = None,
    ) -> StressReport:
        expanded_batch = self.to_batch()
        try:
            batch_result = expanded_batch.run(repo_root, cargo=cargo, env=env)
        except RuntimeError as exc:
            raise RuntimeError(f"stress test batch failed: {exc}") from exc
        return self.report(batch_result)
