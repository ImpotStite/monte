"""Prepare offline simulation plans and export completed runs for review."""

from __future__ import annotations

from dataclasses import dataclass, fields
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .strategy.simulation import StrategySimulation, StrategySimulationBatch

_PHASES = ("training", "validation", "out_of_sample", "unspecified")
_SETTINGS = (
    "start_ns", "end_ns", "init_ns", "instruments", "default_tick_size",
    "tick_sizes", "size_steps", "min_order_notionals", "fees_bps", "gas",
    "simulator", "simulators", "starting_positions", "target_base_quantities", "include_funding",
    "include_yield", "yield_fee_rate", "ignore_drawdown_limits",
)


def _encode(data: dict[str, Any]) -> bytes:
    return (json.dumps(data, sort_keys=True, indent=2, allow_nan=False) + "\n").encode()


@dataclass(frozen=True)
class SimulationResearch:
    """Optional arguments to a simulation runner. Use a fresh directory per run."""

    directory: Path
    hypothesis: str
    title: str
    phase: str = "unspecified"
    baseline: str | None = None
    training_end_ns: int | None = None
    dataset: str | None = None
    revision: str | None = None
    parameters: str | None = None
    findings: str | None = None
    limitations: str | None = None

    def __post_init__(self) -> None:
        if self.phase not in _PHASES:
            raise ValueError(f"Unknown research phase: {self.phase}")
        for key in ("title", "hypothesis", "baseline", "dataset", "revision",
                    "parameters", "findings", "limitations"):
            value = getattr(self, key)
            if value is None and key not in ("title", "hypothesis"):
                continue
            limit = 120 if key in ("title", "baseline") else 4000
            if not isinstance(value, str) or not value.strip() or len(value.encode("utf-16-le")) > 2 * limit:
                raise ValueError(f"Expected 1–{limit} characters for {key}")
        if self.directory.exists():
            raise FileExistsError(f"Choose a new research directory: {self.directory}")

    def validate(self, spec: dict[str, Any], *outputs: Path) -> list[str]:
        """Check the study before preparing outputs or scheduling a replay."""
        if self.directory.exists():
            raise FileExistsError(f"Choose a new research directory: {self.directory}")
        if any(output.resolve().is_relative_to(self.directory.resolve()) for output in outputs):
            raise ValueError("Choose a research directory separate from the simulation outputs")
        start, end = spec.get("start_ns"), spec.get("end_ns")
        if type(start) is not int or type(end) is not int or not 0 <= start < end < 2**64:
            raise ValueError("Invalid simulation window")
        if not isinstance(spec.get("instruments"), list) or not spec["instruments"]:
            raise ValueError("Expected simulation instruments")
        cutoff = self.training_end_ns
        if cutoff is not None:
            if type(cutoff) is not int or not 0 <= cutoff < 2**64:
                raise ValueError("Invalid training cutoff")
            if self.phase in ("validation", "out_of_sample") and start < cutoff:
                raise ValueError("Evaluation overlaps training")
            if self.phase == "training" and end > cutoff:
                raise ValueError("Training extends past the declared cutoff")

        rows = spec.get("strategy_cases") or []
        names = [row.get("name", f"strategy_{i + 1}") for i, row in enumerate(rows)]
        if any(not isinstance(name, str) or not name or name.strip() != name
               or len(name.encode("utf-16-le")) > 240 for name in names):
            raise ValueError("Expected case names of 1–120 characters without outer whitespace")
        if len(set(names)) != len(names) or len(names) > 256:
            raise ValueError("Expected at most 256 distinct case names")
        if self.baseline is not None and self.baseline not in names:
            raise ValueError("The baseline must name a case in this batch")
        return names

    def _metadata(self) -> dict[str, Any]:
        metadata = {
            field.name: getattr(self, field.name) for field in fields(SimulationResearch)
            if field.name not in ("directory", "training_end_ns") and getattr(self, field.name) is not None
        }
        if self.training_end_ns is not None:
            metadata["training_end_ns"] = str(self.training_end_ns)
        return metadata

    def prepare_plan(self, simulation: StrategySimulation | StrategySimulationBatch) -> Path:
        """Package a replay for local approval without preparing outputs or running it."""
        from .strategy.simulation import StrategySimulationBatch

        if self.findings is not None:
            raise ValueError("A plan cannot include findings from a completed run")
        batch = isinstance(simulation, StrategySimulationBatch)
        if batch and not simulation.cases:
            raise ValueError("A simulation batch requires at least one case")
        spec = simulation.to_dict()
        cases = simulation.cases if batch else [simulation]
        self.validate(spec, *(case.output.directory for case in cases))
        rows = spec["strategy_cases"] if batch else [spec]
        inputs = {}
        for i, (row, case) in enumerate(zip(rows, cases, strict=True)):
            # Use generated filenames even when a case label contains separators.
            name = f"case-{i}.json"
            row.pop("output", None)
            row["strategy_path"] = name
            inputs[name] = case.strategy.to_json().encode()
        if sum(map(len, inputs.values())) > 8 * 1024 * 1024:
            raise ValueError("The plan exceeds the 8 MiB strategy limit")
        inputs["research.json"] = _encode(self._metadata())
        inputs["simulation.json"] = _encode(spec)
        if len(inputs["simulation.json"]) > 8 * 1024 * 1024:
            raise ValueError("The simulation spec exceeds 8 MiB")
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=False)
        for name, data in inputs.items():
            (self.directory / name).write_bytes(data)
        return self.directory

    def _review_spec(self, spec: dict[str, Any]) -> dict[str, Any]:
        names = self.validate(spec)
        rows = spec.get("strategy_cases") or []
        review = {key: spec[key] for key in _SETTINGS if key in spec}
        # Preserve source differences for comparison without retaining the path.
        if spec.get("market_data_root"):
            review["source_digest"] = sha256(str(spec["market_data_root"]).encode()).hexdigest()
        if spec.get("funding_root"):
            review["funding_digest"] = sha256(str(spec["funding_root"]).encode()).hexdigest()
        if rows:
            review["strategy_cases"] = [
                {"name": name, **{key: row[key] for key in ("starting_positions", "target_base_quantities", "simulators")
                                  if row.get(key) is not None}}
                for name, row in zip(names, rows)
            ]
        return review

    def spec_fingerprint(self, spec: dict[str, Any]) -> str:
        """Bind a launch preview to the exact replay settings in its eventual review."""
        return sha256(_encode(self._review_spec(spec))).hexdigest()

    def publish(self, spec: dict[str, Any], summary: dict[str, Any]) -> None:
        """Publish the review after success. No strategy files or output paths are copied."""
        review = self._review_spec(spec)
        names = [row["name"] for row in review.get("strategy_cases", [])]
        if len(names) > 1 or "strategies" in summary:
            results = summary.get("strategies")
            if not names or not isinstance(results, dict) or set(results) != set(names):
                raise ValueError("Summary cases differ from the simulation spec")
            cases = list(results.values())
        else:
            cases = [summary]
        if any(not isinstance(case, dict) or "pnl" not in case or not case.get("instr_stats")
               for case in cases):
            raise ValueError("Missing simulation summary")

        spec_bytes = _encode(review)
        summary_bytes = _encode(summary)
        metadata = self._metadata()
        metadata.update(
            recorded_at=datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            spec_sha256=sha256(spec_bytes).hexdigest(),
            summary_sha256=sha256(summary_bytes).hexdigest(),
        )
        notes = _encode(metadata)
        if len(notes) + len(spec_bytes) + len(summary_bytes) > 8 * 1024 * 1024:
            raise ValueError("The review exceeds the console's 8 MiB import limit")
        # Never replace another experiment. Write the required spec last so
        # an interrupted export cannot present stale results as a complete run.
        self.directory.mkdir(parents=True, exist_ok=False)
        (self.directory / "summary.json").write_bytes(summary_bytes)
        (self.directory / "research.json").write_bytes(notes)
        (self.directory / "simulation.json").write_bytes(spec_bytes)
