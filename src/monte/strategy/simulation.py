from __future__ import annotations

from dataclasses import KW_ONLY, dataclass, field, replace
import json
import math
import os
from pathlib import Path
import subprocess
from typing import Any, Collection, Literal, Mapping, Sequence

from monte._cargo import (
    STRATEGY_SIMULATION_BINARY_ENV,
    cargo_profile_args,
    cargo_target_args,
    prebuilt_binary_override,
)
from monte.market_data.venue_names import canonicalize_payload
from .strategies import Strategy

JsonObject = dict[str, Any]


@dataclass(frozen=True)
class SimulatorConfig:
    instrument: str
    # Preserve the original submit and cancel positional arguments.
    submit_latency_to_md_ms: int | None = None
    cancel_latency_to_md_ms: int | None = None
    # Reject old positional modify delays instead of shifting them into fill delta.
    _: KW_ONLY
    fill_delta_vs_md_ms: int = 0
    # Level venue queue cancellation allocation model: "power" (default) or
    # "risk_averse". None keeps the simulator default ("power").
    level_queue_model: Literal["power", "risk_averse"] | None = None
    # On a level venue, the exponent k used by "power" ((ahead / level) ** k);
    # None keeps the simulator default (2).
    level_cancel_ahead_exponent: float | None = None
    # "receive" matches on the recorder's receive time, as the strategy runs.
    # "venue" matches on the venue's own time on each update: request
    # latencies then run to the venue stamping the request, and each response
    # reaches the strategy response_latency_ms after the venue stamped it.
    # Requires venue timestamps in replay. See "Venue Time" in
    # docs/concepts/execution-and-simulator-semantics.md.
    clock: str = "receive"
    response_latency_ms: int = 0
    # Lighter only: "premium" (default), "standard", or "plus". Sets the fee tier and,
    # for shared submit latency, the speed bumps.
    account_type: Literal["premium", "standard", "plus"] | None = None

    order_entry_mode: Literal["single_key", "split_maker_taker"] | None = None

    # Use the shared base or both explicit totals, never a mix.
    submit_latency_ms: int | None = None
    # Explicit class delays already include speed bumps.
    alo_submit_latency_ms: int | None = None
    non_alo_submit_latency_ms: int | None = None
    cancel_latency_ms: int | None = None

    def __post_init__(self) -> None:
        for action in ("submit", "cancel"):
            if (
                getattr(self, f"{action}_latency_ms") is not None
                and getattr(self, f"{action}_latency_to_md_ms") is not None
            ):
                raise ValueError(f"{self.instrument}: duplicate {action} latency")
        if self.cancel_latency_ms is None and self.cancel_latency_to_md_ms is None:
            raise ValueError(
                f"{self.instrument}: cancel_latency_ms (formerly cancel_latency_to_md_ms) is required"
            )
        shared = self.submit_latency_ms is not None or self.submit_latency_to_md_ms is not None
        alo = self.alo_submit_latency_ms is not None
        non_alo = self.non_alo_submit_latency_ms is not None
        if (shared, alo, non_alo) not in ((True, False, False), (False, True, True)):
            raise ValueError(
                f"{self.instrument}: set either submit_latency_ms alone "
                "(formerly submit_latency_to_md_ms) or both alo_submit_latency_ms and "
                "non_alo_submit_latency_ms, without mixing the two forms"
            )
        if self.level_queue_model is not None and self.level_queue_model not in (
            "power",
            "risk_averse",
        ):
            raise ValueError(
                f"{self.instrument}: unknown level_queue_model {self.level_queue_model!r}; "
                "expected 'power' or 'risk_averse'"
            )
        if self.level_cancel_ahead_exponent is not None:
            if (
                isinstance(self.level_cancel_ahead_exponent, bool)
                or not isinstance(self.level_cancel_ahead_exponent, (int, float))
                or not math.isfinite(self.level_cancel_ahead_exponent)
                or self.level_cancel_ahead_exponent <= 0
            ):
                raise ValueError(
                    f"{self.instrument}: level_cancel_ahead_exponent must be positive and finite; "
                    f"got {self.level_cancel_ahead_exponent!r}"
                )
            if self.level_queue_model == "risk_averse":
                raise ValueError(
                    f"{self.instrument}: level_cancel_ahead_exponent cannot be set when "
                    "level_queue_model is 'risk_averse'"
                )

    def to_dict(self) -> JsonObject:
        payload: JsonObject = {
            "instrument": self.instrument,
            "fill_delta_vs_md_ms": self.fill_delta_vs_md_ms,
        }
        for name in (
            "submit_latency_to_md_ms", "cancel_latency_to_md_ms",
            "submit_latency_ms", "alo_submit_latency_ms", "non_alo_submit_latency_ms",
            "cancel_latency_ms",
        ):
            value = getattr(self, name)
            if value is not None:
                payload[name] = value
        if self.level_queue_model is not None:
            payload["level_queue_model"] = self.level_queue_model
        if self.level_cancel_ahead_exponent is not None:
            payload["level_cancel_ahead_exponent"] = self.level_cancel_ahead_exponent
        if self.clock != "receive":
            payload["clock"] = self.clock
        if self.response_latency_ms:
            payload["response_latency_ms"] = self.response_latency_ms
        if self.order_entry_mode is not None:
            payload["order_entry_mode"] = self.order_entry_mode
        if self.account_type is not None:
            payload["account_type"] = self.account_type
        return payload


SimulatorConfigInput = SimulatorConfig | Sequence[SimulatorConfig]


#: The CSVs a simulation can write, each as ``<name>.csv``:
#:
#: - ``actions``: Strategy submits, cancels, modifies, and IOC submits.
#: - ``responses``: every simulated response but fills (accepts, rejects,
#:   cancel responses, expirations).
#: - ``fills``: fills, with the same columns as ``responses``.
#: - ``states``: one row when the run is ready and one per Strategy mode change.
SIMULATION_CSVS = ("actions", "responses", "fills", "states")

#: The file every run writes its summary to, in its output directory: the
#: same summary ``SimulationResult.summary`` holds.
SUMMARY_JSON = "summary.json"


@dataclass(frozen=True)
class SimulationOutput:
    """Where a simulation writes, and which of its CSVs.

    ``directory`` holds the run's ``simulation.json``, ``strategy.json``, its
    summary (:data:`SUMMARY_JSON`), and the CSVs named in ``csvs``, any of
    :data:`SIMULATION_CSVS`. A run writes no CSVs unless asked: the summary
    does not need them. It first deletes any simulation CSV or summary
    already there (see :meth:`prepare`).
    """

    directory: Path
    csvs: Collection[str] = frozenset()

    def __post_init__(self) -> None:
        csvs = frozenset([self.csvs] if isinstance(self.csvs, str) else self.csvs)
        unknown = sorted(csvs - set(SIMULATION_CSVS))
        if unknown:
            raise ValueError(
                f"unknown simulation CSVs {unknown}; choose from {list(SIMULATION_CSVS)}"
            )
        object.__setattr__(self, "directory", Path(self.directory))
        object.__setattr__(self, "csvs", csvs)

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> SimulationOutput:
        """Reads a spec's ``output``, which must name its CSVs
        ``<name>.csv``, and any summary :data:`SUMMARY_JSON`, in one
        directory."""
        paths: dict[str, Path] = {}
        summary: Path | None = None
        for key, value in payload.items():
            if key == "summary_json" and isinstance(value, str):
                summary = Path(value)
                continue
            name = key.removesuffix("_csv")
            if name == key or name not in SIMULATION_CSVS or not isinstance(value, str):
                raise ValueError(f"unknown simulation output {key}: {value!r}")
            paths[name] = Path(value)
        directories = {path.parent for path in paths.values()}
        misnamed = [str(path) for name, path in paths.items() if path.name != f"{name}.csv"]
        if summary is not None:
            directories.add(summary.parent)
            if summary.name != SUMMARY_JSON:
                misnamed.append(str(summary))
        if len(directories) != 1 or misnamed:
            named = [*paths.values(), *([summary] if summary is not None else [])]
            raise ValueError(
                f"simulation outputs must be <name>.csv and {SUMMARY_JSON} in one "
                f"directory, not {sorted(str(path) for path in named)}"
            )
        return cls(directories.pop(), frozenset(paths))

    def csv_path(self, name: str) -> Path | None:
        """The path of CSV ``name``, or None when the run does not write it."""
        if name not in SIMULATION_CSVS:
            raise ValueError(f"unknown simulation CSV {name}")
        return self.directory / f"{name}.csv" if name in self.csvs else None

    def prepare(self) -> None:
        """Creates ``directory`` and deletes every simulation CSV and summary
        in it, so after a run it holds only the files this output names: a
        rerun that asks for fewer, or fails, leaves no file from the earlier
        run looking current.
        """
        self.directory.mkdir(parents=True, exist_ok=True)
        for name in SIMULATION_CSVS:
            (self.directory / f"{name}.csv").unlink(missing_ok=True)
        self.summary_json.unlink(missing_ok=True)

    @property
    def summary_json(self) -> Path:
        """Where the run writes its summary; every run writes one."""
        return self.directory / SUMMARY_JSON

    @property
    def actions_csv(self) -> Path | None:
        return self.csv_path("actions")

    @property
    def responses_csv(self) -> Path | None:
        return self.csv_path("responses")

    @property
    def fills_csv(self) -> Path | None:
        return self.csv_path("fills")

    @property
    def states_csv(self) -> Path | None:
        return self.csv_path("states")

    def to_dict(self) -> JsonObject:
        payload: JsonObject = {
            f"{name}_csv": str(self.directory / f"{name}.csv")
            for name in SIMULATION_CSVS
            if name in self.csvs
        }
        payload["summary_json"] = str(self.summary_json)
        return payload


@dataclass(frozen=True)
class SimulationResult:
    summary: JsonObject
    output: SimulationOutput
    stdout: str
    stderr: str

    @property
    def actions_csv(self) -> Path | None:
        return self.output.actions_csv

    @property
    def responses_csv(self) -> Path | None:
        return self.output.responses_csv

    @property
    def fills_csv(self) -> Path | None:
        return self.output.fills_csv

    @property
    def states_csv(self) -> Path | None:
        return self.output.states_csv

    @property
    def summary_json(self) -> Path:
        return self.output.summary_json


@dataclass(frozen=True)
class SimulationCase:
    name: str
    strategy: Strategy
    output: SimulationOutput
    strategy_json: Path | None = None
    #: Replaces the batch's ``starting_positions`` for this case.
    starting_positions: Mapping[str, int | float] | None = None

    @property
    def strategy_json_path(self) -> Path:
        return self.strategy_json or self.output.directory / "strategy.json"

    def to_dict(self) -> JsonObject:
        payload: JsonObject = {
            "name": self.name,
            "strategy_path": str(self.strategy_json_path),
            "output": self.output.to_dict(),
        }
        if self.starting_positions is not None:
            payload["starting_positions"] = dict(self.starting_positions)
        return payload


def _with_absolute_output(run: Any) -> Any:
    """``run``, a case or a simulation, with absolute output paths. The binary
    runs in the repository, where a relative path can name an earlier run's files."""
    return replace(
        run,
        output=replace(run.output, directory=run.output.directory.absolute()),
        strategy_json=run.strategy_json and run.strategy_json.absolute(),
    )


@dataclass(frozen=True)
class SimulationBatchResult:
    summary: JsonObject
    outputs: Mapping[str, SimulationOutput]
    stdout: str
    stderr: str


@dataclass(frozen=True)
class StrategySimulationBatch:
    cases: Sequence[SimulationCase]
    market_data_root: Path
    start_ns: int
    end_ns: int
    simulator: SimulatorConfigInput
    instruments: Sequence[str] | None = None
    init_ns: int | None = None
    default_tick_size: float = 0.000001
    tick_sizes: Mapping[str, int | float] = field(default_factory=dict)
    #: Each instrument's size step and minimum order value (in quote), as its
    #: live venue sets them; a reducing actor sizes orders by them.
    size_steps: Mapping[str, int | float] = field(default_factory=dict)
    min_order_notionals: Mapping[str, int | float] = field(default_factory=dict)
    #: Fees to simulate in place of an instrument's default (its venue's
    #: lowest-volume tier), in bps of notional: ``{"KURU2.MONUSDC": {"maker":
    #: 0, "taker": 1}}``. A side left out keeps the default; an instrument with
    #: no default must give both.
    fees_bps: Mapping[str, Mapping[str, int | float]] = field(default_factory=dict)
    #: Gas to charge each listed KURU2 instrument's calls, as with ``direct``
    #: order entry: ``{"KURU2.MONUSDC": {"priority_fee_gwei": 2}}``. Unlisted
    #: instruments pay none. See the config schema's Gas section.
    gas: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    #: Where the run starts, per instrument; unlisted instruments start flat.
    #: Simulation-only: a live run starts from the account.
    starting_positions: Mapping[str, int | float] = field(default_factory=dict)
    config_json: Path | None = None
    include_funding: bool = False
    funding_root: Path | None = None
    #: Settle Pendle YT interest and PT/YT maturities, keeping
    #: ``yield_fee_rate`` of the interest for Pendle (default 0.05).
    include_yield: bool = False
    yield_fee_rate: float | None = None
    include_markouts: bool = False

    def to_dict(self) -> JsonObject:
        payload: JsonObject = {
            "strategy_cases": [case.to_dict() for case in self.cases],
            "market_data_root": str(self.market_data_root),
            "instruments": (
                list(self.instruments)
                if self.instruments is not None
                else self._infer_instruments()
            ),
            "start_ns": self.start_ns,
            "end_ns": self.end_ns,
            "default_tick_size": self.default_tick_size,
            "tick_sizes": dict(self.tick_sizes),
        }
        if self.include_funding:
            payload["include_funding"] = True
            if self.funding_root is not None:
                payload["funding_root"] = str(self.funding_root)
        if self.include_yield:
            payload["include_yield"] = True
            if self.yield_fee_rate is not None:
                payload["yield_fee_rate"] = self.yield_fee_rate
        if self.include_markouts:
            payload["include_markouts"] = True
        _add_simulator_payload(payload, self.simulator)
        if self.init_ns is not None:
            payload["init_ns"] = self.init_ns
        if self.size_steps:
            payload["size_steps"] = dict(self.size_steps)
        if self.min_order_notionals:
            payload["min_order_notionals"] = dict(self.min_order_notionals)
        if self.fees_bps:
            payload["fees_bps"] = {
                instrument: dict(fees) for instrument, fees in self.fees_bps.items()
            }
        if self.gas:
            payload["gas"] = {instrument: dict(gas) for instrument, gas in self.gas.items()}
        if self.starting_positions:
            payload["starting_positions"] = dict(self.starting_positions)
        return canonicalize_payload(payload)

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)

    @property
    def config_json_path(self) -> Path:
        if self.config_json is not None:
            return self.config_json
        if not self.cases:
            raise ValueError("simulation batch requires at least one case")
        return self.cases[0].output.directory / "simulation.json"

    def run(
        self,
        repo_root: Path,
        *,
        cargo: str = "cargo",
        env: Mapping[str, str] | None = None,
    ) -> SimulationBatchResult:
        if not self.cases:
            raise ValueError("simulation batch requires at least one case")
        batch = replace(
            self,
            cases=[_with_absolute_output(case) for case in self.cases],
            config_json=self.config_json and self.config_json.absolute(),
        )
        for case in batch.cases:
            case.output.prepare()
            case.strategy_json_path.parent.mkdir(parents=True, exist_ok=True)
            case.strategy_json_path.write_text(
                case.strategy.to_json(),
                encoding="utf-8",
            )
        config_path = batch.config_json_path
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_text(batch.to_json(), encoding="utf-8")

        merged_env = dict(env or {})
        if (
            "MARKET_DATA_PROVENANCE_PATH" not in merged_env
            and "MARKET_DATA_PROVENANCE_PATH" not in os.environ
        ):
            merged_env["MARKET_DATA_PROVENANCE_PATH"] = str(
                config_path.parent / "source_manifest.json"
            )
        completed = run_strategy_simulation_binary(
            config_path, repo_root, cargo=cargo, env=merged_env
        )
        if completed.returncode != 0:
            raise RuntimeError(
                "strategy simulation batch failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}"
            )

        return SimulationBatchResult(
            summary=json.loads(completed.stdout),
            outputs={case.name: case.output for case in batch.cases},
            stdout=completed.stdout,
            stderr=completed.stderr,
        )

    def _infer_instruments(self) -> list[str]:
        instruments: set[str] = set()
        for case in self.cases:
            instruments.update(
                str(feed["instrument"]) for feed in case.strategy.to_dict()["feeds"]
            )
        return sorted(instruments)


@dataclass(frozen=True)
class StrategySimulation:
    strategy: Strategy
    market_data_root: Path
    start_ns: int
    end_ns: int
    output: SimulationOutput
    simulator: SimulatorConfigInput
    instruments: Sequence[str] | None = None
    init_ns: int | None = None
    default_tick_size: float = 0.000001
    tick_sizes: Mapping[str, int | float] = field(default_factory=dict)
    #: Each instrument's size step and minimum order value (in quote), as its
    #: live venue sets them; a reducing actor sizes orders by them.
    size_steps: Mapping[str, int | float] = field(default_factory=dict)
    min_order_notionals: Mapping[str, int | float] = field(default_factory=dict)
    #: Fees to simulate in place of an instrument's default (its venue's
    #: lowest-volume tier), in bps of notional: ``{"KURU2.MONUSDC": {"maker":
    #: 0, "taker": 1}}``. A side left out keeps the default; an instrument with
    #: no default must give both.
    fees_bps: Mapping[str, Mapping[str, int | float]] = field(default_factory=dict)
    #: Gas to charge each listed KURU2 instrument's calls, as with ``direct``
    #: order entry: ``{"KURU2.MONUSDC": {"priority_fee_gwei": 2}}``. Unlisted
    #: instruments pay none. See the config schema's Gas section.
    gas: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    #: Where the run starts, per instrument; unlisted instruments start flat.
    #: Simulation-only: a live run starts from the account.
    starting_positions: Mapping[str, int | float] = field(default_factory=dict)
    strategy_json: Path | None = None
    include_funding: bool = False
    funding_root: Path | None = None
    #: Settle Pendle YT interest and PT/YT maturities, keeping
    #: ``yield_fee_rate`` of the interest for Pendle (default 0.05).
    include_yield: bool = False
    yield_fee_rate: float | None = None
    include_markouts: bool = False

    def to_dict(self) -> JsonObject:
        payload: JsonObject = {
            "strategy_path": self._strategy_path_for_spec(),
            "market_data_root": str(self.market_data_root),
            "instruments": (
                list(self.instruments)
                if self.instruments is not None
                else self._infer_instruments()
            ),
            "start_ns": self.start_ns,
            "end_ns": self.end_ns,
            "default_tick_size": self.default_tick_size,
            "tick_sizes": dict(self.tick_sizes),
            "output": self.output.to_dict(),
        }
        if self.include_funding:
            payload["include_funding"] = True
            if self.funding_root is not None:
                payload["funding_root"] = str(self.funding_root)
        if self.include_yield:
            payload["include_yield"] = True
            if self.yield_fee_rate is not None:
                payload["yield_fee_rate"] = self.yield_fee_rate
        if self.include_markouts:
            payload["include_markouts"] = True
        _add_simulator_payload(payload, self.simulator)
        if self.init_ns is not None:
            payload["init_ns"] = self.init_ns
        if self.size_steps:
            payload["size_steps"] = dict(self.size_steps)
        if self.min_order_notionals:
            payload["min_order_notionals"] = dict(self.min_order_notionals)
        if self.fees_bps:
            payload["fees_bps"] = {
                instrument: dict(fees) for instrument, fees in self.fees_bps.items()
            }
        if self.gas:
            payload["gas"] = {instrument: dict(gas) for instrument, gas in self.gas.items()}
        if self.starting_positions:
            payload["starting_positions"] = dict(self.starting_positions)
        return canonicalize_payload(payload)

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)

    @property
    def strategy_json_path(self) -> Path:
        return self.strategy_json or self.output.directory / "strategy.json"

    def _strategy_path_for_spec(self) -> str:
        path = self.strategy_json_path
        if path.is_absolute():
            return str(path)
        try:
            return str(path.relative_to(self.output.directory))
        except ValueError:
            return str(path)

    def run(
        self,
        repo_root: Path,
        *,
        cargo: str = "cargo",
        env: Mapping[str, str] | None = None,
    ) -> SimulationResult:
        simulation = _with_absolute_output(self)
        simulation.output.prepare()
        config_path = simulation.output.directory / "simulation.json"
        simulation.strategy_json_path.parent.mkdir(parents=True, exist_ok=True)
        simulation.strategy_json_path.write_text(
            simulation.strategy.to_json(),
            encoding="utf-8",
        )
        config_path.write_text(simulation.to_json(), encoding="utf-8")

        merged_env = dict(env or {})
        if (
            "MARKET_DATA_PROVENANCE_PATH" not in merged_env
            and "MARKET_DATA_PROVENANCE_PATH" not in os.environ
        ):
            merged_env["MARKET_DATA_PROVENANCE_PATH"] = str(
                config_path.parent / "source_manifest.json"
            )
        completed = run_strategy_simulation_binary(
            config_path, repo_root, cargo=cargo, env=merged_env
        )
        if completed.returncode != 0:
            raise RuntimeError(
                "strategy simulation failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}"
            )

        return SimulationResult(
            summary=json.loads(completed.stdout),
            output=simulation.output,
            stdout=completed.stdout,
            stderr=completed.stderr,
        )

    def _infer_instruments(self) -> list[str]:
        return [str(feed["instrument"]) for feed in self.strategy.to_dict()["feeds"]]


def _add_simulator_payload(
    payload: JsonObject,
    simulator: SimulatorConfigInput,
) -> None:
    if isinstance(simulator, SimulatorConfig):
        payload["simulator"] = simulator.to_dict()
        return
    simulators = list(simulator)
    if not simulators:
        raise ValueError("simulation requires at least one simulator")
    payload["simulators"] = [item.to_dict() for item in simulators]


def run_strategy_simulation_binary(
    config_path: Path,
    repo_root: Path,
    *,
    cargo: str = "cargo",
    env: Mapping[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run the `strategy_simulation` binary on a config file without raising on
    failure; the caller checks `returncode`."""
    run_env = os.environ.copy()
    if env is not None:
        run_env.update(env)
    override = prebuilt_binary_override(STRATEGY_SIMULATION_BINARY_ENV, run_env)
    if override is not None:
        command = [str(override), "--config", str(config_path)]
    else:
        command = [
            cargo,
            "run",
            "-q",
            *cargo_profile_args(run_env),
            *cargo_target_args("monte-runtime", "strategy_simulation", run_env),
            "--",
            "--config",
            str(config_path),
        ]
    def invoke() -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            command,
            cwd=repo_root,
            env=run_env,
            text=True,
            capture_output=True,
            check=False,
        )

    result = invoke()
    # Funding coverage is checked before any outputs are opened. Only fetch
    # on that preflight failure, so cached runs never need object storage.
    if result.returncode and "missing or invalid funding coverage for " in result.stderr:
        from monte.market_data.funding import prefetch_funding

        payload = json.loads((repo_root / config_path).read_text(encoding="utf-8"))
        try:
            if prefetch_funding(payload, run_env, repo_root):
                return invoke()
        except (ValueError, OSError, RuntimeError, subprocess.SubprocessError) as error:
            result.stderr += f"Funding prefetch failed: {error}\n"
    return result
