from __future__ import annotations

from dataclasses import KW_ONLY, dataclass, field, replace
import json
import os
from pathlib import Path
import subprocess
import warnings
from typing import Any, Collection, Literal, Mapping, Sequence

from monte._cargo import (
    STRATEGY_SIMULATION_BINARY_ENV,
    cargo_profile_args,
    cargo_target_args,
    prebuilt_binary_override,
)
from monte.market_data.venue_names import canonicalize_payload
from monte.simulation_research import SimulationResearch
from .latency_model import LatencyModel
from .queue_model import LevelQueueModel
from .strategies import Strategy

JsonObject = dict[str, Any]


@dataclass(frozen=True)
class SimulatorConfig:
    instrument: str
    # How long requests and responses take, and so which clock the simulator
    # matches on.
    latency_model: LatencyModel
    _: KW_ONLY
    # Level venues only: how much of a level is ahead of a simulated order.
    # None keeps the simulator default, PowerQueue(). PendleFrontQueue() is for
    # PENDLELOB only.
    level_queue_model: LevelQueueModel | None = None
    # Level venues only: whether a book message showing the other side at or
    # through a resting order fills it before any trade reaches it.
    fill_on_book_cross: bool = True
    # Lighter only: "premium" (default), "standard", or "plus". Sets the fee tier.
    account_type: Literal["premium", "standard", "plus"] | None = None

    order_entry_mode: Literal["single_key", "split_maker_taker"] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.latency_model, LatencyModel):
            raise TypeError(
                f"{self.instrument}: latency_model must be a ConstantReceive, ConstantVenue "
                f"or RecordedVenue, not {self.latency_model!r}"
            )
        if self.level_queue_model is not None and not isinstance(
            self.level_queue_model, LevelQueueModel
        ):
            raise TypeError(
                f"{self.instrument}: level_queue_model must be a PowerQueue, "
                f"RiskAverseQueue or PendleFrontQueue, not {self.level_queue_model!r}"
            )

        if not isinstance(self.fill_on_book_cross, bool):
            raise TypeError(f"{self.instrument}: fill_on_book_cross must be a bool")

    def to_dict(self) -> JsonObject:
        payload: JsonObject = {
            "instrument": self.instrument,
            "latency_model": self.latency_model.to_dict(),
        }
        if self.level_queue_model is not None:
            payload["level_queue_model"] = self.level_queue_model.to_dict()
        if not self.fill_on_book_cross:
            payload["fill_on_book_cross"] = False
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
    #: Replaces the batch's ``simulator`` for this case.
    simulator: SimulatorConfigInput | None = None
    #: Replaces the batch's ``target_base_quantities`` for this case.
    target_base_quantities: Mapping[str, int | float] | None = None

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
        if self.target_base_quantities is not None:
            payload["target_base_quantities"] = dict(self.target_base_quantities)
        if self.simulator is not None:
            if isinstance(self.simulator, SimulatorConfig):
                payload["simulators"] = [self.simulator.to_dict()]
            else:
                simulators = list(self.simulator)
                if not simulators:
                    raise ValueError(
                        f"{self.name}: simulator override requires at least one simulator"
                    )
                payload["simulators"] = [item.to_dict() for item in simulators]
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
    #: no default must give both. ``PENDLELOB`` markets take their annual taker
    #: fee instead: ``{"taker_per_year": 20.16}``.
    fees_bps: Mapping[str, Mapping[str, int | float]] = field(default_factory=dict)
    #: Gas to charge each listed KURU2 instrument's calls, as with ``direct``
    #: order entry: ``{"KURU2.MONUSDC": {"priority_fee_gwei": 2}}``. Unlisted
    #: instruments pay none. See the config schema's Gas section.
    gas: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    #: What each listed venue charges for orders beyond the quota trading earns:
    #: ``{"LIGHTER": {"earned_per_quote": 0.5, "price_quote": 0.0005,
    #: "free_every_s": 15}}``. Reported as ``order_quota_quote``, outside
    #: ``pnl``. See the config schema's Order quota section.
    order_quota: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    #: Where the run starts, per instrument; unlisted instruments start flat.
    #: Simulation-only: a live run starts from the account.
    starting_positions: Mapping[str, int | float] = field(default_factory=dict)
    #: The base balance a simulated spot or outcome instrument holds when flat,
    #: like ``target_base_quantity`` live: ``{"PENDLELOB.143.YT_...": 10_000}``.
    #: Positions count from it, so a Quoter keeps this stock instead of selling
    #: it, and ``pnl`` is the gain over holding it.
    target_base_quantities: Mapping[str, int | float] = field(default_factory=dict)
    config_json: Path | None = None
    include_funding: bool = False
    funding_root: Path | None = None
    #: Settle Pendle YT interest and PT/YT maturities, keeping
    #: ``yield_fee_rate`` of the interest for Pendle (default 0.05).
    include_yield: bool = False
    yield_fee_rate: float | None = None
    #: Add ``maker_rewards_quote`` to the summary: what Pendle would pay the
    #: simulated ``PENDLELOB`` orders for resting near the market rate. Give one
    #: instrument per market, with what the market pays all makers per day in
    #: quote: ``{"PENDLELOB....": {"long_per_day": 14, "short_per_day": 7}}``.
    #: Not part of ``pnl``.
    maker_rewards: Mapping[str, Mapping[str, float]] = field(default_factory=dict)
    #: Rewards for holding a Pendle PT or YT on top of its yield, such as a MON
    #: campaign: ``{"PENDLELOB.143.YT_...": [{"apr": 0.04, "end_ns": ...}]}``.
    #: Reported as ``holder_rewards_quote``, outside ``pnl``.
    holder_rewards: Mapping[str, Sequence[Mapping[str, int | float]]] = field(
        default_factory=dict
    )
    include_markouts: bool = False
    #: Replay with every strategy's ``drawdown_reduce`` and
    #: ``drawdown_shutdown`` off, to compare strategies over the whole window.
    #: The summary still reports ``max_drawdown``.
    ignore_drawdown_limits: bool = False
    #: Add ``pnl_periods`` to the summary: how much PnL changed in each period
    #: of this many seconds, such as 3600, and how the total compares with how
    #: much those changes vary.
    pnl_period_s: int | None = None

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
        if self.maker_rewards:
            payload["maker_rewards"] = {
                instrument: dict(rewards)
                for instrument, rewards in self.maker_rewards.items()
            }
        if self.holder_rewards:
            payload["holder_rewards"] = {
                instrument: [dict(reward) for reward in rewards]
                for instrument, rewards in self.holder_rewards.items()
            }
        if self.include_markouts:
            payload["include_markouts"] = True
        if self.pnl_period_s is not None:
            payload["pnl_period_s"] = self.pnl_period_s
        if self.ignore_drawdown_limits:
            payload["ignore_drawdown_limits"] = True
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
        if self.order_quota:
            payload["order_quota"] = {
                venue: dict(quota) for venue, quota in self.order_quota.items()
            }
        if self.starting_positions:
            payload["starting_positions"] = dict(self.starting_positions)
        if self.target_base_quantities:
            payload["target_base_quantities"] = dict(self.target_base_quantities)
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
        research: SimulationResearch | None = None,
    ) -> SimulationBatchResult:
        if not self.cases:
            raise ValueError("simulation batch requires at least one case")
        batch = replace(
            self,
            cases=[_with_absolute_output(case) for case in self.cases],
            config_json=self.config_json and self.config_json.absolute(),
        )
        config_json = batch.to_json()
        if research is not None:
            research.validate(json.loads(config_json), *(case.output.directory for case in batch.cases))
        for case in batch.cases:
            case.output.prepare()
            case.strategy_json_path.parent.mkdir(parents=True, exist_ok=True)
            case.strategy_json_path.write_text(
                case.strategy.to_json(),
                encoding="utf-8",
            )
        config_path = batch.config_json_path
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_text(config_json, encoding="utf-8")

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
        emit_simulation_warnings(completed.stderr)

        summary = json.loads(completed.stdout)
        if research is not None:
            research.publish(json.loads(config_json), summary)
        return SimulationBatchResult(
            summary=summary,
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
    #: no default must give both. ``PENDLELOB`` markets take their annual taker
    #: fee instead: ``{"taker_per_year": 20.16}``.
    fees_bps: Mapping[str, Mapping[str, int | float]] = field(default_factory=dict)
    #: Gas to charge each listed KURU2 instrument's calls, as with ``direct``
    #: order entry: ``{"KURU2.MONUSDC": {"priority_fee_gwei": 2}}``. Unlisted
    #: instruments pay none. See the config schema's Gas section.
    gas: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    #: What each listed venue charges for orders beyond the quota trading earns:
    #: ``{"LIGHTER": {"earned_per_quote": 0.5, "price_quote": 0.0005,
    #: "free_every_s": 15}}``. Reported as ``order_quota_quote``, outside
    #: ``pnl``. See the config schema's Order quota section.
    order_quota: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    #: Where the run starts, per instrument; unlisted instruments start flat.
    #: Simulation-only: a live run starts from the account.
    starting_positions: Mapping[str, int | float] = field(default_factory=dict)
    #: The base balance a simulated spot or outcome instrument holds when flat,
    #: like ``target_base_quantity`` live: ``{"PENDLELOB.143.YT_...": 10_000}``.
    #: Positions count from it, so a Quoter keeps this stock instead of selling
    #: it, and ``pnl`` is the gain over holding it.
    target_base_quantities: Mapping[str, int | float] = field(default_factory=dict)
    strategy_json: Path | None = None
    include_funding: bool = False
    funding_root: Path | None = None
    #: Settle Pendle YT interest and PT/YT maturities, keeping
    #: ``yield_fee_rate`` of the interest for Pendle (default 0.05).
    include_yield: bool = False
    yield_fee_rate: float | None = None
    #: Add ``maker_rewards_quote`` to the summary: what Pendle would pay the
    #: simulated ``PENDLELOB`` orders for resting near the market rate. Give one
    #: instrument per market, with what the market pays all makers per day in
    #: quote: ``{"PENDLELOB....": {"long_per_day": 14, "short_per_day": 7}}``.
    #: Not part of ``pnl``.
    maker_rewards: Mapping[str, Mapping[str, float]] = field(default_factory=dict)
    #: Rewards for holding a Pendle PT or YT on top of its yield, such as a MON
    #: campaign: ``{"PENDLELOB.143.YT_...": [{"apr": 0.04, "end_ns": ...}]}``.
    #: Reported as ``holder_rewards_quote``, outside ``pnl``.
    holder_rewards: Mapping[str, Sequence[Mapping[str, int | float]]] = field(
        default_factory=dict
    )
    include_markouts: bool = False
    #: Replay with every strategy's ``drawdown_reduce`` and
    #: ``drawdown_shutdown`` off, to compare strategies over the whole window.
    #: The summary still reports ``max_drawdown``.
    ignore_drawdown_limits: bool = False
    #: Add ``pnl_periods`` to the summary: how much PnL changed in each period
    #: of this many seconds, such as 3600, and how the total compares with how
    #: much those changes vary.
    pnl_period_s: int | None = None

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
        if self.maker_rewards:
            payload["maker_rewards"] = {
                instrument: dict(rewards)
                for instrument, rewards in self.maker_rewards.items()
            }
        if self.holder_rewards:
            payload["holder_rewards"] = {
                instrument: [dict(reward) for reward in rewards]
                for instrument, rewards in self.holder_rewards.items()
            }
        if self.include_markouts:
            payload["include_markouts"] = True
        if self.pnl_period_s is not None:
            payload["pnl_period_s"] = self.pnl_period_s
        if self.ignore_drawdown_limits:
            payload["ignore_drawdown_limits"] = True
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
        if self.order_quota:
            payload["order_quota"] = {
                venue: dict(quota) for venue, quota in self.order_quota.items()
            }
        if self.starting_positions:
            payload["starting_positions"] = dict(self.starting_positions)
        if self.target_base_quantities:
            payload["target_base_quantities"] = dict(self.target_base_quantities)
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
        research: SimulationResearch | None = None,
    ) -> SimulationResult:
        simulation = _with_absolute_output(self)
        config_json = simulation.to_json()
        if research is not None:
            research.validate(json.loads(config_json), simulation.output.directory)
        simulation.output.prepare()
        config_path = simulation.output.directory / "simulation.json"
        simulation.strategy_json_path.parent.mkdir(parents=True, exist_ok=True)
        simulation.strategy_json_path.write_text(
            simulation.strategy.to_json(),
            encoding="utf-8",
        )
        config_path.write_text(config_json, encoding="utf-8")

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
        emit_simulation_warnings(completed.stderr)

        summary = json.loads(completed.stdout)
        if research is not None:
            research.publish(json.loads(config_json), summary)
        return SimulationResult(
            summary=summary,
            output=simulation.output,
            stdout=completed.stdout,
            stderr=completed.stderr,
        )

    def _infer_instruments(self) -> list[str]:
        return [str(feed["instrument"]) for feed in self.strategy.to_dict()["feeds"]]


_SIMULATION_WARNING_PREFIX = "MONTE_SIM_WARNING: "


def emit_simulation_warnings(stderr: str) -> None:
    """Raise the simulation binary's warnings at the caller of the run method."""
    for line in stderr.splitlines():
        if line.startswith(_SIMULATION_WARNING_PREFIX):
            warnings.warn(
                line.removeprefix(_SIMULATION_WARNING_PREFIX),
                UserWarning,
                stacklevel=3,
            )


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
