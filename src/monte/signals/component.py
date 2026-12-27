from __future__ import annotations

from dataclasses import dataclass
import math
import struct
from typing import Any, Mapping, Sequence

from .signal import (
    Signal,
    _find_instruments,
    _readable_value,
    _require_optional_signal,
    _require_signal,
    _signal_list,
)


def _readable_ref(value: Any) -> str:
    if isinstance(value, Signal):
        if value.name == "Constant" and "value" in value.params:
            return _readable_value(value.params["value"])
        if value.name == "TimeClock":
            return value.readable_str()
        return value.name
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return "[" + ", ".join(_readable_ref(item) for item in value) + "]"
    if isinstance(value, Mapping):
        items = ", ".join(
            f"{key}: {_readable_ref(item)}" for key, item in value.items()
        )
        return f"{{{items}}}"
    return _readable_value(value)


def _compact_readable_ref(value: Any) -> str:
    if isinstance(value, Signal):
        return value._compact_readable_str()
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return "[" + ", ".join(_compact_readable_ref(item) for item in value) + "]"
    if isinstance(value, Mapping):
        items = ", ".join(
            f"{key}: {_compact_readable_ref(item)}" for key, item in value.items()
        )
        return f"{{{items}}}"
    return _readable_value(value)


def _prefixed_lines(
    text: str,
    first_prefix: str,
    rest_prefix: str | None = None,
) -> list[str]:
    lines = text.splitlines()
    if not lines:
        return []
    rest_prefix = first_prefix if rest_prefix is None else rest_prefix
    return [first_prefix + lines[0], *(rest_prefix + line for line in lines[1:])]


def _readable_weight(value: int | float) -> str:
    sign = "-" if value < 0 else "+"
    magnitude = abs(float(value))
    if magnitude and magnitude < 0.000001:
        label = f"{magnitude:.6g}"
    else:
        label = f"{magnitude:.6f}".rstrip("0").rstrip(".")
    return f"{sign}{label}"


@dataclass(frozen=True)
class Accumulator(Signal):
    """Accumulate input values, snapshot on a signal, and optionally reset."""

    def __init__(
        self,
        input_signal: Signal,
        snap_signal: Signal,
        reset_signal: Signal | None = None,
        *,
        invalid_as_zero: bool = True,
    ) -> None:
        _require_signal("input_signal", input_signal)
        _require_signal("snap_signal", snap_signal)
        _require_optional_signal("reset_signal", reset_signal)
        if not isinstance(invalid_as_zero, bool):
            raise TypeError("invalid_as_zero must be a boolean")
        super().__init__(
            name="Accumulator",
            params={
                "input_signal": input_signal,
                "snap_signal": snap_signal,
                "reset_signal": reset_signal,
                # Omit the default to preserve existing Signal IDs.
                **({} if invalid_as_zero else {"invalid_as_zero": False}),
            },
        )

    @property
    def input_signal(self) -> Signal:
        return self.params["input_signal"]

    @property
    def snap_signal(self) -> Signal:
        return self.params["snap_signal"]

    @property
    def reset_signal(self) -> Signal | None:
        return self.params["reset_signal"]

    @property
    def invalid_as_zero(self) -> bool:
        return self.params.get("invalid_as_zero", True)

    def _readable_str(self) -> str:
        label = (
            "Accumulator("
            f"input={_readable_ref(self.input_signal)}, "
            f"snap={_readable_ref(self.snap_signal)}"
        )
        if self.reset_signal is not None:
            label += f", reset={_readable_ref(self.reset_signal)}"
        if not self.invalid_as_zero:
            label += ", invalid_as_zero=False"
        return f"{label})"

    @property
    def required_instruments(self) -> set[str]:
        return _find_instruments(self.params)


AGGREGATE_MODES = ("sum", "delta", "min", "max", "mean", "first", "last", "count")


@dataclass(frozen=True)
class Aggregate(Signal):
    """Aggregate an input's samples over a run, from ``start_ns`` on.

    Samples at every end of packet, or each time ``sample_signal`` turns
    nonzero (as a ``TimeClock`` does on each tick). Invalid samples are
    skipped. ``delta`` sums the input's change between samples, which turns a
    running count such as ``MarketDataCounter`` into the window's increase.
    """

    def __init__(
        self,
        input_signal: Signal,
        mode: str,
        sample_signal: Signal | None = None,
        start_ns: int | None = None,
    ) -> None:
        _require_signal("input_signal", input_signal)
        _require_optional_signal("sample_signal", sample_signal)
        if mode not in AGGREGATE_MODES:
            raise ValueError("mode must be one of " + ", ".join(AGGREGATE_MODES))
        if start_ns is not None and (
            isinstance(start_ns, bool) or not isinstance(start_ns, int) or start_ns < 0
        ):
            raise ValueError("start_ns must be a non-negative integer or None")
        super().__init__(
            name="Aggregate",
            params={
                "input_signal": input_signal,
                "mode": mode,
                "sample_signal": sample_signal,
                "start_ns": start_ns,
            },
        )

    @property
    def input_signal(self) -> Signal:
        return self.params["input_signal"]

    @property
    def mode(self) -> str:
        return str(self.params["mode"])

    @property
    def sample_signal(self) -> Signal | None:
        return self.params["sample_signal"]

    @property
    def start_ns(self) -> int | None:
        return self.params["start_ns"]

    def _readable_str(self) -> str:
        label = f"Aggregate({self.mode}, input={_readable_ref(self.input_signal)}"
        if self.sample_signal is not None:
            label += f", sample={_readable_ref(self.sample_signal)}"
        if self.start_ns is not None:
            label += f", start_ns={self.start_ns}"
        return f"{label})"

    @property
    def required_instruments(self) -> set[str]:
        return _find_instruments(self.params)


@dataclass(frozen=True)
class Hold(Signal):
    """Hold the latest input value when an update signal permits a refresh."""

    def __init__(
        self,
        input_signal: Signal,
        update_signal: Signal,
    ) -> None:
        _require_signal("input_signal", input_signal)
        _require_signal("update_signal", update_signal)
        super().__init__(
            name="Hold",
            params={
                "input_signal": input_signal,
                "update_signal": update_signal,
            },
        )

    @property
    def input_signal(self) -> Signal:
        return self.params["input_signal"]

    @property
    def update_signal(self) -> Signal:
        return self.params["update_signal"]

    def _readable_str(self) -> str:
        return (
            "Hold("
            f"input={_readable_ref(self.input_signal)}, "
            f"update={_readable_ref(self.update_signal)}"
            ")"
        )

    @property
    def required_instruments(self) -> set[str]:
        return _find_instruments(self.params)


@dataclass(frozen=True)
class PreviousPacket(Signal):
    """Emit the input signal's value from the previous packet."""

    def __init__(self, input_signal: Signal) -> None:
        _require_signal("input_signal", input_signal)
        super().__init__(
            name="PreviousPacket",
            params={"input_signal": input_signal},
        )

    @property
    def input_signal(self) -> Signal:
        return self.params["input_signal"]

    def _readable_str(self) -> str:
        return f"PreviousPacket(input={_readable_ref(self.input_signal)})"

    @property
    def required_instruments(self) -> set[str]:
        return _find_instruments(self.params)


@dataclass(frozen=True)
class Constant(Signal):
    """Numeric constant signal used inside signal graphs."""

    def __init__(self, value: int | float) -> None:
        super().__init__(name="Constant", params={"value": value})

    @property
    def value(self) -> int | float:
        return self.params["value"]

    def _readable_str(self) -> str:
        return f"Constant({self.value})"

    def _compact_readable_str(self) -> str:
        return _readable_value(self.value)

    @property
    def required_instruments(self) -> set[str]:
        return set()


@dataclass(frozen=True)
class Invalid(Signal):
    """Signal that is always invalid."""

    def __init__(self) -> None:
        super().__init__(name="Invalid")

    def _readable_str(self) -> str:
        return "Invalid()"

    @property
    def required_instruments(self) -> set[str]:
        return set()


@dataclass(frozen=True)
class TimeClock(Signal):
    """Time-based clock signal that ticks at a fixed second interval."""

    def __init__(self, interval_seconds: int | float) -> None:
        super().__init__(
            name="TimeClock",
            params={"interval_seconds": interval_seconds},
        )

    @property
    def interval_seconds(self) -> int | float:
        return self.params["interval_seconds"]

    def _readable_str(self) -> str:
        return f"TimeClock({self.interval_seconds}s)"

    @property
    def required_instruments(self) -> set[str]:
        return set()


@dataclass(frozen=True)
class Now(Signal):
    """Timestamp in integer nanoseconds of the packet or clock event being applied."""

    def __init__(self) -> None:
        super().__init__(name="Now")

    def _readable_str(self) -> str:
        return "Now()"

    @property
    def required_instruments(self) -> set[str]:
        return set()


@dataclass(frozen=True)
class Cond(Signal):
    """Select between two signals based on a condition signal."""

    def __init__(
        self,
        condition: Signal,
        signal_if_true: Signal,
        signal_if_false: Signal,
    ) -> None:
        _require_signal("condition", condition)
        _require_signal("signal_if_true", signal_if_true)
        _require_signal("signal_if_false", signal_if_false)
        super().__init__(
            name="Cond",
            params={
                "condition": condition,
                "signal_if_true": signal_if_true,
                "signal_if_false": signal_if_false,
            },
        )

    @property
    def condition(self) -> Signal:
        return self.params["condition"]

    @property
    def signal_if_true(self) -> Signal:
        return self.params["signal_if_true"]

    @property
    def signal_if_false(self) -> Signal:
        return self.params["signal_if_false"]

    def _readable_str(self) -> str:
        return (
            "Cond("
            f"condition={_readable_ref(self.condition)}, "
            f"true={_readable_ref(self.signal_if_true)}, "
            f"false={_readable_ref(self.signal_if_false)}"
            ")"
        )

    @property
    def required_instruments(self) -> set[str]:
        return (
            self.condition.required_instruments
            | self.signal_if_true.required_instruments
            | self.signal_if_false.required_instruments
        )


@dataclass(frozen=True)
class Expression(Signal):
    """Evaluate an expression over positional child signals."""

    def __init__(
        self,
        expression: str,
        signals: Sequence[Signal],
    ) -> None:
        super().__init__(
            name="Expression",
            params={"expression": expression, "signals": _signal_list(signals)},
        )

    @property
    def expression(self) -> str:
        return str(self.params["expression"])

    @property
    def signals(self) -> list[Signal]:
        return self.params["signals"]

    def _readable_str(self) -> str:
        return f"Expression({self.expression})"

    def _expanded_readable_str(
        self,
        label: str,
        expanded_dependencies: list[tuple[str, list[str]]],
    ) -> str | None:
        refs = [_compact_readable_ref(signal) for signal in self.signals]
        if (
            self.expression != "s0+s1"
            or len(refs) != 2
            or all("\n" not in ref for ref in refs)
        ):
            return None
        dependency_lines = dict(expanded_dependencies)
        refs = [
            "\n".join(dependency_lines.get(f"s{index}", [ref]))
            if "\n" in ref
            else ref
            for index, ref in enumerate(refs)
        ]
        lines = ["Expression("]
        lines.extend(_prefixed_lines(refs[0], "  "))
        lines.extend(_prefixed_lines(refs[1], "  + ", "    "))
        lines.append(")")
        return "\n".join(lines)

    def _compact_readable_str(self) -> str:
        if len(self.signals) == 1:
            return (
                f"Expression({self.expression}, "
                f"s0={_compact_readable_ref(self.signals[0])})"
            )
        return self._readable_str()

    @property
    def required_instruments(self) -> set[str]:
        return set.union(*[signal.required_instruments for signal in self.signals])


@dataclass(frozen=True)
class EMA(Signal):
    """Exponential moving average driven by an explicit clock signal."""

    def __init__(
        self,
        input: Signal,
        clock: Signal,
        length: Signal,
    ) -> None:
        _require_signal("input", input)
        _require_signal("clock", clock)
        _require_signal("length", length)
        super().__init__(
            name="EMA",
            params={"input": input, "clock": clock, "length": length},
        )

    @property
    def input(self) -> Signal:
        return self.params["input"]

    @property
    def clock(self) -> Signal:
        return self.params["clock"]

    @property
    def length(self) -> Signal:
        return self.params["length"]

    def _readable_str(self) -> str:
        return (
            "EMA("
            f"input={_readable_ref(self.input)}, "
            f"length={_readable_ref(self.length)}, "
            f"clock={_readable_ref(self.clock)}"
            ")"
        )

    @property
    def required_instruments(self) -> set[str]:
        return set.union(*[signal.required_instruments for signal in [self.input, self.clock, self.length]])


@dataclass(frozen=True)
class WeightedEMA(Signal):
    """Weighted exponential moving average over an input signal."""

    def __init__(
        self,
        input: Signal,
        weight: Signal,
        clock: Signal,
        length: Signal,
    ) -> None:
        _require_signal("input", input)
        _require_signal("weight", weight)
        _require_signal("clock", clock)
        _require_signal("length", length)
        super().__init__(
            name="WeightedEMA",
            params={
                "input": input,
                "weight": weight,
                "clock": clock,
                "length": length,
            },
        )

    @property
    def input(self) -> Signal:
        return self.params["input"]

    @property
    def weight(self) -> Signal:
        return self.params["weight"]

    @property
    def clock(self) -> Signal:
        return self.params["clock"]

    @property
    def length(self) -> Signal:
        return self.params["length"]

    def _readable_str(self) -> str:
        return (
            "WeightedEMA("
            f"input={_readable_ref(self.input)}, "
            f"weight={_readable_ref(self.weight)}, "
            f"length={_readable_ref(self.length)}, "
            f"clock={_readable_ref(self.clock)}"
            ")"
        )

    def _compact_readable_str(self) -> str:
        return (
            "WeightedEMA("
            f"input={_compact_readable_ref(self.input)}, "
            f"weight={_compact_readable_ref(self.weight)}, "
            f"length={_compact_readable_ref(self.length)}, "
            f"clock={_compact_readable_ref(self.clock)}"
            ")"
        )

    @property
    def required_instruments(self) -> set[str]:
        return set.union(
            *[
                signal.required_instruments
                for signal in [self.input, self.weight, self.clock, self.length]
            ]
        )


@dataclass(frozen=True)
class EWCovariance(Signal):
    """Online continuous-time exponentially-weighted covariance, correlation, beta, R^2, or residual."""

    VALID_OUTPUTS = frozenset({"beta", "corr", "cov", "residual", "r2"})

    def __init__(
        self,
        x: Signal,
        y: Signal,
        clock: Signal,
        *,
        output: str = "beta",
        half_life_s: int | float = 300.0,
        min_samples: int = 10,
        min_var: int | float = 1e-12,
        demean: bool = True,
        min_w_sum: int | float = 0.0,
    ) -> None:
        _require_signal("x", x)
        _require_signal("y", y)
        _require_signal("clock", clock)
        if not isinstance(output, str) or output not in self.VALID_OUTPUTS:
            raise ValueError(f"output must be one of {sorted(self.VALID_OUTPUTS)}")
        if isinstance(min_samples, bool) or not isinstance(min_samples, int) or min_samples < 2:
            raise ValueError("min_samples must be an integer >= 2")
        if not isinstance(demean, bool):
            raise ValueError("demean must be a bool")
        for field, value in (
            ("half_life_s", half_life_s), ("min_var", min_var), ("min_w_sum", min_w_sum)
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
                or value < 0
            ):
                raise ValueError(f"{field} must be a finite non-negative number")
        if half_life_s == 0:
            raise ValueError("half_life_s must be positive")
        super().__init__(
            name="EWCovariance",
            params={
                "x": x,
                "y": y,
                "clock": clock,
                "output": output,
                "half_life_s": float(half_life_s),
                "min_samples": min_samples,
                "min_var": float(min_var) or 0.0,
                "demean": demean,
                "min_w_sum": float(min_w_sum) or 0.0,
            },
        )

    @property
    def x(self) -> Signal:
        return self.params["x"]

    @property
    def y(self) -> Signal:
        return self.params["y"]

    @property
    def clock(self) -> Signal:
        return self.params["clock"]

    @property
    def output(self) -> str:
        return self.params["output"]

    @property
    def half_life_s(self) -> float:
        return self.params["half_life_s"]

    @property
    def min_samples(self) -> int:
        return self.params["min_samples"]

    @property
    def min_var(self) -> float:
        return self.params["min_var"]

    @property
    def demean(self) -> bool:
        return self.params["demean"]

    @property
    def min_w_sum(self) -> float:
        return self.params["min_w_sum"]


@dataclass(frozen=True)
class RollingRank(Signal):
    """Rank or robust scale of the latest sample in a clocked window."""

    def __init__(
        self, input: Signal, clock: Signal, window: int, output: str = "rank",
        *, min_periods: int | None = None,
    ) -> None:
        _require_signal("input", input)
        _require_signal("clock", clock)
        if isinstance(window, bool) or not isinstance(window, int) or window < 2:
            raise ValueError("window must be an integer of at least 2")
        if output not in ("rank", "q25", "median", "q75", "iqr", "scaled"):
            raise ValueError("output must be rank, q25, median, q75, iqr, or scaled")
        params = {"input": input, "clock": clock, "window": window, "output": output}
        if min_periods is not None:
            if (
                isinstance(min_periods, bool)
                or not isinstance(min_periods, int)
                or not 2 <= min_periods <= window
            ):
                raise ValueError("min_periods must be an integer between 2 and window inclusive")
            # Preserve existing IDs for all full-window configurations.
            if min_periods != window:
                params["min_periods"] = min_periods
        super().__init__(name="RollingRank", params=params)

    @property
    def min_periods(self) -> int:
        """Effective number of observations required before publishing."""
        return self.params.get("min_periods", self.window)

    @property
    def input(self) -> Signal:
        return self.params["input"]

    @property
    def clock(self) -> Signal:
        return self.params["clock"]

    @property
    def window(self) -> int:
        return self.params["window"]

    @property
    def output(self) -> str:
        return self.params["output"]

    @property
    def required_instruments(self) -> set[str]:
        return self.input.required_instruments | self.clock.required_instruments


_BOLLINGER_BAND_OUTPUTS = ("middle", "upper", "lower", "percent_b")


@dataclass(frozen=True)
class BollingerBand(Signal):
    """One output of exponentially weighted Bollinger bands on an explicit clock.

    Samples ``input`` exactly when ``EMA(input, clock, length)`` would, so
    ``output="middle"`` equals that EMA. ``upper`` and ``lower`` are the middle
    plus and minus ``num_std`` standard deviations (floored at ``min_std`` when
    provided), and ``percent_b`` places the last sampled input within the band
    (0 at ``lower``, 1 at ``upper``).
    """

    def __init__(
        self,
        input: Signal,
        clock: Signal,
        length: Signal,
        num_std: Signal,
        output: str,
        min_std: Signal | None = None,
    ) -> None:
        _require_signal("input", input)
        _require_signal("clock", clock)
        _require_signal("length", length)
        _require_signal("num_std", num_std)
        _require_optional_signal("min_std", min_std)
        if output not in _BOLLINGER_BAND_OUTPUTS:
            raise ValueError(
                "output must be 'middle', 'upper', 'lower', or 'percent_b'"
            )
        super().__init__(
            name="BollingerBand",
            params={
                "input": input,
                "clock": clock,
                "length": length,
                "num_std": num_std,
                "output": output,
                # Omit the default to preserve existing Signal IDs.
                **({} if min_std is None else {"min_std": min_std}),
            },
        )

    @property
    def input(self) -> Signal:
        return self.params["input"]

    @property
    def clock(self) -> Signal:
        return self.params["clock"]

    @property
    def length(self) -> Signal:
        return self.params["length"]

    @property
    def num_std(self) -> Signal:
        return self.params["num_std"]

    @property
    def min_std(self) -> Signal | None:
        return self.params.get("min_std")

    @property
    def output(self) -> str:
        return str(self.params["output"])

    def _readable_str(self) -> str:
        label = (
            f"BollingerBand.{self.output}("
            f"input={_readable_ref(self.input)}, "
            f"length={_readable_ref(self.length)}, "
            f"num_std={_readable_ref(self.num_std)}, "
            f"clock={_readable_ref(self.clock)}"
        )
        if self.min_std is not None:
            label += f", min_std={_readable_ref(self.min_std)}"
        return f"{label})"

    @property
    def required_instruments(self) -> set[str]:
        return _find_instruments(self.params)


@dataclass(frozen=True)
class VolumeClockedEMA(Signal):
    """Exponential moving average whose decay advances by observed volume.

    By default the first input seeds the average. With `bias_corrected`, the
    average starts from zero and is divided by the weight it has accumulated,
    so the first input counts only for its own volume.
    """

    def __init__(
        self,
        input: Signal,
        weight: Signal,
        half_life: Signal,
        bias_corrected: bool = False,
    ) -> None:
        _require_signal("input", input)
        _require_signal("weight", weight)
        _require_signal("half_life", half_life)
        if not isinstance(bias_corrected, bool):
            raise ValueError("bias_corrected must be a bool")
        params = {
            "input": input,
            "weight": weight,
            "half_life": half_life,
        }
        # Omitted when False so existing signal ids are unchanged.
        if bias_corrected:
            params["bias_corrected"] = True
        super().__init__(name="VolumeClockedEMA", params=params)

    @property
    def input(self) -> Signal:
        return self.params["input"]

    @property
    def weight(self) -> Signal:
        return self.params["weight"]

    @property
    def half_life(self) -> Signal:
        return self.params["half_life"]

    @property
    def bias_corrected(self) -> bool:
        return bool(self.params.get("bias_corrected", False))

    def _readable_str(self) -> str:
        suffix = ", bias_corrected=True" if self.bias_corrected else ""
        return (
            "VolumeClockedEMA("
            f"input={_readable_ref(self.input)}, "
            f"weight={_readable_ref(self.weight)}, "
            f"half_life={_readable_ref(self.half_life)}{suffix}"
            ")"
        )

    @property
    def required_instruments(self) -> set[str]:
        return set.union(
            *[
                signal.required_instruments
                for signal in [self.input, self.weight, self.half_life]
            ]
        )


@dataclass(frozen=True)
class LinearCombination(Signal):
    """Weighted sum of child signals."""

    def __init__(
        self,
        weights: Sequence[int | float],
        signals: Sequence[Signal],
    ) -> None:
        signal_list = _signal_list(signals)
        if len(weights) != len(signal_list):
            raise ValueError("weights and signals must have the same length")
        super().__init__(
            name="LinearCombination",
            params={"weights": list(weights), "signals": signal_list},
        )

    @property
    def weights(self) -> list[int | float]:
        return self.params["weights"]

    @property
    def signals(self) -> list[Signal]:
        return self.params["signals"]

    def _readable_str(self) -> str:
        return (
            "LinearCombination("
            f"weights={_readable_value(self.weights)}, "
            f"signals={_readable_ref(self.signals)}"
            ")"
        )

    def _expanded_readable_str(
        self,
        label: str,
        expanded_dependencies: list[tuple[str, list[str]]],
    ) -> str | None:
        lines = ["LinearCombination("]
        for weight, signal in zip(self.weights, self.signals, strict=True):
            term_lines = signal.readable_str(expand=True).splitlines()
            if not term_lines:
                continue
            lines.append(f"  {_readable_weight(weight)} * {term_lines[0]}")
            lines.extend(f"    {line}" for line in term_lines[1:])
        lines.append(")")
        return "\n".join(lines)

    def _compact_readable_str(self) -> str:
        lines = ["LinearCombination("]
        for weight, signal in zip(self.weights, self.signals, strict=True):
            term = f"{_readable_weight(weight)} * {_compact_readable_ref(signal)}"
            lines.extend(_prefixed_lines(term, "  ", "    "))
        lines.append(")")
        return "\n".join(lines)

    @property
    def required_instruments(self) -> set[str]:
        return set.union(*[signal.required_instruments for signal in self.signals])


_VALID_TREE_ENSEMBLE_LINKS = frozenset({"identity", "logistic", "exp"})


def _require_sequence(value: Any, field: str) -> Sequence[Any]:
    if not isinstance(value, Sequence) or isinstance(value, str | bytes | bytearray):
        raise ValueError(f"{field} must be a sequence")
    return value


def _parse_int_sequence(value: Any, field: str) -> list[int]:
    seq = _require_sequence(value, field)
    result: list[int] = []
    for i, item in enumerate(seq):
        if isinstance(item, bool) or not isinstance(item, int):
            raise ValueError(f"{field}[{i}] must be an int")
        result.append(item)
    return result


def _parse_f32_sequence(value: Any, field: str) -> list[float]:
    seq = _require_sequence(value, field)
    result: list[float] = []
    for i, item in enumerate(seq):
        if isinstance(item, bool) or not isinstance(item, int | float):
            raise ValueError(f"{field}[{i}] must be a finite number")
        val = float(item)
        if not math.isfinite(val):
            raise ValueError(f"{field}[{i}] must be finite")
        try:
            packed = struct.pack("<f", val)
        except OverflowError as exc:
            raise ValueError(f"{field}[{i}] must be finite in f32") from exc
        if not math.isfinite(struct.unpack("<f", packed)[0]):
            raise ValueError(f"{field}[{i}] must be finite in f32")
        result.append(0.0 if val == 0.0 else val)
    return result


def _parse_bool_sequence(value: Any, field: str) -> list[bool]:
    seq = _require_sequence(value, field)
    result: list[bool] = []
    for i, item in enumerate(seq):
        if isinstance(item, bool):
            result.append(item)
        elif isinstance(item, int) and item in (0, 1):
            result.append(bool(item))
        else:
            raise ValueError(f"{field}[{i}] must be a bool or 0/1")
    return result


def _verify_tree_acyclic(
    left_children: Sequence[int],
    right_children: Sequence[int],
    tree_index: int,
) -> None:
    n_nodes = len(left_children)
    state = [0] * n_nodes  # 0 = unvisited, 1 = visiting, 2 = done
    stack: list[tuple[int, bool]] = []
    for start in range(n_nodes):
        if state[start] != 0:
            continue
        stack.append((start, False))
        while stack:
            node_idx, expanded = stack.pop()
            if expanded:
                state[node_idx] = 2
                continue
            if state[node_idx] == 2:
                continue
            if state[node_idx] == 1:
                raise ValueError(f"trees[{tree_index}] contains a cycle")
            state[node_idx] = 1
            stack.append((node_idx, True))
            left = left_children[node_idx]
            right = right_children[node_idx]
            if left != -1:
                stack.append((right, False))
                stack.append((left, False))


def _normalize_tree(tree: Mapping[str, Any], num_features: int, tree_index: int) -> dict[str, Any]:
    if not isinstance(tree, Mapping):
        raise ValueError(f"trees[{tree_index}] must be a mapping")
    required_keys = (
        "split_indices",
        "split_conditions",
        "left_children",
        "right_children",
        "default_left",
    )
    for key in required_keys:
        if key not in tree:
            raise ValueError(f"trees[{tree_index}] missing required key '{key}'")

    split_indices = _parse_int_sequence(tree["split_indices"], f"trees[{tree_index}].split_indices")
    split_conditions = _parse_f32_sequence(
        tree["split_conditions"], f"trees[{tree_index}].split_conditions"
    )
    left_children = _parse_int_sequence(tree["left_children"], f"trees[{tree_index}].left_children")
    right_children = _parse_int_sequence(
        tree["right_children"], f"trees[{tree_index}].right_children"
    )
    default_left = _parse_bool_sequence(tree["default_left"], f"trees[{tree_index}].default_left")

    n_nodes = len(left_children)
    if n_nodes == 0:
        raise ValueError(f"trees[{tree_index}] must contain at least one node")
    if (
        len(split_indices) != n_nodes
        or len(split_conditions) != n_nodes
        or len(right_children) != n_nodes
        or len(default_left) != n_nodes
    ):
        raise ValueError(f"trees[{tree_index}] node arrays must have equal lengths")

    for i in range(n_nodes):
        left = left_children[i]
        right = right_children[i]
        if left == -1 and right == -1:
            continue
        if not (0 <= left < n_nodes and 0 <= right < n_nodes):
            raise ValueError(
                f"trees[{tree_index}] node {i} has invalid child indices ({left}, {right})"
            )
        feat = split_indices[i]
        if not (0 <= feat < num_features):
            raise ValueError(
                f"trees[{tree_index}] node {i} split_index {feat} out of range for {num_features} signals"
            )

    _verify_tree_acyclic(left_children, right_children, tree_index)

    return {
        "split_indices": split_indices,
        "split_conditions": split_conditions,
        "left_children": left_children,
        "right_children": right_children,
        "default_left": default_left,
    }


@dataclass(frozen=True)
class TreeEnsemble(Signal):
    """Gradient-boosted decision tree ensemble over ordered child signals."""

    def __init__(
        self,
        signals: Sequence[Signal],
        trees: Sequence[Mapping[str, Any]],
        base_margin: int | float = 0.0,
        link: str = "identity",
        allow_missing: bool = False,
        clock: Signal | None = None,
    ) -> None:
        if isinstance(base_margin, bool) or not isinstance(base_margin, int | float):
            raise ValueError("base_margin must be a finite number")
        base_margin_f = float(base_margin)
        if not (base_margin_f == base_margin_f and abs(base_margin_f) != float("inf")):
            raise ValueError("base_margin must be finite")
        if link not in _VALID_TREE_ENSEMBLE_LINKS:
            raise ValueError(
                f"unsupported link '{link}'; expected one of {sorted(_VALID_TREE_ENSEMBLE_LINKS)}"
            )
        if not isinstance(allow_missing, bool):
            raise ValueError("allow_missing must be a bool")

        _require_optional_signal("clock", clock)
        signal_list = _signal_list(signals)
        normalized_trees = [
            _normalize_tree(tree, len(signal_list), idx) for idx, tree in enumerate(trees)
        ]
        params: dict[str, Any] = {
            "signals": signal_list,
            "trees": normalized_trees,
        }
        if base_margin_f != 0.0:
            params["base_margin"] = base_margin_f
        if link != "identity":
            params["link"] = link
        if allow_missing:
            params["allow_missing"] = True
        if clock is not None:
            params["clock"] = clock
        super().__init__(name="TreeEnsemble", params=params)

    @property
    def signals(self) -> list[Signal]:
        return self.params["signals"]

    @property
    def trees(self) -> list[dict[str, Any]]:
        return self.params["trees"]

    @property
    def base_margin(self) -> float:
        return float(self.params.get("base_margin", 0.0))

    @property
    def link(self) -> str:
        return str(self.params.get("link", "identity"))

    @property
    def allow_missing(self) -> bool:
        return bool(self.params.get("allow_missing", False))

    @property
    def clock(self) -> Signal | None:
        return self.params.get("clock")

    def _readable_str(self) -> str:
        extras = []
        if self.base_margin != 0.0:
            extras.append(f"base_margin={_readable_value(self.base_margin)}")
        if self.link != "identity":
            extras.append(f"link={self.link!r}")
        if self.allow_missing:
            extras.append("allow_missing=True")
        suffix = f", {', '.join(extras)}" if extras else ""
        return (
            "TreeEnsemble("
            f"trees={len(self.trees)}, "
            f"signals={_readable_ref(self.signals)}{suffix}"
            ")"
        )

    @property
    def required_instruments(self) -> set[str]:
        insts: set[str] = set()
        for signal in self.signals:
            insts.update(signal.required_instruments)
        if self.clock is not None:
            insts.update(self.clock.required_instruments)
        return insts


@dataclass(frozen=True)
class TimeLag(Signal):
    """Event-time lagged value of another numeric signal."""

    def __init__(
        self,
        input: Signal,
        lag_seconds: int | float,
    ) -> None:
        if not isinstance(input, Signal):
            raise TypeError("TimeLag input must be a Signal")
        if (
            not isinstance(lag_seconds, int | float)
            or isinstance(lag_seconds, bool)
            # Rust rounds positive half-nanoseconds up before converting to u64.
            or not 0.5 <= lag_seconds * 1_000_000_000 < 2**64
        ):
            raise ValueError("lag_seconds must round to a positive u64 nanosecond duration")
        super().__init__(
            name="TimeLag",
            params={"input": input, "lag_seconds": float(lag_seconds)},
        )

    @property
    def input(self) -> Signal:
        return self.params["input"]

    @property
    def lag_seconds(self) -> float:
        return float(self.params["lag_seconds"])

    def _readable_str(self) -> str:
        return f"TimeLag({_readable_ref(self.input)}, {self.lag_seconds}s)"

    @property
    def required_instruments(self) -> set[str]:
        return set(self.input.required_instruments)


__all__ = [
    "Accumulator",
    "BollingerBand",
    "RollingRank",
    "Cond",
    "Constant",
    "EMA",
    "EWCovariance",
    "Expression",
    "Hold",
    "Invalid",
    "LinearCombination",
    "Now",
    "PreviousPacket",
    "TimeClock",
    "TimeLag",
    "TreeEnsemble",
    "VolumeClockedEMA",
    "WeightedEMA",
]
