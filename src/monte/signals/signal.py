from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from monte.market_data.venue_names import canonicalize_payload
from monte._hashing import canonical_json_digest

JsonObject = dict[str, Any]
# Checked first: a converted model is mostly numbers, and the checks for
# `Mapping` and `Sequence` are slow.
_SCALARS = (bool, int, float, str)


def _json_value(value: Any, *, signal_refs: bool = True) -> Any:
    if isinstance(value, _SCALARS):
        return value
    if isinstance(value, Signal):
        return value.id if signal_refs else value.to_json()
    if isinstance(value, Mapping):
        return {
            str(key): _json_value(item, signal_refs=signal_refs)
            for key, item in value.items()
        }
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return [_json_value(item, signal_refs=signal_refs) for item in value]
    return value


@dataclass(frozen=True)
class Signal:
    """Generic Signal definition used to generate JSON specs."""

    name: str
    params: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        # A renamed venue's old name (`KURU.MONUSDC`) is stored as its current
        # one, so either name gives the same Signal and the same ID.
        object.__setattr__(self, "params", canonicalize_payload(dict(self.params)))

    def __add__(self, other: object) -> object:
        return self._binary_expression("s0+s1", other)

    def __radd__(self, other: object) -> object:
        return self._reverse_binary_expression("s0+s1", other)

    def __sub__(self, other: object) -> object:
        return self._binary_expression("s0-s1", other)

    def __rsub__(self, other: object) -> object:
        return self._reverse_binary_expression("s0-s1", other)

    def __mul__(self, other: object) -> object:
        return self._binary_expression("s0*s1", other)

    def __rmul__(self, other: object) -> object:
        return self._reverse_binary_expression("s0*s1", other)

    def __truediv__(self, other: object) -> object:
        return self._binary_expression("s0/s1", other)

    def __rtruediv__(self, other: object) -> object:
        return self._reverse_binary_expression("s0/s1", other)

    def __pow__(self, other: object, modulo: object | None = None) -> object:
        if modulo is not None:
            return NotImplemented
        return self._binary_expression("pow(s0,s1)", other)

    def __rpow__(self, other: object) -> object:
        return self._reverse_binary_expression("pow(s0,s1)", other)

    def __neg__(self) -> "Signal":
        from .component import Expression

        return Expression("-s0", [self])

    def __abs__(self) -> "Signal":
        from .component import Expression

        return Expression("abs(s0)", [self])

    def __lt__(self, other: object) -> object:
        return self._binary_expression("s0<s1", other)

    def __le__(self, other: object) -> object:
        return self._binary_expression("s0<=s1", other)

    def __gt__(self, other: object) -> object:
        return self._binary_expression("s0>s1", other)

    def __ge__(self, other: object) -> object:
        return self._binary_expression("s0>=s1", other)

    def _binary_expression(self, expression: str, other: object) -> object:
        other_signal = self._coerce_operand(other)
        if other_signal is None:
            return NotImplemented
        from .component import Expression

        return Expression(expression, [self, other_signal])

    def _reverse_binary_expression(self, expression: str, other: object) -> object:
        other_signal = self._coerce_operand(other)
        if other_signal is None:
            return NotImplemented
        from .component import Expression

        return Expression(expression, [other_signal, self])

    @staticmethod
    def _coerce_operand(value: object) -> "Signal | None":
        if isinstance(value, Signal):
            return value
        if isinstance(value, int | float) and not isinstance(value, bool):
            from .component import Constant

            return Constant(value)
        return None

    @property
    def id(self) -> str:
        digest = canonical_json_digest(_json_value(self.params, signal_refs=True), 16)
        return f"{self.name}:{digest}"

    def to_json(self) -> JsonObject:
        return {
            "id": self.id,
            "type": self.name,
            **_json_value(self.params, signal_refs=True),
        }

    def dependencies(self) -> list["Signal"]:
        deps: dict[str, Signal] = {}
        _collect_signal_dependencies(self.params, deps)
        return list(deps.values())

    def closure(self) -> list["Signal"]:
        signals: dict[str, Signal] = {}
        _collect_signal_closure(self, signals)
        return list(signals.values())

    def readable_str(self, expand: bool = False) -> str:
        label = self._readable_str()
        if not expand:
            return label
        expanded_dependencies = [
            (dependency_label, dependency.readable_str(expand=expand).splitlines())
            for dependency_label, dependency in _labeled_signal_dependencies(self)
        ]
        if self.name == "Expression" and len(expanded_dependencies) == 1:
            dependency_label, dependency_lines = expanded_dependencies[0]
            if len(dependency_lines) == 1 and label.endswith(")"):
                return f"{label[:-1]}, {dependency_label}={dependency_lines[0]})"
        expanded_label = self._expanded_readable_str(label, expanded_dependencies)
        if expanded_label is not None:
            return expanded_label
        lines = [label]
        for dependency_label, dependency_lines in expanded_dependencies:
            lines.append(f"  {dependency_label}: {dependency_lines[0]}")
            lines.extend(f"  {line}" for line in dependency_lines[1:])
        return "\n".join(lines)

    def _readable_str(self) -> str:
        if not self.params:
            return self.name
        params = ", ".join(
            f"{key}={_readable_value(value)}" for key, value in self.params.items()
        )
        return f"{self.name}({params})"

    def _expanded_readable_str(
        self,
        label: str,
        expanded_dependencies: list[tuple[str, list[str]]],
    ) -> str | None:
        return None

    def _compact_readable_str(self) -> str:
        return self._readable_str()

    @property
    def required_instruments(self) -> set[str]:
        return _find_instruments(self.params)

    def instruments(self) -> set[str]:
        return self.required_instruments


def _require_signal(field: str, value: object) -> None:
    if not isinstance(value, Signal):
        raise TypeError(f"{field} must be a Signal, got {type(value).__name__}")


def _require_optional_signal(field: str, value: object) -> None:
    if value is not None and not isinstance(value, Signal):
        raise TypeError(f"{field} must be a Signal or None, got {type(value).__name__}")


def _signal_list(signals: Sequence[Signal]) -> list[Signal]:
    if isinstance(signals, Mapping):
        raise TypeError("signals must be a sequence of Signals")
    result = list(signals)
    for idx, signal in enumerate(result):
        _require_signal(f"signals[{idx}]", signal)
    return result


def _find_instruments(value: Any) -> set[str]:
    instruments: set[str] = set()
    if isinstance(value, Signal):
        return value.required_instruments
    if isinstance(value, Mapping):
        instrument = value.get("instrument")
        if isinstance(instrument, str):
            instruments.add(instrument)
        for item in value.values():
            instruments.update(_find_instruments(item))
    elif isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for item in value:
            instruments.update(_find_instruments(item))
    return instruments


def _readable_value(value: Any) -> str:
    if isinstance(value, Signal):
        return value.readable_str()
    if isinstance(value, Mapping):
        items = ", ".join(
            f"{key}: {_readable_value(item)}" for key, item in value.items()
        )
        return f"{{{items}}}"
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return "[" + ", ".join(_readable_value(item) for item in value) + "]"
    if isinstance(value, str):
        return value
    return str(value)


def _labeled_signal_dependencies(signal: Signal) -> list[tuple[str, Signal]]:
    dependencies: list[tuple[str, Signal]] = []
    for key, value in signal.params.items():
        _collect_labeled_signal_dependencies(
            signal.name,
            str(key),
            value,
            dependencies,
        )
    return dependencies


def _collect_labeled_signal_dependencies(
    signal_name: str,
    label: str,
    value: Any,
    dependencies: list[tuple[str, Signal]],
) -> None:
    if isinstance(value, Signal):
        dependencies.append((_readable_dependency_label(label), value))
        return
    if isinstance(value, Mapping):
        parent_label = _readable_dependency_label(label)
        for key, item in value.items():
            _collect_labeled_signal_dependencies(
                signal_name,
                f"{parent_label}.{_readable_dependency_label(str(key))}",
                item,
                dependencies,
            )
        return
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        parent_label = _readable_dependency_label(label)
        for index, item in enumerate(value):
            item_label = (
                f"s{index}"
                if signal_name == "Expression" and label == "signals"
                else f"{parent_label}[{index}]"
            )
            _collect_labeled_signal_dependencies(
                signal_name,
                item_label,
                item,
                dependencies,
            )


def _readable_dependency_label(label: str) -> str:
    label = {
        "input_signal": "input",
        "snap_signal": "snap",
        "reset_signal": "reset",
        "signal_if_true": "true",
        "signal_if_false": "false",
        "observation_signal": "observation",
        "clock_signal": "clock",
        "threshold_signal": "threshold",
    }.get(label, label)
    if label.endswith("_signal"):
        return label[: -len("_signal")]
    return label


def _collect_signal_dependencies(value: Any, deps: dict[str, Signal]) -> None:
    if isinstance(value, _SCALARS):
        return
    if isinstance(value, Signal):
        deps.setdefault(value.id, value)
        return
    if isinstance(value, Mapping):
        for item in value.values():
            _collect_signal_dependencies(item, deps)
        return
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for item in value:
            _collect_signal_dependencies(item, deps)


def _collect_signal_closure(signal: Signal, signals: dict[str, Signal]) -> None:
    for dep in signal.dependencies():
        _collect_signal_closure(dep, signals)
    signals.setdefault(signal.id, signal)


__all__ = [
    "JsonObject",
    "Signal",
]
