"""Fixed-maturity rate and yield-tokenization Signals."""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Any

from .component import _compact_readable_ref, _readable_ref
from .signal import Signal, _require_signal

_VALID_EXPIRY_UNITS = frozenset({"years", "seconds"})


def _validated_expiry_s(expiry_s: int) -> int:
    if isinstance(expiry_s, bool) or not isinstance(expiry_s, int) or expiry_s <= 0:
        raise ValueError("expiry_s must be a positive integer UNIX timestamp in seconds")
    if expiry_s * 1_000_000_000 > (1 << 64) - 1:
        raise ValueError("expiry_s overflows u64 nanoseconds")
    return expiry_s


def _validated_duration_s(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a number of seconds")
    value = float(value)
    if not (math.isfinite(value) and value * 1e9 >= 1.0 and value * 1e9 < 2.0**64):
        raise ValueError(f"{name} must be positive and fit u64 nanoseconds")
    return value


@dataclass(frozen=True)
class TimeToExpiry(Signal):
    """Remaining time until a fixed UNIX expiry timestamp (`years` or `seconds`)."""

    def __init__(self, expiry_s: int, unit: str = "years") -> None:
        expiry_s = _validated_expiry_s(expiry_s)
        if unit not in _VALID_EXPIRY_UNITS:
            raise ValueError("unit must be 'years' or 'seconds'")
        params: dict[str, Any] = {"expiry_s": expiry_s}
        if unit != "years":
            params["unit"] = unit
        super().__init__(name="TimeToExpiry", params=params)

    @property
    def expiry_s(self) -> int:
        return int(self.params["expiry_s"])

    @property
    def unit(self) -> str:
        return str(self.params.get("unit", "years"))

    def _readable_str(self) -> str:
        suffix = f", unit={self.unit}" if self.unit != "years" else ""
        return f"TimeToExpiry(expiry_s={self.expiry_s}{suffix})"


@dataclass(frozen=True)
class ImpliedApy(Signal):
    """Annualized implied APY from a zero-coupon PT (or YT) price Signal and expiry."""

    def __init__(
        self,
        input: Signal,
        expiry_s: int,
        is_yt_price: bool = False,
    ) -> None:
        _require_signal("input", input)
        expiry_s = _validated_expiry_s(expiry_s)
        if not isinstance(is_yt_price, bool):
            raise ValueError("is_yt_price must be a bool")
        params: dict[str, Any] = {"input": input, "expiry_s": expiry_s}
        if is_yt_price:
            params["is_yt_price"] = True
        super().__init__(name="ImpliedApy", params=params)

    @property
    def input(self) -> Signal:
        return self.params["input"]

    @property
    def expiry_s(self) -> int:
        return int(self.params["expiry_s"])

    @property
    def is_yt_price(self) -> bool:
        return bool(self.params.get("is_yt_price", False))

    def _readable_str(self) -> str:
        suffix = ", is_yt_price" if self.is_yt_price else ""
        return (
            f"ImpliedApy(input={_readable_ref(self.input)}, "
            f"expiry_s={self.expiry_s}{suffix})"
        )

    def _compact_readable_str(self) -> str:
        suffix = ", is_yt_price" if self.is_yt_price else ""
        return (
            f"ImpliedApy(input={_compact_readable_ref(self.input)}, "
            f"expiry_s={self.expiry_s}{suffix})"
        )


@dataclass(frozen=True)
class RealizedApy(Signal):
    """Annualized growth of an index Signal, such as Pendle's `pyIndex`, over `window_s`."""

    def __init__(
        self,
        input: Signal,
        window_s: float,
        min_window_s: float | None = None,
    ) -> None:
        _require_signal("input", input)
        window_s = _validated_duration_s("window_s", window_s)
        params: dict[str, Any] = {"input": input, "window_s": window_s}
        if min_window_s is not None:
            min_window_s = _validated_duration_s("min_window_s", min_window_s)
            if min_window_s > window_s:
                raise ValueError("min_window_s must be at most window_s")
            if min_window_s != window_s:
                params["min_window_s"] = min_window_s
        super().__init__(name="RealizedApy", params=params)

    @property
    def input(self) -> Signal:
        return self.params["input"]

    @property
    def window_s(self) -> float:
        return float(self.params["window_s"])

    @property
    def min_window_s(self) -> float:
        return float(self.params.get("min_window_s", self.window_s))

    def _readable_str(self) -> str:
        return f"RealizedApy(input={_readable_ref(self.input)}, {self._windows_str()})"

    def _compact_readable_str(self) -> str:
        return f"RealizedApy(input={_compact_readable_ref(self.input)}, {self._windows_str()})"

    def _windows_str(self) -> str:
        suffix = f", min_window_s={self.min_window_s:g}" if "min_window_s" in self.params else ""
        return f"window_s={self.window_s:g}{suffix}"


__all__ = [
    "ImpliedApy",
    "RealizedApy",
    "TimeToExpiry",
]
