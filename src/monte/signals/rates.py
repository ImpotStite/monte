"""Fixed-maturity rate and yield-tokenization Signals."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .component import _compact_readable_ref, _readable_ref
from .signal import Signal

_VALID_EXPIRY_UNITS = frozenset({"years", "seconds"})


def _validated_expiry_s(expiry_s: int) -> int:
    if isinstance(expiry_s, bool) or not isinstance(expiry_s, int) or expiry_s <= 0:
        raise ValueError("expiry_s must be a positive integer UNIX timestamp in seconds")
    if expiry_s * 1_000_000_000 > (1 << 64) - 1:
        raise ValueError("expiry_s overflows u64 nanoseconds")
    return expiry_s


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
        input: Signal | Mapping[str, Any],
        expiry_s: int,
        is_yt_price: bool = False,
    ) -> None:
        expiry_s = _validated_expiry_s(expiry_s)
        if not isinstance(is_yt_price, bool):
            raise ValueError("is_yt_price must be a bool")
        params: dict[str, Any] = {"input": input, "expiry_s": expiry_s}
        if is_yt_price:
            params["is_yt_price"] = True
        super().__init__(name="ImpliedApy", params=params)

    @property
    def input(self) -> Signal | Mapping[str, Any]:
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


__all__ = [
    "ImpliedApy",
    "TimeToExpiry",
]
