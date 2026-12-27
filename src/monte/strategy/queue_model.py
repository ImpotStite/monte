from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Any


@dataclass(frozen=True, kw_only=True)
class PowerQueue:
    """Cancels ahead of the order follow a power of the share of the level
    ahead of it: ``(ahead / level) ** cancel_ahead_exponent``.
    """

    #: Above 1, cancels come more from the back of the queue, where the newest
    #: orders are. 1 spreads them evenly. Must be positive.
    cancel_ahead_exponent: float = 2.0

    def __post_init__(self) -> None:
        exponent = self.cancel_ahead_exponent
        if (
            isinstance(exponent, bool)
            or not isinstance(exponent, (int, float))
            or not math.isfinite(exponent)
            or exponent <= 0
        ):
            raise ValueError(
                f"cancel_ahead_exponent must be positive and finite; got {exponent!r}"
            )

    def to_dict(self) -> dict[str, Any]:
        return {"type": "power", "cancel_ahead_exponent": self.cancel_ahead_exponent}


@dataclass(frozen=True, kw_only=True)
class RiskAverseQueue:
    """Cancels come from behind the order first, and from ahead of it only once
    nothing is left behind. Fills come later than under :class:`PowerQueue`.
    """

    def to_dict(self) -> dict[str, Any]:
        return {"type": "risk_averse"}


#: Whether quantity canceled from a price level was ahead of a simulated order
#: or behind it, on a level venue, which shows only each level's total. See
#: "Cancels" in docs/concepts/simulator-fill-model/level-venues.md.
LevelQueueModel = PowerQueue | RiskAverseQueue
