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


@dataclass(frozen=True, kw_only=True)
class PendleFrontQueue:
    """PENDLELOB only: the order joins ahead of the quantity its level shows,
    not behind it as under the other models, so no cancel is ahead of it.
    Pendle publishes no rule for makers at one rate; compare with
    :class:`PowerQueue` to see how much the result depends on that place.
    """

    def to_dict(self) -> dict[str, Any]:
        return {"type": "pendle_front"}


#: How much of a price level is ahead of a simulated order, on a level venue,
#: which shows only each level's total: where the order joins, and whether
#: canceled quantity was ahead of it or behind. See "Cancels" and "Pendle LOB"
#: in docs/concepts/simulator-fill-model/level-venues.md.
LevelQueueModel = PowerQueue | RiskAverseQueue | PendleFrontQueue
