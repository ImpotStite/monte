from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True, kw_only=True)
class ConstantReceive:
    """Fixed request latencies, matching on the recorder's receive time.

    Each latency runs from the strategy sending a request to the market data
    that shows its effect, in integer milliseconds. Include any venue speed
    bump, as Monte adds none. A modify takes the longer of its submit and a
    cancel.
    """

    #: A post-only submit.
    alo_submit_ms: int
    #: Any other submit, including an IOC.
    non_alo_submit_ms: int
    cancel_ms: int
    #: From the market data that causes a fill to the strategy receiving the
    #: fill. Negative when fills are reported before market data, which each
    #: latency above must then at least match.
    fill_delta_vs_md_ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {"type": "constant_receive", **asdict(self)}


@dataclass(frozen=True, kw_only=True)
class ConstantVenue:
    """Fixed request and response latencies, matching on the venue's own time.

    Each request latency runs from the strategy sending a request to the venue
    stamping it, in integer milliseconds. Include any venue speed bump, as
    Monte adds none. A modify takes the longer of its submit and a cancel.

    Requires venue timestamps in replay. See "Venue Time" in
    docs/concepts/execution-and-simulator-semantics.md.
    """

    #: A post-only submit.
    alo_submit_ms: int
    #: Any other submit, including an IOC.
    non_alo_submit_ms: int
    cancel_ms: int
    #: From the venue stamping a response to the strategy receiving it.
    response_ms: int

    def to_dict(self) -> dict[str, Any]:
        return {"type": "constant_venue", **asdict(self)}


#: How long messages between the strategy and the venue take, and so which
#: clock the simulator matches on.
LatencyModel = ConstantReceive | ConstantVenue
