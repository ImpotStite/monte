from __future__ import annotations

import csv
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Sequence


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


@dataclass(frozen=True, kw_only=True)
class RecordedVenue:
    """Recorded latencies that vary over the run, matching on the venue's own
    time.

    Each leg takes ``(departure, latency)`` samples in integer nanoseconds, in
    time order. A request departs when the strategy sends it and arrives when
    the venue stamps it. A response departs when the venue stamps it and
    arrives when the strategy receives it. Include any venue speed bump, as
    Monte adds none. A modify takes the longer of its submit and a cancel.

    A leg without samples takes its ``fallback_*_ms``, in integer milliseconds,
    and must have one. See "Recorded Latency" in
    docs/concepts/execution-and-simulator-semantics.md.
    """

    #: A post-only submit.
    alo_submit: Sequence[tuple[int, int]] = ()
    #: Any other submit, including an IOC.
    non_alo_submit: Sequence[tuple[int, int]] = ()
    cancel: Sequence[tuple[int, int]] = ()
    response: Sequence[tuple[int, int]] = ()
    fallback_alo_submit_ms: int | None = None
    fallback_non_alo_submit_ms: int | None = None
    fallback_cancel_ms: int | None = None
    fallback_response_ms: int | None = None

    def __post_init__(self) -> None:
        for leg in _LEGS:
            if not getattr(self, leg) and getattr(self, f"fallback_{leg}_ms") is None:
                raise ValueError(f"no {leg} samples, so set fallback_{leg}_ms")
        if not any(getattr(self, leg) for leg in _LEGS):
            raise ValueError("no samples; use ConstantVenue")

    @classmethod
    def from_csv(
        cls,
        path: Path,
        *,
        fallback_alo_submit_ms: int | None = None,
        fallback_non_alo_submit_ms: int | None = None,
        fallback_cancel_ms: int | None = None,
        fallback_response_ms: int | None = None,
    ) -> RecordedVenue:
        """Read rows of ``leg,departure_ns,latency_ns``, in any order."""
        legs: dict[str, list[tuple[int, int]]] = {leg: [] for leg in _LEGS}
        with open(path, newline="", encoding="utf-8") as file:
            reader = csv.DictReader(file)
            columns = ["leg", "departure_ns", "latency_ns"]
            if reader.fieldnames != columns:
                raise ValueError(f"{path}: columns must be {','.join(columns)}")
            for row in reader:
                if row["leg"] not in legs:
                    raise ValueError(
                        f"{path}:{reader.line_num}: leg must be one of {', '.join(legs)}, "
                        f"not {row['leg']!r}"
                    )
                legs[row["leg"]].append((int(row["departure_ns"]), int(row["latency_ns"])))
        return cls(
            **{leg: sorted(samples) for leg, samples in legs.items()},
            fallback_alo_submit_ms=fallback_alo_submit_ms,
            fallback_non_alo_submit_ms=fallback_non_alo_submit_ms,
            fallback_cancel_ms=fallback_cancel_ms,
            fallback_response_ms=fallback_response_ms,
        )

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"type": "recorded_venue"}
        for leg in _LEGS:
            if samples := getattr(self, leg):
                payload[leg] = [list(sample) for sample in samples]
        for leg in _LEGS:
            fallback = getattr(self, f"fallback_{leg}_ms")
            if fallback is not None:
                payload[f"fallback_{leg}_ms"] = fallback
        return payload


_LEGS = ("alo_submit", "non_alo_submit", "cancel", "response")

#: How long messages between the strategy and the venue take, and so which
#: clock the simulator matches on.
LatencyModel = ConstantReceive | ConstantVenue | RecordedVenue
