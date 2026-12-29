from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping

from monte.market_data.venue_names import canonicalize_payload
from monte.signal_sampling._spec import JsonObject, find_instruments, json_value, sampler_id
from monte.signals import Constant, Signal


@dataclass(frozen=True)
class Sampler:
    """Generic Sampler definition used to generate SignalSampling JSON specs."""

    type: str
    params: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "params", canonicalize_payload(dict(self.params)))

    @property
    def id(self) -> str:
        return sampler_id(self.type, self.params)

    def to_json(self) -> JsonObject:
        return {
            "id": self.id,
            "type": self.type,
            **json_value(self.params, signal_refs=True),
        }

    @property
    def required_instruments(self) -> set[str]:
        return find_instruments(self.params)

    def instruments(self) -> set[str]:
        return self.required_instruments


@dataclass(frozen=True)
class BookSampler(Sampler):
    """Sampling book snapshots for an instrument.

    By default, matching book updates are coalesced into one sample at the end
    of the packet. Set ``intra_packet=True`` to sample every matching book
    update as it is processed.
    """

    def __init__(
        self,
        instrument: str,
        bbo_price_only: bool = False,
        bbo_quantity_only: bool = False,
        intra_packet: bool = False,
    ) -> None:
        if not isinstance(intra_packet, bool):
            raise ValueError("intra_packet must be a bool")
        super().__init__(
            type="BookSampler",
            params={
                "instrument": instrument,
                "bbo_price_only": bbo_price_only,
                "bbo_quantity_only": bbo_quantity_only,
                "intra_packet": intra_packet,
            },
        )

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def bbo_price_only(self) -> bool:
        return bool(self.params["bbo_price_only"])

    @property
    def bbo_quantity_only(self) -> bool:
        return bool(self.params["bbo_quantity_only"])

    @property
    def intra_packet(self) -> bool:
        return bool(self.params["intra_packet"])

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


@dataclass(frozen=True)
class TradeSampler(Sampler):
    """Sampling trades for an instrument, optionally filtered by quantity.

    By default, matching trades are coalesced into one sample at the end of the
    packet. Set ``intra_packet=True`` to sample every matching trade as it is
    processed.
    """

    def __init__(
        self,
        instrument: str,
        min_quantity: int | float = 0,
        intra_packet: bool = False,
    ) -> None:
        if not isinstance(intra_packet, bool):
            raise ValueError("intra_packet must be a bool")
        params: dict[str, Any] = {
            "instrument": instrument,
            "min_quantity": min_quantity,
            "intra_packet": intra_packet,
        }
        super().__init__(
            type="TradeSampler",
            params=params,
        )

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def min_quantity(self) -> int | float:
        return self.params["min_quantity"]

    @property
    def intra_packet(self) -> bool:
        return bool(self.params["intra_packet"])


@dataclass(frozen=True)
class ClockSampler(Sampler):
    """Emit sample rows on a fixed millisecond interval, from `start_ts` to before `end_ts`."""

    def __init__(self, interval_ms: int) -> None:
        if interval_ms <= 0:
            raise ValueError("interval_ms must be positive")
        super().__init__(type="ClockSampler", params={"interval_ms": interval_ms})

    @property
    def interval_ms(self) -> int:
        return int(self.params["interval_ms"])

    @property
    def required_instruments(self) -> set[str]:
        return set()


@dataclass(frozen=True)
class EOPSignalSampler(Sampler):
    """Sampling end-of-packet rows when a signal moves past a threshold."""

    def __init__(
        self,
        input_signal: Signal | Mapping[str, Any],
        threshold: Signal | Mapping[str, Any] | int | float,
        mode: str,
    ) -> None:
        if mode not in {"absolute", "relative"}:
            raise ValueError("mode must be 'absolute' or 'relative'")
        threshold_signal = (
            Constant(threshold)
            if isinstance(threshold, int | float) and not isinstance(threshold, bool)
            else threshold
        )
        super().__init__(
            type="EOPSignalSampler",
            params={
                "input_signal": input_signal,
                "threshold": threshold_signal,
                "mode": mode,
            },
        )

    @property
    def input_signal(self) -> Signal | Mapping[str, Any]:
        return self.params["input_signal"]

    @property
    def threshold(self) -> Signal | Mapping[str, Any]:
        return self.params["threshold"]

    @property
    def mode(self) -> str:
        return str(self.params["mode"])

    @property
    def required_instruments(self) -> set[str]:
        return find_instruments([self.input_signal, self.threshold])


@dataclass(frozen=True)
class ImpulseSampler(Sampler):
    """Sampling rows whenever an input signal produces an impulse."""

    def __init__(self, input_signal: Signal | Mapping[str, Any]) -> None:
        super().__init__(
            type="ImpulseSampler",
            params={"input_signal": input_signal},
        )

    @property
    def input_signal(self) -> Signal | Mapping[str, Any]:
        return self.params["input_signal"]

    @property
    def required_instruments(self) -> set[str]:
        return find_instruments(self.input_signal)


@dataclass(frozen=True)
class EndSampler(Sampler):
    """Emit one row at ``end_ts``, after every packet and clock tick before it.

    Pair it with ``Aggregate`` signals to get a run's totals in a single row.
    """

    def __init__(self) -> None:
        super().__init__(type="EndSampler", params={})

    @property
    def required_instruments(self) -> set[str]:
        return set()
