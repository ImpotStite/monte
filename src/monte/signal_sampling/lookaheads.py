from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping

from monte.market_data.venue_names import canonicalize_payload
from monte.signal_sampling._spec import JsonObject, find_instruments, json_value, lookahead_id
from monte.signals import Signal


@dataclass(frozen=True)
class Lookahead:
    """Generic Lookahead definition used to generate SignalSampling JSON specs."""

    type: str
    params: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "params", canonicalize_payload(dict(self.params)))

    @property
    def id(self) -> str:
        return lookahead_id(self.type, self.params)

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
class TimeLookahead(Lookahead):
    def __init__(self, signal: Signal | Mapping[str, Any], seconds: int | float) -> None:
        if isinstance(seconds, bool) or seconds <= 0:
            raise ValueError("seconds must be positive")
        super().__init__(
            type="TimeLookahead",
            params={"signal": signal, "seconds": seconds},
        )

    @property
    def signal(self) -> Signal | Mapping[str, Any]:
        return self.params["signal"]

    @property
    def seconds(self) -> int | float:
        return self.params["seconds"]


def _validate_positive_integer(name: str, value: int) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValueError(f"{name} must be a positive integer")


@dataclass(frozen=True)
class _InstrumentLengthLookahead(Lookahead):
    def __init__(
        self,
        lookahead_type: str,
        signal: Signal | Mapping[str, Any],
        instrument: str,
        length: int,
    ) -> None:
        _validate_positive_integer("length", length)
        super().__init__(
            type=lookahead_type,
            params={
                "signal": signal,
                "instrument": instrument,
                "length": length,
            },
        )

    @property
    def signal(self) -> Signal | Mapping[str, Any]:
        return self.params["signal"]

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def length(self) -> int:
        return int(self.params["length"])

    @property
    def required_instruments(self) -> set[str]:
        return find_instruments(self.params) | {self.instrument}


@dataclass(frozen=True)
class TradeCountLookahead(_InstrumentLengthLookahead):
    def __init__(
        self,
        signal: Signal | Mapping[str, Any],
        instrument: str,
        length: int,
    ) -> None:
        super().__init__("TradeCountLookahead", signal, instrument, length)


@dataclass(frozen=True)
class BBOPriceChangeLookahead(_InstrumentLengthLookahead):
    def __init__(
        self,
        signal: Signal | Mapping[str, Any],
        instrument: str,
        length: int,
    ) -> None:
        super().__init__("BBOPriceChangeLookahead", signal, instrument, length)


@dataclass(frozen=True)
class BBOQuantityChangeLookahead(_InstrumentLengthLookahead):
    def __init__(
        self,
        signal: Signal | Mapping[str, Any],
        instrument: str,
        length: int,
    ) -> None:
        super().__init__("BBOQuantityChangeLookahead", signal, instrument, length)


@dataclass(frozen=True)
class VolumeLookahead(Lookahead):
    def __init__(
        self,
        signal: Signal | Mapping[str, Any],
        instrument: str,
        volume: int | float,
    ) -> None:
        if isinstance(volume, bool) or volume <= 0:
            raise ValueError("volume must be positive")
        super().__init__(
            type="VolumeLookahead",
            params={"signal": signal, "instrument": instrument, "volume": volume},
        )

    @property
    def signal(self) -> Signal | Mapping[str, Any]:
        return self.params["signal"]

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def volume(self) -> int | float:
        return self.params["volume"]

    @property
    def required_instruments(self) -> set[str]:
        return find_instruments(self.params) | {self.instrument}


@dataclass(frozen=True)
class SignalLookahead(Lookahead):
    def __init__(
        self,
        observation_signal: Signal | Mapping[str, Any],
        clock_signal: Signal | Mapping[str, Any],
        threshold_signal: Signal | Mapping[str, Any],
    ) -> None:
        super().__init__(
            type="SignalLookahead",
            params={
                "observation_signal": observation_signal,
                "clock_signal": clock_signal,
                "threshold_signal": threshold_signal,
            },
        )

    @property
    def observation_signal(self) -> Signal | Mapping[str, Any]:
        return self.params["observation_signal"]

    @property
    def clock_signal(self) -> Signal | Mapping[str, Any]:
        return self.params["clock_signal"]

    @property
    def threshold_signal(self) -> Signal | Mapping[str, Any]:
        return self.params["threshold_signal"]
