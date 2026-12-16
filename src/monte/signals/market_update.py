from __future__ import annotations

from dataclasses import dataclass

from .signal import Signal


@dataclass(frozen=True)
class BlockchainAttr(Signal):
    """Market-update signal exposing blockchain metadata for one instrument."""

    def __init__(self, instrument: str, attr: str) -> None:
        if attr not in {
            "BlockNumber",
            "TransactionIndex",
            "LogIndex",
            "TransactionHash",
        }:
            raise ValueError(
                "attr must be 'BlockNumber', 'TransactionIndex', 'LogIndex', or 'TransactionHash'"
            )
        super().__init__(
            name="BlockchainAttr",
            params={"instrument": instrument, "attr": attr},
        )

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def attr(self) -> str:
        return str(self.params["attr"])

    def _readable_str(self) -> str:
        return f"BlockchainAttr({self.instrument}, {self.attr})"

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


@dataclass(frozen=True)
class CandleField(Signal):
    """A field of the latest completed candle in historical candle replay."""

    def __init__(self, instrument: str, field: str) -> None:
        if field not in {"open", "high", "low", "close", "volume"}:
            raise ValueError(f"unsupported candle field {field!r}")
        super().__init__(name="CandleField", params={"instrument": instrument, "field": field})

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def field(self) -> str:
        return str(self.params["field"])

    def _readable_str(self) -> str:
        return f"CandleField({self.instrument}, {self.field})"


@dataclass(frozen=True)
class MarketDataCounter(Signal):
    """Signal counting packets or updates observed for one instrument."""

    def __init__(self, instrument: str, mode: str) -> None:
        if mode not in {"packets", "updates"}:
            raise ValueError("mode must be 'packets' or 'updates'")
        super().__init__(
            name="MarketDataCounter",
            params={"instrument": instrument, "mode": mode},
        )

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def mode(self) -> str:
        return str(self.params["mode"])

    def _readable_str(self) -> str:
        return f"MarketDataCounter({self.instrument}, {self.mode})"

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


@dataclass(frozen=True)
class ExternalScalar(Signal):
    """Signal reading a keyed numeric scalar from an instrument's market-data feed."""

    def __init__(self, instrument: str, key: str) -> None:
        if not isinstance(instrument, str) or not instrument.strip():
            raise ValueError("instrument must be a non-empty string")
        if not isinstance(key, str) or not key.strip():
            raise ValueError("key must be a non-empty string")
        super().__init__(
            name="ExternalScalar",
            params={"instrument": instrument, "key": key},
        )

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def key(self) -> str:
        return str(self.params["key"])

    def _readable_str(self) -> str:
        return f"ExternalScalar({self.instrument}, {self.key})"

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


__all__ = [
    "BlockchainAttr",
    "ExternalScalar",
    "CandleField",
    "MarketDataCounter",
]
