from __future__ import annotations

from dataclasses import dataclass
import math

from .signal import Signal


@dataclass(frozen=True)
class TradeAttrImpulse(Signal):
    """Impulse signal that emits one selected attribute for each trade."""

    def __init__(self, instrument: str, attr: str) -> None:
        if attr not in {"side", "price", "quantity", "signed_quantity"}:
            raise ValueError(
                "attr must be 'side', 'price', 'quantity', or 'signed_quantity'"
            )
        super().__init__(
            name="TradeAttrImpulse",
            params={"instrument": instrument, "attr": attr},
        )

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def attr(self) -> str:
        return str(self.params["attr"])

    def _readable_str(self) -> str:
        return f"TradeAttrImpulse({self.instrument}, {self.attr})"

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


TRADE_PACKET_ACCUMULATOR_ATTRS = (
    "count",
    "quantity",
    "signed_quantity",
    "average_price",
    "notional",
    "buy_notional",
    "sell_notional",
    "min_price",
    "max_price",
)


@dataclass(frozen=True)
class TradePacketAccumulatorImpulse(Signal):
    """Impulse signal that emits a packet-level aggregate over trades.

    ``min_price`` and ``max_price`` are invalid in a packet without a trade;
    every other attr is ``0.0`` there.
    """

    def __init__(self, instrument: str, attr: str) -> None:
        if attr not in TRADE_PACKET_ACCUMULATOR_ATTRS:
            raise ValueError(
                "attr must be one of " + ", ".join(repr(a) for a in TRADE_PACKET_ACCUMULATOR_ATTRS)
            )
        super().__init__(
            name="TradePacketAccumulatorImpulse",
            params={"instrument": instrument, "attr": attr},
        )

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def attr(self) -> str:
        return str(self.params["attr"])

    def _readable_str(self) -> str:
        return f"TradePacketAccumulatorImpulse({self.instrument}, {self.attr})"

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


AGGRESSOR_TRADE_ATTRS = (
    "count",
    "quantity",
    "signed_quantity",
    "average_price",
    "notional",
    "buy_notional",
    "sell_notional",
    "min_price",
    "max_price",
    "side",
    "aggressor_key",
)


@dataclass(frozen=True)
class AggressorTradeImpulse(Signal):
    """Running-mode impulse signal that combines multi-print aggressor trades.

    Subscribes directly to venue-specific ``MarketDataUpdate``s and
    accumulates trade prints sharing the same aggressor key (e.g.
    ``taker_order_id`` on Coinbase/Lighter, ``(tx_hash, taker_user)`` on
    Hyperliquid, or ``(venue_timestamp_ns, side)`` on timestamp-keyed venues).
    Use ``attr="aggressor_key"`` alongside numeric attributes to tie multiple
    running rows from the same aggressor together.
    """

    def __init__(self, instrument: str, attr: str) -> None:
        if attr not in AGGRESSOR_TRADE_ATTRS:
            raise ValueError(
                "attr must be one of " + ", ".join(repr(a) for a in AGGRESSOR_TRADE_ATTRS)
            )
        super().__init__(
            name="AggressorTradeImpulse",
            params={"instrument": instrument, "attr": attr},
        )

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def attr(self) -> str:
        return str(self.params["attr"])

    def _readable_str(self) -> str:
        return f"AggressorTradeImpulse({self.instrument}, {self.attr})"

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


@dataclass(frozen=True)
class TradeImpactImpulse(Signal):
    """Packet-level non-linear trade impact impulse (concave/sweep-weighted or impact_bps)."""

    def __init__(
        self,
        instrument: str,
        metric: str = "signed_power_notional",
        power: int | float = 0.5,
    ) -> None:
        if metric not in {"signed_power_notional", "impact_bps"}:
            raise ValueError("metric must be 'signed_power_notional' or 'impact_bps'")
        if (
            not isinstance(power, int | float)
            or isinstance(power, bool)
            or not math.isfinite(power)
            or power < 0
        ):
            raise ValueError("power must be non-negative and finite")
        super().__init__(
            name="TradeImpactImpulse",
            params={
                "instrument": instrument,
                "metric": metric,
                "power": float(power),
            },
        )

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def metric(self) -> str:
        return str(self.params["metric"])

    @property
    def power(self) -> float:
        return float(self.params["power"])

    def _readable_str(self) -> str:
        return f"TradeImpactImpulse({self.instrument}, {self.metric}, power={self.power})"

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


__all__ = [
    "AggressorTradeImpulse",
    "TradeAttrImpulse",
    "TradeImpactImpulse",
    "TradePacketAccumulatorImpulse",
]
