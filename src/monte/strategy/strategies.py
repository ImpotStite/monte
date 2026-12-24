from __future__ import annotations

from dataclasses import dataclass
import json
import re
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from monte._config import serialize_feed_settings, validate_feed_settings
from monte.market_data.venue_names import canonical_instrument_id, canonicalize_payload
from monte.signals import Signal

from .actors import Actor
from .projectors import GlobalPositionProjector

JsonObject = dict[str, Any]
PriceSignal = Signal | str | Mapping[str, Signal | str]
PnlMarkSignal = PriceSignal

_WEEKDAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_LOCAL_TIME = re.compile(r"^([01]\d|2[0-3]):[0-5]\d(:[0-5]\d)?$")


@dataclass(frozen=True)
class TradingHours:
    """When a Strategy may place orders: each listed day from ``start`` to
    ``end``, 24-hour local times in the IANA ``time_zone``, so the window
    follows daylight saving time. An ``end`` at or before ``start`` closes the
    next day. Without ``days``, every day has a window.

    ``TradingHours("America/New_York", "09:30", "16:00", days=("Mon", "Tue",
    "Wed", "Thu", "Fri"))``
    """

    time_zone: str
    start: str
    end: str
    days: Sequence[str] | None = None

    def __post_init__(self) -> None:
        try:
            ZoneInfo(self.time_zone)
        except (ZoneInfoNotFoundError, ValueError) as error:
            raise ValueError(
                f"time_zone must be an IANA time zone such as America/New_York; got {self.time_zone!r}"
            ) from error
        for field, value in (("start", self.start), ("end", self.end)):
            if not _LOCAL_TIME.match(value):
                raise ValueError(
                    f"{field} must be a 24-hour local time HH:MM or HH:MM:SS; got {value!r}"
                )
        if _with_seconds(self.start) == _with_seconds(self.end):
            raise ValueError(f"start and end must differ; both are {self.start}")
        if self.days is not None:
            if isinstance(self.days, str) or not self.days:
                raise ValueError("days must list at least one day, or be None for every day")
            unknown = [day for day in self.days if day not in _WEEKDAYS]
            if unknown:
                raise ValueError(f"days must be among {', '.join(_WEEKDAYS)}; got {unknown}")

    def to_json(self) -> JsonObject:
        payload: JsonObject = {
            "time_zone": self.time_zone,
            "start": self.start,
            "end": self.end,
        }
        if self.days is not None:
            payload["days"] = list(self.days)
        return payload


def _with_seconds(local_time: str) -> str:
    return local_time if local_time.count(":") == 2 else f"{local_time}:00"


@dataclass(frozen=True)
class Strategy:
    actors: Sequence[Actor]
    pnl_monitor_params: Mapping[str, int | float]
    max_short_position: int | float | None = None
    feeds: Sequence[Mapping[str, Any]] | None = None
    #: What each feed does with its market data, keyed by instrument, e.g.
    #: ``{"BINANCE.BTCUSDT": {"max_book_depth_bps": 200, "seeding_mode":
    #: "immediate", "trades_lead_the_book": False, "caps_book_depth": False}}``.
    #: Instruments left out take the defaults.
    feed_settings: Mapping[str, Mapping[str, Any]] | None = None
    pnl_mark_signal: PnlMarkSignal | None = None
    global_position_projectors: Sequence[GlobalPositionProjector] | None = None
    #: Optional per-instrument price collar in basis points, e.g.
    #: ``{"KURU2.MONUSDC": 500}``. Orders priced further than this from the
    #: order reference price are blocked.
    max_order_price_deviation_bps: Mapping[str, int | float] | None = None
    #: When the Strategy may place orders; outside them it only cancels.
    #: ``None`` trades at any time.
    trading_hours: TradingHours | None = None
    #: Signal for the price collar and maximum order notional, optionally by
    #: instrument. Unspecified instruments use their own book.
    order_reference_price: PriceSignal | None = None

    def __post_init__(self) -> None:
        if self.feed_settings is not None:
            validate_feed_settings(self.feed_settings)

    def to_dict(self) -> JsonObject:
        signal_objects = self._signal_closure()
        projector_objects = self._global_position_projector_closure()
        payload: JsonObject = {
            "actors": [actor.to_json() for actor in self.actors],
            "signals": [signal.to_json() for signal in signal_objects],
            "feeds": (
                list(self.feeds)
                if self.feeds is not None
                else self._infer_feeds(signal_objects)
            ),
            "pnl_monitor_params": dict(self.pnl_monitor_params),
        }
        if self.feed_settings:
            payload["feed_settings"] = serialize_feed_settings(self.feed_settings)
        if projector_objects:
            payload["global_position_projectors"] = [
                projector.to_json() for projector in projector_objects
            ]
        if self.max_short_position is not None:
            payload["max_short_position"] = self.max_short_position
        if self.max_order_price_deviation_bps:
            payload["max_order_price_deviation_bps"] = dict(
                self.max_order_price_deviation_bps
            )
        if self.pnl_mark_signal is not None:
            payload["pnl_mark_signal"] = _price_signal_to_json(self.pnl_mark_signal)
        if self.order_reference_price is not None:
            payload["order_reference_price"] = _price_signal_to_json(self.order_reference_price)
        if self.trading_hours is not None:
            payload["trading_hours"] = self.trading_hours.to_json()
        return canonicalize_payload(payload)

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)

    def _signal_closure(self) -> list[Signal]:
        signals: dict[str, Signal] = {}
        for actor in self.actors:
            for signal in actor.signal_closure():
                signals.setdefault(signal.id, signal)
        for price in (self.pnl_mark_signal, self.order_reference_price):
            for signal in _price_signal_objects(price):
                for dependency in signal.closure():
                    signals.setdefault(dependency.id, dependency)
        return list(signals.values())

    def _global_position_projector_closure(self) -> list[GlobalPositionProjector]:
        projectors: dict[str, GlobalPositionProjector] = {}
        if self.global_position_projectors is not None:
            for projector in self.global_position_projectors:
                projectors.setdefault(projector.id, projector)
        for actor in self.actors:
            for projector in actor.projector_closure():
                projectors.setdefault(projector.id, projector)
        return list(projectors.values())

    def _infer_feeds(self, signals: Sequence[Signal]) -> list[JsonObject]:
        instruments = {canonical_instrument_id(actor.instrument) for actor in self.actors}
        for signal in signals:
            instruments.update(signal.required_instruments)
        return [{"instrument": instrument} for instrument in sorted(instruments)]




def _price_signal_to_json(price: PriceSignal) -> str | JsonObject:
    if isinstance(price, Signal):
        return price.id
    if isinstance(price, Mapping):
        return {
            instrument: value.id if isinstance(value, Signal) else value
            for instrument, value in price.items()
        }
    return price


def _price_signal_objects(
    price: PriceSignal | None,
) -> list[Signal]:
    if isinstance(price, Signal):
        return [price]
    if isinstance(price, Mapping):
        return [value for value in price.values() if isinstance(value, Signal)]
    return []


@dataclass(frozen=True)
class StrategyRun:
    strategy: Strategy
    start_ts: int | str
    end_ts: int | str
    init_ts: int | str | None = None

    def to_dict(self) -> JsonObject:
        payload: JsonObject = {
            "strategy": self.strategy.to_dict(),
            "start_ts": self.start_ts,
            "end_ts": self.end_ts,
        }
        if self.init_ts is not None:
            payload["init_ts"] = self.init_ts
        return payload

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)
