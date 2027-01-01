from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, NamedTuple, Sequence

from monte.market_data.venue_names import canonical_instrument_id
from monte.signals import Signal

from .projectors import GlobalPositionProjector
from monte._hashing import canonical_json_digest

JsonObject = dict[str, Any]


def _json_value(value: Any) -> Any:
    if isinstance(value, Signal):
        return value.id
    if isinstance(value, GlobalPositionProjector):
        return value.id
    if isinstance(value, Mapping):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return [_json_value(item) for item in value]
    return value


class _GlobalParams(NamedTuple):
    projector: GlobalPositionProjector | str | None
    iterations_max: int | float | None
    prop_skew_entry: int | float | None
    prop_skew_exit: int | float | None
    output_index: int | None


_NO_GLOBAL = _GlobalParams(None, None, None, None, None)


def _check_iterations(
    prefix: str,
    iterations_widen: int | float | None,
    iterations_max: int | float,
    widen: int | float | None,
) -> None:
    """A Quoter (with `iterations_widen`) needs iterations_max >= iterations_widen > 0 and a
    non-negative widen; an Aggressor needs iterations_max > 0. `prefix` is
    `"global_"` for the global limits."""
    widen_name = "prop_skew_global_entry_widen" if prefix else "prop_skew_entry_widen"
    if not iterations_max > 0:
        raise ValueError(f"{prefix}iterations_max must be positive")
    if iterations_widen is None:
        return
    if not iterations_widen > 0:
        raise ValueError(f"{prefix}iterations_widen must be positive")
    if not iterations_max >= iterations_widen:
        raise ValueError(f"{prefix}iterations_max must be at least {prefix}iterations_widen")
    if widen is None or widen < 0:
        raise ValueError(f"{widen_name} must be non-negative")


def _check_with_inflights(
    prefix: str,
    iterations_max: int | float,
    with_inflights: int | float | None,
) -> None:
    """An Aggressor's `iterations_max_with_inflights`, if set, is at least its
    `iterations_max`. `prefix` is `"global_"` for the global limits."""
    if with_inflights is not None and not with_inflights >= iterations_max:
        raise ValueError(
            f"{prefix}iterations_max_with_inflights must be at least {prefix}iterations_max"
        )


@dataclass(frozen=True)
class Actor:
    """Generic Strategy Actor definition used to generate Strategy JSON specs.

    Position limits are in iterations: a position of `n × quantity` is `n`
    iterations. The entry side stops at `iterations_max`; skew is full at
    `iterations_widen` for a Quoter (which also widens its entry side from there by
    `prop_skew_entry_widen`, default 0) and at `iterations_max` for an Aggressor.
    A Quoter with `iterations_widen == iterations_max` behaves like the old
    `max_position = iterations_max * quantity`.

    `baseline_edge_bps` is a number, or a Signal (or its id) for an edge that
    changes over time. Nothing bounds a Signal's edge, so clamp it with an
    `Expression`.
    """

    type: str
    valuation: Signal | str
    instrument: str
    quantity: int | float
    iterations_max: int | float
    baseline_edge_bps: int | float | Signal | str
    prop_skew_entry: int | float
    prop_skew_exit: int | float
    global_iterations_max: int | float | None = field(default=None, init=False)
    prop_skew_global_entry: int | float | None = field(default=None, init=False)
    prop_skew_global_exit: int | float | None = field(default=None, init=False)
    global_position_projector: GlobalPositionProjector | str | None = field(
        default=None, init=False
    )
    global_position_projector_output_index: int | None = field(
        default=None, init=False
    )

    @property
    def id(self) -> str:
        digest = canonical_json_digest(self._params_for_hash(), 16)
        return f"{self.type}:{digest}"

    def to_json(self) -> JsonObject:
        return {"id": self.id, "type": self.type, **self._params_for_hash()}

    def signal_closure(self) -> list[Signal]:
        signals = []
        for signal in (self.valuation, self.baseline_edge_bps):
            if isinstance(signal, Signal):
                signals.extend(signal.closure())
        return signals

    def projector_closure(self) -> list[GlobalPositionProjector]:
        if isinstance(self.global_position_projector, GlobalPositionProjector):
            return [self.global_position_projector]
        return []

    def _params_for_hash(self) -> JsonObject:
        payload: JsonObject = {
            "valuation": _json_value(self.valuation),
            "instrument": self.instrument,
            "quantity": self.quantity,
            "iterations_max": self.iterations_max,
            "baseline_edge_bps": _json_value(self.baseline_edge_bps),
            "prop_skew_entry": self.prop_skew_entry,
            "prop_skew_exit": self.prop_skew_exit,
        }
        if self.global_position_projector is not None:
            payload.update(
                {
                    "global_iterations_max": self.global_iterations_max,
                    "prop_skew_global_entry": self.prop_skew_global_entry,
                    "prop_skew_global_exit": self.prop_skew_global_exit,
                    "global_position_projector": _json_value(
                        self.global_position_projector
                    ),
                    "global_position_projector_output_index": (
                        self.global_position_projector_output_index
                    ),
                }
            )
        return payload

    def _set_common(
        self,
        *,
        type: str,
        valuation: Signal | str,
        instrument: str,
        quantity: int | float,
        iterations_max: int | float,
        baseline_edge_bps: int | float | Signal | str,
        prop_skew_entry: int | float,
        prop_skew_exit: int | float,
        global_params: _GlobalParams,
    ) -> None:
        if not quantity > 0:
            raise ValueError("quantity must be positive")
        if isinstance(baseline_edge_bps, bool) or not isinstance(
            baseline_edge_bps, Signal | str | int | float
        ):
            raise TypeError("baseline_edge_bps must be a number, a Signal or a Signal id")
        object.__setattr__(self, "type", type)
        object.__setattr__(self, "valuation", valuation)
        object.__setattr__(self, "instrument", canonical_instrument_id(instrument))
        object.__setattr__(self, "quantity", quantity)
        object.__setattr__(self, "iterations_max", iterations_max)
        object.__setattr__(self, "baseline_edge_bps", baseline_edge_bps)
        object.__setattr__(self, "prop_skew_entry", prop_skew_entry)
        object.__setattr__(self, "prop_skew_exit", prop_skew_exit)
        object.__setattr__(self, "global_iterations_max", global_params.iterations_max)
        object.__setattr__(self, "prop_skew_global_entry", global_params.prop_skew_entry)
        object.__setattr__(self, "prop_skew_global_exit", global_params.prop_skew_exit)
        object.__setattr__(self, "global_position_projector", global_params.projector)
        object.__setattr__(
            self, "global_position_projector_output_index", global_params.output_index
        )


def _normalize_global_position_params(
    *,
    instrument: str,
    global_position_projector: GlobalPositionProjector | str | None,
    global_iterations_max: int | float | None,
    prop_skew_global_entry: int | float | None,
    prop_skew_global_exit: int | float | None,
    global_position_projector_output_index: int | None,
    extra_global_values: Sequence[Any] = (),
) -> _GlobalParams:
    global_values = [
        global_iterations_max,
        prop_skew_global_entry,
        prop_skew_global_exit,
        global_position_projector_output_index,
        *extra_global_values,
    ]
    if global_position_projector is None:
        if any(value is not None for value in global_values):
            raise ValueError(
                "global position params require global_position_projector"
            )
        return _NO_GLOBAL

    if (
        global_iterations_max is None
        or prop_skew_global_entry is None
        or prop_skew_global_exit is None
    ):
        raise ValueError(
            "global position skew requires global_iterations_max, "
            "prop_skew_global_entry, and prop_skew_global_exit"
        )
    if global_position_projector_output_index is None:
        if not isinstance(global_position_projector, GlobalPositionProjector):
            raise ValueError(
                "global_position_projector_output_index is required when "
                "global_position_projector is a string"
            )
        projector_instruments = getattr(global_position_projector, "instruments", None)
        if projector_instruments is None:
            raise ValueError(
                "global_position_projector_output_index is required when "
                "the projector does not expose instruments"
            )
        try:
            global_position_projector_output_index = (
                list(projector_instruments).index(canonical_instrument_id(instrument))
            )
        except ValueError as exc:
            raise ValueError(
                "global_position_projector_output_index is required when "
                "the actor instrument is not in the projector"
            ) from exc
    if global_position_projector_output_index < 0:
        raise ValueError("global_position_projector_output_index must be non-negative")
    return _GlobalParams(
        projector=global_position_projector,
        iterations_max=global_iterations_max,
        prop_skew_entry=prop_skew_global_entry,
        prop_skew_exit=prop_skew_global_exit,
        output_index=global_position_projector_output_index,
    )


@dataclass(frozen=True)
class Quoter(Actor):
    """Rests limit orders around `valuation`.

    `bid_valuation` and `ask_valuation`, if set, replace `valuation` for
    pricing and maintaining that side only, such as an ask valuation that
    rises ahead of a fast move up. While one is invalid its side is canceled.
    `valuation` stays the Actor's fair value: post-trade records and fill edge
    are measured against it.
    """

    iterations_widen: int | float
    prop_skew_entry_widen: int | float
    prop_maintain: int | float
    prop_improve: int | float
    price_change_mode: str
    post_only: bool
    num_levels: int
    level_spacing: int | float | None
    global_iterations_widen: int | float | None
    prop_skew_global_entry_widen: int | float | None
    bid_valuation: Signal | str | None
    ask_valuation: Signal | str | None

    def __init__(
        self,
        valuation: Signal | str,
        instrument: str,
        quantity: int | float,
        iterations_widen: int | float,
        iterations_max: int | float,
        baseline_edge_bps: int | float | Signal | str,
        prop_skew_entry: int | float,
        prop_skew_exit: int | float,
        prop_maintain: int | float,
        price_change_mode: str = "cancel_and_submit",
        post_only: bool = False,
        prop_skew_entry_widen: int | float = 0,
        global_iterations_widen: int | float | None = None,
        global_iterations_max: int | float | None = None,
        prop_skew_global_entry: int | float | None = None,
        prop_skew_global_exit: int | float | None = None,
        prop_skew_global_entry_widen: int | float | None = None,
        global_position_projector: GlobalPositionProjector | str | None = None,
        global_position_projector_output_index: int | None = None,
        prop_improve: int | float = 0,
        num_levels: int = 1,
        level_spacing: int | float | None = None,
        bid_valuation: Signal | str | None = None,
        ask_valuation: Signal | str | None = None,
    ) -> None:
        if isinstance(num_levels, bool) or not isinstance(num_levels, int) or num_levels < 1:
            raise ValueError("num_levels must be a positive integer")
        if level_spacing is not None and not level_spacing > 0:
            raise ValueError("level_spacing must be positive")
        if num_levels > 1:
            if level_spacing is None:
                raise ValueError("level_spacing is required when num_levels > 1")
            if price_change_mode == "modify":
                raise ValueError("price_change_mode modify is not supported when num_levels > 1")
        _check_iterations("", iterations_widen, iterations_max, prop_skew_entry_widen)
        global_params = _normalize_global_position_params(
            instrument=instrument,
            global_position_projector=global_position_projector,
            global_iterations_max=global_iterations_max,
            prop_skew_global_entry=prop_skew_global_entry,
            prop_skew_global_exit=prop_skew_global_exit,
            global_position_projector_output_index=global_position_projector_output_index,
            extra_global_values=(global_iterations_widen, prop_skew_global_entry_widen),
        )
        if global_params.projector is not None:
            if global_iterations_widen is None:
                raise ValueError("global position skew requires global_iterations_widen")
            if prop_skew_global_entry_widen is None:
                prop_skew_global_entry_widen = 0
            _check_iterations(
                "global_",
                global_iterations_widen,
                global_params.iterations_max,
                prop_skew_global_entry_widen,
            )
        self._set_common(
            type="Quoter",
            valuation=valuation,
            instrument=instrument,
            quantity=quantity,
            iterations_max=iterations_max,
            baseline_edge_bps=baseline_edge_bps,
            prop_skew_entry=prop_skew_entry,
            prop_skew_exit=prop_skew_exit,
            global_params=global_params,
        )
        object.__setattr__(self, "iterations_widen", iterations_widen)
        object.__setattr__(self, "prop_skew_entry_widen", prop_skew_entry_widen)
        object.__setattr__(self, "global_iterations_widen", global_iterations_widen)
        object.__setattr__(
            self, "prop_skew_global_entry_widen", prop_skew_global_entry_widen
        )
        object.__setattr__(self, "prop_maintain", prop_maintain)
        object.__setattr__(self, "prop_improve", prop_improve)
        object.__setattr__(self, "price_change_mode", price_change_mode)
        object.__setattr__(self, "post_only", post_only)
        object.__setattr__(self, "num_levels", num_levels)
        object.__setattr__(self, "level_spacing", level_spacing)
        object.__setattr__(self, "bid_valuation", bid_valuation)
        object.__setattr__(self, "ask_valuation", ask_valuation)

    def signal_closure(self) -> list[Signal]:
        signals = super().signal_closure()
        for side_valuation in (self.bid_valuation, self.ask_valuation):
            if isinstance(side_valuation, Signal):
                signals.extend(side_valuation.closure())
        return signals

    def _params_for_hash(self) -> JsonObject:
        payload = {**super()._params_for_hash(), "iterations_widen": self.iterations_widen}
        # Written only when set, keeping the Actor id of a config without them.
        if self.bid_valuation is not None:
            payload["bid_valuation"] = _json_value(self.bid_valuation)
        if self.ask_valuation is not None:
            payload["ask_valuation"] = _json_value(self.ask_valuation)
        # The widens default to 0 (no widening at iterations_widen), so they are
        # written only when set, like prop_improve.
        if self.prop_skew_entry_widen != 0:
            payload["prop_skew_entry_widen"] = self.prop_skew_entry_widen
        if self.global_position_projector is not None:
            payload["global_iterations_widen"] = self.global_iterations_widen
            if self.prop_skew_global_entry_widen != 0:
                payload["prop_skew_global_entry_widen"] = (
                    self.prop_skew_global_entry_widen
                )
        payload["prop_maintain"] = self.prop_maintain
        payload["price_change_mode"] = self.price_change_mode
        if self.prop_improve != 0:
            payload["prop_improve"] = self.prop_improve
        if self.post_only:
            payload["post_only"] = True
        if self.num_levels != 1:
            payload["num_levels"] = self.num_levels
        if self.level_spacing is not None:
            payload["level_spacing"] = self.level_spacing
        return payload


@dataclass(frozen=True)
class Aggressor(Actor):
    """Takes liquidity while the position is under `iterations_max`; skew is full
    there. An Aggressor does not widen, so it has no `iterations_widen`.

    Its unanswered IOCs can still fill, so it also stops entering once the
    position plus their unfilled quantity on that side reaches
    `iterations_max_with_inflights` (default `iterations_max`; at least
    `iterations_max`, for a buffer when in-flight IOCs often miss), and likewise
    `global_iterations_max_with_inflights` against `global_iterations_max`.

    With `global_reduce_only` it trades only to reduce the global position, and
    never past flat, as when it hedges what other Actors fill."""

    iterations_max_with_inflights: int | float | None
    global_iterations_max_with_inflights: int | float | None
    global_reduce_only: bool

    def __init__(
        self,
        valuation: Signal | str,
        instrument: str,
        quantity: int | float,
        iterations_max: int | float,
        baseline_edge_bps: int | float | Signal | str,
        prop_skew_entry: int | float,
        prop_skew_exit: int | float,
        global_iterations_max: int | float | None = None,
        prop_skew_global_entry: int | float | None = None,
        prop_skew_global_exit: int | float | None = None,
        global_position_projector: GlobalPositionProjector | str | None = None,
        global_position_projector_output_index: int | None = None,
        iterations_max_with_inflights: int | float | None = None,
        global_iterations_max_with_inflights: int | float | None = None,
        global_reduce_only: bool = False,
    ) -> None:
        if global_reduce_only and global_position_projector is None:
            raise ValueError("global_reduce_only requires global_position_projector")
        _check_iterations("", None, iterations_max, None)
        _check_with_inflights("", iterations_max, iterations_max_with_inflights)
        global_params = _normalize_global_position_params(
            instrument=instrument,
            global_position_projector=global_position_projector,
            global_iterations_max=global_iterations_max,
            prop_skew_global_entry=prop_skew_global_entry,
            prop_skew_global_exit=prop_skew_global_exit,
            global_position_projector_output_index=global_position_projector_output_index,
            extra_global_values=(global_iterations_max_with_inflights,),
        )
        if global_params.projector is not None:
            _check_iterations("global_", None, global_params.iterations_max, None)
            _check_with_inflights(
                "global_", global_params.iterations_max, global_iterations_max_with_inflights
            )
        self._set_common(
            type="Aggressor",
            valuation=valuation,
            instrument=instrument,
            quantity=quantity,
            iterations_max=iterations_max,
            baseline_edge_bps=baseline_edge_bps,
            prop_skew_entry=prop_skew_entry,
            prop_skew_exit=prop_skew_exit,
            global_params=global_params,
        )
        object.__setattr__(self, "iterations_max_with_inflights", iterations_max_with_inflights)
        object.__setattr__(
            self, "global_iterations_max_with_inflights", global_iterations_max_with_inflights
        )
        object.__setattr__(self, "global_reduce_only", global_reduce_only)

    def _params_for_hash(self) -> JsonObject:
        payload = super()._params_for_hash()
        # Both default to their iterations_max, so they are written only when
        # set, keeping the Actor id of a config without them.
        if self.iterations_max_with_inflights is not None:
            payload["iterations_max_with_inflights"] = self.iterations_max_with_inflights
        if self.global_iterations_max_with_inflights is not None:
            payload["global_iterations_max_with_inflights"] = (
                self.global_iterations_max_with_inflights
            )
        if self.global_reduce_only:
            payload["global_reduce_only"] = True
        return payload
