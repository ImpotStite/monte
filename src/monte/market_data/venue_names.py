"""Venue IDs renamed after data was recorded under the old name.

The current name is canonical in code, configs, and output. The old name
stays in everything already persisted: archived segments and their sidecars,
on-disk and object-store paths, catalog manifests, and segment index rows.
Mirrors `RENAMED_VENUES` in `crates/core/src/lib.rs`.
"""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

RENAMED_VENUES: dict[str, str] = {"KURU": "KURU1"}
_PERSISTED_VENUES = {new: old for old, new in RENAMED_VENUES.items()}


def canonical_instrument_id(instrument: str) -> str:
    """`instrument` with a renamed venue prefix rewritten to its current name:
    `KURU.MONUSDC` becomes `KURU1.MONUSDC`."""
    venue, dot, symbol = instrument.partition(".")
    if dot and venue in RENAMED_VENUES:
        return f"{RENAMED_VENUES[venue]}.{symbol}"
    return instrument


def persisted_venue(venue: str) -> str:
    """The venue name persisted data is stored under: `KURU` for `KURU1`."""
    return _PERSISTED_VENUES.get(venue, venue)


#: Payload keys whose dict value is keyed by instrument ID.
INSTRUMENT_KEYED_FIELDS = frozenset(
    {
        "tick_sizes",
        "size_steps",
        "min_order_notionals",
        "fees_bps",
        "gas",
        "earned_per_quote_by_instrument",
        "holder_rewards",
        "starting_positions",
        "target_base_quantities",
        "feed_settings",
        "feed_overrides",
        "max_order_price_deviation_bps",
        "pnl_mark_signal",
        "order_reference_price",
    }
)


def canonicalize_payload(value: Any) -> Any:
    """`value` with every instrument ID under an `instrument` or `instruments`
    key, or keying an instrument-keyed map, in its current name. Any other
    value, including Signal objects, is returned as is."""
    if isinstance(value, Mapping):
        out: dict[Any, Any] = {}
        for key, item in value.items():
            if key == "instrument" and isinstance(item, str):
                item = canonical_instrument_id(item)
            elif key == "instruments" and _is_str_list(item):
                # Map only: a projector's `instruments` lines up with its `weights`.
                item = [canonical_instrument_id(name) for name in item]
            elif key in INSTRUMENT_KEYED_FIELDS and isinstance(item, Mapping):
                normalized: dict[str, Any] = {}
                for name, entry in item.items():
                    instrument = canonical_instrument_id(str(name))
                    entry = canonicalize_payload(entry)
                    if (
                        key == "order_reference_price"
                        and instrument in normalized
                        and normalized[instrument] != entry
                    ):
                        raise ValueError(
                            f"conflicting order_reference_price for {instrument} "
                            f"({normalized[instrument]} and {entry})"
                        )
                    normalized[instrument] = entry
                item = normalized
            else:
                item = canonicalize_payload(item)
            out[key] = item
        return out
    if isinstance(value, list):
        return [canonicalize_payload(item) for item in value]
    if isinstance(value, tuple):
        return tuple(canonicalize_payload(item) for item in value)
    return value


def _is_str_list(value: Any) -> bool:
    return isinstance(value, (list, tuple)) and all(isinstance(item, str) for item in value)
