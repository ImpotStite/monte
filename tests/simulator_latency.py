"""Latency models for simulation tests."""

from __future__ import annotations

from monte.strategy import ConstantReceive, ConstantVenue


def receive_latency(submit_ms: int, cancel_ms: int | None = None) -> ConstantReceive:
    """Receive time, with every submit taking ``submit_ms`` and a cancel
    ``cancel_ms``, or the same."""
    return ConstantReceive(
        alo_submit_ms=submit_ms,
        non_alo_submit_ms=submit_ms,
        cancel_ms=submit_ms if cancel_ms is None else cancel_ms,
    )


def venue_latency(request_ms: int, response_ms: int) -> ConstantVenue:
    """Venue time, with every request taking ``request_ms``."""
    return ConstantVenue(
        alo_submit_ms=request_ms,
        non_alo_submit_ms=request_ms,
        cancel_ms=request_ms,
        response_ms=response_ms,
    )
