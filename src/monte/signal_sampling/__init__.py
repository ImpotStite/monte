"""Sampling specs, samplers, lookaheads, and historical signal-sampling workflows."""

from .sampling import (
    SignalSampling,
    SignalSamplingResult,
    SignalSamplingSpec,
    sampling_book_fields_from_market_data_to_csv,
)
from .lookaheads import (
    BBOPriceChangeLookahead,
    BBOQuantityChangeLookahead,
    Lookahead,
    SignalLookahead,
    TimeLookahead,
    TradeCountLookahead,
    VolumeLookahead,
)
from .samplers import (
    BookSampler,
    ClockSampler,
    EOPSignalSampler,
    EndSampler,
    ImpulseSampler,
    Sampler,
    TradeSampler,
)
__all__ = [
    "BBOPriceChangeLookahead",
    "BBOQuantityChangeLookahead",
    "BookSampler",
    "SignalSampling",
    "SignalSamplingResult",
    "ClockSampler",
    "SignalSamplingSpec",
    "EOPSignalSampler",
    "EndSampler",
    "ImpulseSampler",
    "Lookahead",
    "Sampler",
    "SignalLookahead",
    "SignalViewerServer",
    "TimeLookahead",
    "TradeCountLookahead",
    "TradeSampler",
    "VolumeLookahead",
    "build_signal_viewer",
    "sampling_book_fields_from_market_data_to_csv",
]


def __getattr__(name: str) -> object:
    if name in {"SignalViewerServer", "build_signal_viewer"}:
        from .signal_viewer import SignalViewerServer, build_signal_viewer

        return {
            "SignalViewerServer": SignalViewerServer,
            "build_signal_viewer": build_signal_viewer,
        }[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
