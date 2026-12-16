"""Declarative configuration builders for the headless `monte_signal_runner`."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
import json
import math
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from typing import Any

from monte._cargo import (
    SIGNAL_RUNNER_BINARY_ENV,
    cargo_profile_args,
    cargo_target_args,
    prebuilt_binary_override,
)
from monte.market_data.venue_names import canonical_instrument_id, canonicalize_payload
from monte.signals import Signal, deserialize_signal_closure

JsonObject = dict[str, Any]

DEFAULT_SIGNAL_NATS_PREFIX = "signal"
MAX_FEED_TIMEOUT_SECONDS = 86_400.0

_SUBJECT_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_CHANNEL_NAME_RE = re.compile(r"^[a-z0-9](?:[a-z0-9_]*[a-z0-9])?$")
_ONCHAIN_BLOCKS = frozenset({"finalized", "proposed"})


def _validate_channel_name(value: str, field_name: str) -> None:
    if not isinstance(value, str) or not _CHANNEL_NAME_RE.fullmatch(value):
        raise ValueError(
            f"{field_name} must be a non-empty lowercase ASCII channel name using only "
            f"[a-z0-9_] without leading or trailing '_'; got {value!r}"
        )


def _validate_concrete_subject(value: str, field_name: str) -> None:
    if (
        not isinstance(value, str)
        or not value
        or any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)
        or "*" in value
        or ">" in value
        or not all(value.split("."))
    ):
        raise ValueError(
            f"{field_name} must be a non-empty concrete NATS subject without whitespace "
            f"or wildcards (*, >); got {value!r}"
        )


def _validate_subject_token(value: str, field_name: str) -> None:
    if not isinstance(value, str) or not _SUBJECT_TOKEN_RE.fullmatch(value):
        raise ValueError(
            f"{field_name} must be a non-empty ASCII subject token using only "
            f"[A-Za-z0-9_-]; got {value!r}"
        )


def _validate_subject_prefix(value: str, field_name: str) -> None:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field_name} must be a non-empty NATS subject prefix")
    if not all(_SUBJECT_TOKEN_RE.fullmatch(part) for part in value.split(".")):
        raise ValueError(
            f"{field_name} must be one or more dot-separated ASCII subject tokens "
            f"[A-Za-z0-9_-]; got {value!r}"
        )


def _validate_host_port(addr: str, field_name: str) -> None:
    if not isinstance(addr, str) or not addr or any(ch.isspace() for ch in addr):
        raise ValueError(f"{field_name} must be a non-empty host:port address; got {addr!r}")
    if ":" not in addr:
        raise ValueError(f"{field_name} must include a port (host:port); got {addr!r}")
    host, port_str = addr.rsplit(":", 1)
    if host.startswith("[") or host.endswith("]"):
        host_ok = host.startswith("[") and host.endswith("]") and len(host) > 2
    else:
        host_ok = bool(host) and ":" not in host
    try:
        port = int(port_str)
    except ValueError:
        port = 0
    if not host_ok or not (1 <= port <= 65_535):
        raise ValueError(
            f"{field_name} must be a valid host:port address with port 1..65535; got {addr!r}"
        )


def _validate_positive_finite(
    value: Any,
    field_name: str,
    *,
    upper_bound: float | None = None,
) -> None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(f"{field_name} must be a number; got {value!r}")
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"{field_name} must be a positive finite number; got {value!r}")
    if upper_bound is not None and value > upper_bound:
        raise ValueError(f"{field_name} must be at most {upper_bound}; got {value!r}")


def _validate_non_negative_finite(value: Any, field_name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(f"{field_name} must be a number; got {value!r}")
    if not math.isfinite(value) or value < 0.0:
        raise ValueError(f"{field_name} must be a non-negative finite number; got {value!r}")


@dataclass(frozen=True)
class NatsSink:
    """Publish JSON signal envelopes to Core NATS on `<prefix>.<group>.<name>`."""

    subject_prefix: str | None = None

    def __post_init__(self) -> None:
        if self.subject_prefix is not None:
            _validate_subject_prefix(self.subject_prefix, "NatsSink.subject_prefix")

    @property
    def effective_prefix(self) -> str:
        return self.subject_prefix if self.subject_prefix is not None else DEFAULT_SIGNAL_NATS_PREFIX

    def to_json(self) -> JsonObject:
        payload: JsonObject = {"type": "nats"}
        if self.subject_prefix is not None:
            payload["subject_prefix"] = self.subject_prefix
        return payload


@dataclass(frozen=True)
class TcpSink:
    """Stream newline-delimited JSON envelopes to a TCP endpoint (`host:port`)."""

    addr: str

    def __post_init__(self) -> None:
        _validate_host_port(self.addr, "TcpSink.addr")

    def to_json(self) -> JsonObject:
        return {"type": "tcp", "addr": self.addr}


@dataclass(frozen=True)
class UnixSink:
    """Stream newline-delimited JSON envelopes to a Unix domain socket path."""

    path: str

    def __post_init__(self) -> None:
        if not isinstance(self.path, str) or not self.path.strip() or "\x00" in self.path:
            raise ValueError(
                f"UnixSink.path must be a non-empty socket path without NUL bytes; got {self.path!r}"
            )

    def to_json(self) -> JsonObject:
        return {"type": "unix", "path": self.path}


@dataclass(frozen=True)
class StdoutSink:
    """Stream newline-delimited JSON envelopes to stdout."""

    def to_json(self) -> JsonObject:
        return {"type": "stdout"}


SignalSink = NatsSink | TcpSink | UnixSink | StdoutSink


def _sink_from_dict(data: Mapping[str, Any]) -> SignalSink:
    sink_type = data.get("type")
    extra_keys = set(data.keys()) - {"type"}
    if sink_type == "nats":
        unknown = extra_keys - {"subject_prefix"}
        if unknown:
            raise ValueError(f"unknown NatsSink field(s): {sorted(unknown)}")
        return NatsSink(subject_prefix=data.get("subject_prefix"))
    if sink_type == "tcp":
        unknown = extra_keys - {"addr"}
        if unknown:
            raise ValueError(f"unknown TcpSink field(s): {sorted(unknown)}")
        if "addr" not in data or not isinstance(data["addr"], str):
            raise ValueError("TcpSink requires a string 'addr'")
        return TcpSink(addr=data["addr"])
    if sink_type == "unix":
        unknown = extra_keys - {"path"}
        if unknown:
            raise ValueError(f"unknown UnixSink field(s): {sorted(unknown)}")
        if "path" not in data or not isinstance(data["path"], str):
            raise ValueError("UnixSink requires a string 'path'")
        return UnixSink(path=data["path"])
    if sink_type == "stdout":
        if extra_keys:
            raise ValueError(f"unknown StdoutSink field(s): {sorted(extra_keys)}")
        return StdoutSink()
    raise ValueError(f"unknown sink type {sink_type!r}; expected nats, tcp, unix, or stdout")


@dataclass(frozen=True)
class SignalOutput:
    """One named signal output streamed by `monte_signal_runner`."""

    name: str
    signal: Signal
    min_publish_interval_ms: int | None = None
    min_delta: float | None = None

    def __post_init__(self) -> None:
        _validate_subject_token(self.name, "SignalOutput.name")
        if not isinstance(self.signal, Signal):
            raise TypeError(
                f"SignalOutput.signal must be a Signal instance; got {type(self.signal).__name__}"
            )
        if self.min_publish_interval_ms is not None:
            if (
                isinstance(self.min_publish_interval_ms, bool)
                or not isinstance(self.min_publish_interval_ms, int)
                or self.min_publish_interval_ms < 0
            ):
                raise ValueError(
                    "SignalOutput.min_publish_interval_ms must be a non-negative integer; "
                    f"got {self.min_publish_interval_ms!r}"
                )
        if self.min_delta is not None:
            _validate_positive_finite(self.min_delta, "SignalOutput.min_delta")

    def to_json(self) -> JsonObject:
        payload: JsonObject = {
            "name": self.name,
            "signal_id": self.signal.id,
        }
        if self.min_publish_interval_ms is not None:
            payload["min_publish_interval_ms"] = self.min_publish_interval_ms
        if self.min_delta is not None:
            payload["min_delta"] = self.min_delta
        return payload


@dataclass(frozen=True)
class SignalRunnerFeedOverride:
    """Per-instrument channel, concrete subject, staleness age, and silence overrides."""

    channel: str | None = None
    subject: str | None = None
    stale_age_seconds: float | None = None
    max_feed_silence_seconds: float | None = None

    def __post_init__(self) -> None:
        if self.channel is not None and self.subject is not None:
            raise ValueError("SignalRunnerFeedOverride cannot set both channel and subject")
        if self.channel is not None:
            _validate_channel_name(self.channel, "SignalRunnerFeedOverride.channel")
        if self.subject is not None:
            _validate_concrete_subject(self.subject, "SignalRunnerFeedOverride.subject")
        if self.stale_age_seconds is not None:
            _validate_positive_finite(
                self.stale_age_seconds,
                "SignalRunnerFeedOverride.stale_age_seconds",
                upper_bound=MAX_FEED_TIMEOUT_SECONDS,
            )
        if self.max_feed_silence_seconds is not None:
            _validate_positive_finite(
                self.max_feed_silence_seconds,
                "SignalRunnerFeedOverride.max_feed_silence_seconds",
                upper_bound=MAX_FEED_TIMEOUT_SECONDS,
            )

    def to_json(self) -> JsonObject:
        payload: JsonObject = {}
        if self.channel is not None:
            payload["channel"] = self.channel
        if self.subject is not None:
            payload["subject"] = self.subject
        if self.stale_age_seconds is not None:
            payload["stale_age_seconds"] = self.stale_age_seconds
        if self.max_feed_silence_seconds is not None:
            payload["max_feed_silence_seconds"] = self.max_feed_silence_seconds
        return payload

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> SignalRunnerFeedOverride:
        if not isinstance(data, Mapping):
            raise ValueError("SignalRunnerFeedOverride entry must be an object")
        allowed = {"channel", "subject", "stale_age_seconds", "max_feed_silence_seconds"}
        unknown = set(data.keys()) - allowed
        if unknown:
            raise ValueError(f"unknown SignalRunnerFeedOverride field(s): {sorted(unknown)}")
        return cls(
            channel=data.get("channel"),
            subject=data.get("subject"),
            stale_age_seconds=data.get("stale_age_seconds"),
            max_feed_silence_seconds=data.get("max_feed_silence_seconds"),
        )


@dataclass(frozen=True)
class SignalRunnerConfig:
    """Configuration for the headless `monte_signal_runner` service.

    Takes Python `Signal` objects in `outputs` (and optional auxiliary `signals`),
    automatically collects the full transitive signal dependency closure, and
    infers `feeds` from `required_instruments` unless explicit `feeds` are given.
    """

    group: str
    outputs: Sequence[SignalOutput]
    sink: SignalSink = field(default_factory=NatsSink)
    signals: Sequence[Signal] = ()
    feeds: Sequence[Mapping[str, Any]] | None = None
    feed_settings: Mapping[str, Mapping[str, Any]] | None = None
    feed_overrides: Mapping[str, SignalRunnerFeedOverride | Mapping[str, Any]] | None = None
    onchain_blocks: str = "finalized"
    max_book_depth_bps: float | None = None
    max_feed_silence_seconds: Mapping[str, float] | None = None
    stale_feed_age_seconds: float | None = None
    subjects: Sequence[str] = ()

    def __post_init__(self) -> None:
        _validate_subject_token(self.group, "SignalRunnerConfig.group")
        outputs = tuple(self.outputs)
        if not outputs:
            raise ValueError("SignalRunnerConfig.outputs must list at least one output")
        seen_names: set[str] = set()
        for output in outputs:
            if not isinstance(output, SignalOutput):
                raise TypeError(
                    "SignalRunnerConfig.outputs entries must be SignalOutput instances; "
                    f"got {type(output).__name__}"
                )
            if output.name in seen_names:
                raise ValueError(f"duplicate output name {output.name!r}")
            seen_names.add(output.name)
        object.__setattr__(self, "outputs", outputs)

        if not isinstance(self.sink, NatsSink | TcpSink | UnixSink | StdoutSink):
            raise TypeError(
                "SignalRunnerConfig.sink must be NatsSink, TcpSink, UnixSink, or StdoutSink; "
                f"got {type(self.sink).__name__}"
            )

        extra_signals = tuple(self.signals)
        for signal in extra_signals:
            if not isinstance(signal, Signal):
                raise TypeError(
                    "SignalRunnerConfig.signals entries must be Signal instances; "
                    f"got {type(signal).__name__}"
                )
        object.__setattr__(self, "signals", extra_signals)

        if self.onchain_blocks not in _ONCHAIN_BLOCKS:
            raise ValueError(
                f"onchain_blocks must be one of {sorted(_ONCHAIN_BLOCKS)}; "
                f"got {self.onchain_blocks!r}"
            )
        if self.max_book_depth_bps is not None:
            _validate_non_negative_finite(
                self.max_book_depth_bps, "SignalRunnerConfig.max_book_depth_bps"
            )
        if self.stale_feed_age_seconds is not None:
            _validate_positive_finite(
                self.stale_feed_age_seconds,
                "SignalRunnerConfig.stale_feed_age_seconds",
                upper_bound=MAX_FEED_TIMEOUT_SECONDS,
            )
        if self.max_feed_silence_seconds is not None:
            for instrument, seconds in self.max_feed_silence_seconds.items():
                _validate_positive_finite(
                    seconds,
                    f"SignalRunnerConfig.max_feed_silence_seconds[{instrument!r}]",
                    upper_bound=MAX_FEED_TIMEOUT_SECONDS,
                )
        if self.feed_overrides is not None:
            if not isinstance(self.feed_overrides, Mapping):
                raise TypeError("SignalRunnerConfig.feed_overrides must be a mapping")
            normalized_overrides: dict[str, SignalRunnerFeedOverride] = {}
            for instrument, raw_override in self.feed_overrides.items():
                if isinstance(raw_override, SignalRunnerFeedOverride):
                    normalized_overrides[str(instrument)] = raw_override
                elif isinstance(raw_override, Mapping):
                    normalized_overrides[str(instrument)] = SignalRunnerFeedOverride.from_dict(
                        raw_override
                    )
                else:
                    raise TypeError(
                        "SignalRunnerConfig.feed_overrides values must be "
                        "SignalRunnerFeedOverride or mapping; "
                        f"got {type(raw_override).__name__}"
                    )
            object.__setattr__(self, "feed_overrides", normalized_overrides)

        if self.max_feed_silence_seconds is not None and self.feed_overrides is not None:
            top_level_instruments = {
                canonical_instrument_id(inst) for inst in self.max_feed_silence_seconds
            }
            for instrument, override in self.feed_overrides.items():
                if (
                    override.max_feed_silence_seconds is not None
                    and canonical_instrument_id(instrument) in top_level_instruments
                ):
                    canon = canonical_instrument_id(instrument)
                    raise ValueError(
                        f"max_feed_silence_seconds for {canon} is set in both "
                        f"max_feed_silence_seconds and feed_overrides[{canon!r}]; "
                        "set it in one place only"
                    )

        if self.feeds is not None:
            if not isinstance(self.feeds, Sequence) or isinstance(self.feeds, str | bytes):
                raise ValueError("SignalRunnerConfig.feeds must be a sequence of feed objects")
            feeds_list: list[JsonObject] = []
            for feed in self.feeds:
                if not isinstance(feed, Mapping):
                    raise ValueError("each SignalRunnerConfig.feeds entry must be a mapping")
                feeds_list.append(dict(feed))
            object.__setattr__(self, "feeds", feeds_list)

        if not isinstance(self.subjects, Sequence) or isinstance(self.subjects, str | bytes):
            raise ValueError("SignalRunnerConfig.subjects must be a sequence of NATS subjects")
        subjects = tuple(self.subjects)
        for subject in subjects:
            if (
                not isinstance(subject, str)
                or not subject
                or any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in subject)
                or not all(subject.split("."))
            ):
                raise ValueError(
                    "SignalRunnerConfig.subjects entries must be non-empty NATS subjects "
                    f"without whitespace or empty tokens; got {subject!r}"
                )
        object.__setattr__(self, "subjects", subjects)

    def signal_closure(self) -> list[Signal]:
        """Collect all signals and their transitive dependencies in deterministic order."""
        collected: dict[str, Signal] = {}
        for output in self.outputs:
            for signal in output.signal.closure():
                collected.setdefault(signal.id, signal)
        for signal in self.signals:
            for dependency in signal.closure():
                collected.setdefault(dependency.id, dependency)
        return list(collected.values())

    def inferred_feeds(self, signals: Sequence[Signal] | None = None) -> list[JsonObject]:
        """Infer sorted `feeds` entries from `required_instruments` across the signal closure."""
        closure = self.signal_closure() if signals is None else signals
        instruments: set[str] = set()
        for signal in closure:
            for instrument in signal.required_instruments:
                instruments.add(canonical_instrument_id(instrument))
        return [{"instrument": instrument} for instrument in sorted(instruments)]

    def nats_subject(self, output_name: str) -> str | None:
        """Return the NATS subject (`<prefix>.<group>.<name>`) for `output_name`, or `None`."""
        if not isinstance(self.sink, NatsSink):
            return None
        return f"{self.sink.effective_prefix}.{self.group}.{output_name}"

    def to_dict(self) -> JsonObject:
        signal_objects = self.signal_closure()
        feeds = (
            [dict(feed) for feed in self.feeds]
            if self.feeds is not None
            else self.inferred_feeds(signal_objects)
        )
        payload: JsonObject = {
            "group": self.group,
            "feeds": feeds,
            "signals": [signal.to_json() for signal in signal_objects],
            "outputs": [output.to_json() for output in self.outputs],
            "sink": self.sink.to_json(),
            "onchain_blocks": self.onchain_blocks,
        }
        if self.feed_settings:
            payload["feed_settings"] = {
                canonical_instrument_id(instrument): dict(settings)
                for instrument, settings in sorted(self.feed_settings.items())
            }
        if self.feed_overrides:
            payload["feed_overrides"] = {
                canonical_instrument_id(instrument): override.to_json()
                for instrument, override in sorted(self.feed_overrides.items())
            }
        if self.max_book_depth_bps is not None:
            payload["max_book_depth_bps"] = self.max_book_depth_bps
        if self.max_feed_silence_seconds:
            payload["max_feed_silence_seconds"] = {
                canonical_instrument_id(instrument): seconds
                for instrument, seconds in sorted(self.max_feed_silence_seconds.items())
            }
        if self.stale_feed_age_seconds is not None:
            payload["stale_feed_age_seconds"] = self.stale_feed_age_seconds
        if self.subjects:
            payload["subjects"] = list(self.subjects)
        return canonicalize_payload(payload)

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> SignalRunnerConfig:
        """Deserialize a `SignalRunnerConfig` dictionary back into Python objects."""
        allowed_keys = {
            "group",
            "feeds",
            "feed_settings",
            "feed_overrides",
            "signals",
            "outputs",
            "sink",
            "onchain_blocks",
            "max_book_depth_bps",
            "max_feed_silence_seconds",
            "stale_feed_age_seconds",
            "subjects",
        }
        unknown = set(data.keys()) - allowed_keys
        if unknown:
            raise ValueError(f"unknown SignalRunnerConfig field(s): {sorted(unknown)}")

        signal_specs = data.get("signals", ())
        signals_by_id = deserialize_signal_closure(signal_specs)
        raw_outputs = data.get("outputs")
        if not isinstance(raw_outputs, Sequence) or isinstance(raw_outputs, str | bytes):
            raise ValueError("SignalRunnerConfig.outputs must be a sequence")

        outputs: list[SignalOutput] = []
        output_signal_ids: set[str] = set()
        for entry in raw_outputs:
            if not isinstance(entry, Mapping):
                raise ValueError("each output entry must be an object")
            extra = set(entry.keys()) - {
                "name",
                "signal_id",
                "min_publish_interval_ms",
                "min_delta",
            }
            if extra:
                raise ValueError(f"unknown SignalOutput field(s): {sorted(extra)}")
            signal_id = entry.get("signal_id")
            if not isinstance(signal_id, str):
                raise ValueError(f"output signal_id must be a string; got {signal_id!r}")
            if signal_id not in signals_by_id:
                raise ValueError(f"unknown output signal_id {signal_id!r}")
            name = entry.get("name")
            if not isinstance(name, str):
                raise ValueError(f"output name must be a string; got {name!r}")
            signal = signals_by_id[signal_id]
            output_signal_ids.update(dep.id for dep in signal.closure())
            outputs.append(
                SignalOutput(
                    name=name,
                    signal=signal,
                    min_publish_interval_ms=entry.get("min_publish_interval_ms"),
                    min_delta=entry.get("min_delta"),
                )
            )

        extra_signals = [
            signal
            for signal_id, signal in signals_by_id.items()
            if signal_id not in output_signal_ids
        ]
        raw_sink = data.get("sink")
        if not isinstance(raw_sink, Mapping):
            raise ValueError("SignalRunnerConfig.sink must be an object")

        raw_feeds = data.get("feeds")
        if raw_feeds is not None:
            if not isinstance(raw_feeds, Sequence) or isinstance(raw_feeds, str | bytes):
                raise ValueError("SignalRunnerConfig.feeds must be a sequence")
            feeds = []
            for feed in raw_feeds:
                if not isinstance(feed, Mapping):
                    raise ValueError("each SignalRunnerConfig.feeds entry must be an object")
                feeds.append(dict(feed))
        else:
            feeds = None

        raw_feed_settings = data.get("feed_settings")
        if raw_feed_settings is not None:
            if not isinstance(raw_feed_settings, Mapping):
                raise ValueError("SignalRunnerConfig.feed_settings must be an object")
            feed_settings = {}
            for k, v in raw_feed_settings.items():
                if not isinstance(k, str) or not isinstance(v, Mapping):
                    raise ValueError(
                        "SignalRunnerConfig.feed_settings must map instrument strings to objects"
                    )
                feed_settings[k] = dict(v)
        else:
            feed_settings = None

        raw_feed_overrides = data.get("feed_overrides")
        if raw_feed_overrides is not None and not isinstance(raw_feed_overrides, Mapping):
            raise ValueError("SignalRunnerConfig.feed_overrides must be an object")
        feed_overrides = (
            {
                k: SignalRunnerFeedOverride.from_dict(v)
                for k, v in raw_feed_overrides.items()
            }
            if raw_feed_overrides is not None
            else None
        )
        raw_silence = data.get("max_feed_silence_seconds")
        if raw_silence is not None:
            if not isinstance(raw_silence, Mapping):
                raise ValueError("SignalRunnerConfig.max_feed_silence_seconds must be an object")
            max_feed_silence = dict(raw_silence)
        else:
            max_feed_silence = None

        group = data.get("group")
        if not isinstance(group, str):
            raise ValueError(f"SignalRunnerConfig.group must be a string; got {group!r}")
        onchain_blocks = data.get("onchain_blocks", "finalized")
        if not isinstance(onchain_blocks, str):
            raise ValueError(
                f"SignalRunnerConfig.onchain_blocks must be a string; got {onchain_blocks!r}"
            )
        raw_subjects = data.get("subjects", ())
        if not isinstance(raw_subjects, Sequence) or isinstance(raw_subjects, str | bytes):
            raise ValueError("SignalRunnerConfig.subjects must be a sequence of strings")

        return cls(
            group=group,
            outputs=outputs,
            sink=_sink_from_dict(raw_sink),
            signals=extra_signals,
            feeds=feeds,
            feed_settings=feed_settings,
            feed_overrides=feed_overrides,
            onchain_blocks=onchain_blocks,
            max_book_depth_bps=data.get("max_book_depth_bps"),
            max_feed_silence_seconds=max_feed_silence,
            stale_feed_age_seconds=data.get("stale_feed_age_seconds"),
            subjects=tuple(raw_subjects),
        )

    @classmethod
    def from_json(cls, raw: str) -> SignalRunnerConfig:
        data = json.loads(raw)
        if not isinstance(data, Mapping):
            raise ValueError("SignalRunnerConfig JSON must be an object")
        return cls.from_dict(data)

    def validate_with_binary(
        self,
        *,
        repo_root: Path | None = None,
        cargo: str = "cargo",
        env: Mapping[str, str] | None = None,
    ) -> str:
        """Validate this config against the Rust `monte_signal_runner --validate-only` binary."""
        with TemporaryDirectory(prefix="monte-signal-runner-") as tmpdir:
            config_path = Path(tmpdir) / "signal_runner.json"
            config_path.write_text(self.to_json(), encoding="utf-8")
            completed = run_signal_runner_binary(
                config_path,
                ["--validate-only"],
                repo_root=repo_root,
                cargo=cargo,
                env=env,
            )
        if completed.returncode != 0:
            raise RuntimeError(
                "monte_signal_runner validation failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}"
            )
        return completed.stdout.strip()


def run_signal_runner_binary(
    config_path: Path,
    extra_args: Sequence[str] = (),
    *,
    repo_root: Path | None = None,
    cargo: str = "cargo",
    env: Mapping[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Invoke the Rust `monte_signal_runner` binary without raising on non-zero exit."""
    run_env = os.environ.copy()
    if env is not None:
        run_env.update(env)
    cwd = Path(__file__).resolve().parents[2] if repo_root is None else repo_root
    override = prebuilt_binary_override(SIGNAL_RUNNER_BINARY_ENV, run_env)
    if override is not None:
        command = [str(override), "--config", str(config_path), *extra_args]
    else:
        command = [
            cargo,
            "run",
            "-q",
            *cargo_profile_args(run_env),
            *cargo_target_args("monte-runtime", "monte_signal_runner", run_env),
            "--",
            "--config",
            str(config_path),
            *extra_args,
        ]
    return subprocess.run(
        command,
        cwd=cwd,
        env=run_env,
        text=True,
        capture_output=True,
        check=False,
    )


__all__ = [
    "DEFAULT_SIGNAL_NATS_PREFIX",
    "MAX_FEED_TIMEOUT_SECONDS",
    "NatsSink",
    "SignalOutput",
    "SignalRunnerConfig",
    "SignalRunnerFeedOverride",
    "SignalSink",
    "StdoutSink",
    "TcpSink",
    "UnixSink",
    "run_signal_runner_binary",
]
