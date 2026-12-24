from __future__ import annotations

from collections.abc import Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from monte._config import serialize_feed_settings, validate_feed_settings
from monte.market_data.venue_names import canonical_instrument_id, canonicalize_payload
from monte.signal_sampling._spec import (
    JsonObject,
    json_value as _json_value,
    lookahead_id as _lookahead_id,
    sampler_id as _sampler_id,
)
from monte.signal_sampling.lookaheads import Lookahead
from monte.signal_sampling.samplers import Sampler
from monte.signals import Signal
from monte._cargo import (
    SIGNAL_SAMPLING_BINARY_ENV,
    cargo_manifest_path,
    cargo_profile_args,
    cargo_profile_dir,
    cargo_target_args,
    prebuilt_binary_override,
)
from monte._hashing import canonical_json_digest, file_sha256

SIGNAL_SAMPLING_ROOT_ENV = "SIGNAL_SAMPLING_ROOT"
SAMPLE_TABLE_FILENAME = "samples.csv"
SAMPLING_METADATA_FILENAME = "sampling_metadata.json"
SAMPLING_METADATA_VERSION = 2
SAMPLING_SPEC_FILENAME = "spec.json"
SAMPLING_ID_LENGTH = 15
SAMPLING_PARAMETER_ENV_KEYS = {
    SIGNAL_SAMPLING_ROOT_ENV,
    "DATA_DIR",
    "INSTRUMENT_METADATA_PATH",
    "MARKET_DATA_COLO",
    "MARKET_DATA_FALLBACK_ROOT",
    "MARKET_DATA_ROOT",
}
SAMPLING_ID_ENV_KEYS = SAMPLING_PARAMETER_ENV_KEYS - {SIGNAL_SAMPLING_ROOT_ENV}


def _required_instruments(value: Any, value_type: str) -> set[str]:
    try:
        return set(value.required_instruments)
    except AttributeError as error:
        raise TypeError(
            f"SignalSamplingSpec {value_type}s must expose required_instruments"
        ) from error


def _sampler_json(sampler: Any) -> Any:
    if isinstance(sampler, Sampler):
        return sampler.to_json()

    value = canonicalize_payload(_json_value(sampler, signal_refs=True))
    if not isinstance(value, Mapping):
        return value

    sampler_type = value.get("type")
    if not isinstance(sampler_type, str):
        return value

    params = {
        str(key): item
        for key, item in value.items()
        if key not in {"id", "type"}
    }
    return {"id": _sampler_id(sampler_type, params), "type": sampler_type, **params}


def _lookahead_json(lookahead: Any) -> Any:
    if isinstance(lookahead, Lookahead):
        return lookahead.to_json()

    value = canonicalize_payload(_json_value(lookahead, signal_refs=True))
    if not isinstance(value, Mapping):
        return value

    lookahead_type = value.get("type")
    if not isinstance(lookahead_type, str):
        return value

    params = {
        str(key): item
        for key, item in value.items()
        if key not in {"id", "type"}
    }
    return {"id": _lookahead_id(lookahead_type, params), "type": lookahead_type, **params}


def _signal_ref(signal: Any) -> str:
    if isinstance(signal, Signal):
        return signal.id
    if isinstance(signal, str):
        return signal

    value = _json_value(signal)
    if isinstance(value, Mapping):
        signal_id = value.get("id")
        if isinstance(signal_id, str):
            return signal_id

    raise ValueError(
        "output_signals entries must be Signal objects, signal ids, or mappings with id"
    )


@dataclass(frozen=True, init=False)
class SignalSamplingSpec:
    signals: Sequence[Any]
    samplers: Sequence[Any]
    output_signals: Sequence[Any]
    lookaheads: Sequence[Any] = field(default_factory=tuple)
    init_ts: int | str | None = None
    start_ts: int | str | None = None
    end_ts: int | str | None = None
    _output_path: str | None = field(default=None, repr=False)
    output_format: str | None = None
    name: str | None = None
    #: What each feed does with its market data, keyed by instrument, e.g.
    #: ``{"BINANCE.BTCUSDT": {"max_book_depth_bps": 200, "seeding_mode":
    #: "immediate", "trades_lead_the_book": False, "caps_book_depth": False}}``,
    #: so a sample runs with the same book depth and feed policies as
    #: simulation and live.
    feed_settings: Mapping[str, Mapping[str, Any]] | None = None

    def __init__(
        self,
        signals: Sequence[Any],
        samplers: Sequence[Any],
        output_signals: Sequence[Any],
        lookaheads: Sequence[Any] = (),
        init_ts: int | str | None = None,
        start_ts: int | str | None = None,
        end_ts: int | str | None = None,
        output_path: str | Path | None = None,
        output_format: str | None = None,
        name: str | None = None,
        feed_settings: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> None:
        object.__setattr__(self, "signals", signals)
        object.__setattr__(self, "samplers", samplers)
        object.__setattr__(self, "output_signals", output_signals)
        object.__setattr__(self, "lookaheads", lookaheads)
        object.__setattr__(self, "init_ts", init_ts)
        object.__setattr__(self, "start_ts", start_ts)
        object.__setattr__(self, "end_ts", end_ts)
        object.__setattr__(
            self,
            "_output_path",
            str(output_path) if output_path is not None else None,
        )
        object.__setattr__(self, "output_format", output_format)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "feed_settings", feed_settings)
        self.__post_init__()

    def __post_init__(self) -> None:
        if self.name is not None:
            _validate_sampling_name(self.name, "SignalSamplingSpec.name")
        if self.feed_settings is not None:
            validate_feed_settings(self.feed_settings)

    @property
    def output_path(self) -> str | None:
        return _sampling_output_path_value(self, _sampling_env(None))

    def to_dict(self) -> JsonObject:
        signal_objects = self._signal_closure(
            [*self.signals, *self.output_signals, *self.samplers, *self.lookaheads]
        )
        literal_signals = [
            _json_value(signal)
            for signal in self.signals
            if not isinstance(signal, Signal)
        ]
        signals = [signal.to_json() for signal in signal_objects] + literal_signals
        samplers = [_sampler_json(sampler) for sampler in self.samplers]
        lookaheads = [_lookahead_json(lookahead) for lookahead in self.lookaheads]

        spec: JsonObject = {
            "samplers": samplers,
            "signals": signals,
            "output_signals": [_signal_ref(signal) for signal in self.output_signals],
            "feeds": self._infer_feeds(
                [*self.signals, *self.output_signals],
                self.samplers,
                self.lookaheads,
            ),
        }
        if self.feed_settings:
            spec["feed_settings"] = serialize_feed_settings(self.feed_settings)
        if lookaheads:
            spec["lookaheads"] = lookaheads
        if self.init_ts is not None:
            spec["init_ts"] = self.init_ts
        if self.start_ts is not None:
            spec["start_ts"] = self.start_ts
        if self.end_ts is not None:
            spec["end_ts"] = self.end_ts
        if self.name is not None:
            spec["name"] = self.name
        if self._output_path is not None:
            spec["output_path"] = self._output_path
        if self.output_format is not None:
            spec["output_format"] = self.output_format
        return canonicalize_payload(spec)

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)

    @staticmethod
    def _infer_feeds(
        signals: Sequence[Any],
        samplers: Sequence[Any],
        lookaheads: Sequence[Any] = (),
    ) -> list[JsonObject]:
        instruments: set[str] = set()
        for signal in signals:
            instruments.update(_required_instruments(signal, "signal"))
        for sampler in samplers:
            instruments.update(_required_instruments(sampler, "sampler"))
        for lookahead in lookaheads:
            instruments.update(_required_instruments(lookahead, "lookahead"))
        # Custom inputs may still declare instruments under a venue's old name.
        canonical = {canonical_instrument_id(instrument) for instrument in instruments}
        return [{"instrument": instrument} for instrument in sorted(canonical)]

    @staticmethod
    def _signal_closure(values: Sequence[Any]) -> list[Signal]:
        signals: dict[str, Signal] = {}
        for value in values:
            _collect_signal_closure_from_value(value, signals)
        return list(signals.values())


def _collect_signal_closure_from_value(value: Any, signals: dict[str, Signal]) -> None:
    if isinstance(value, Signal):
        for signal in value.closure():
            signals.setdefault(signal.id, signal)
        return
    if isinstance(value, Sampler):
        _collect_signal_closure_from_value(value.params, signals)
        return
    if isinstance(value, Lookahead):
        _collect_signal_closure_from_value(value.params, signals)
        return
    if isinstance(value, Mapping):
        for item in value.values():
            _collect_signal_closure_from_value(item, signals)
        return
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for item in value:
            _collect_signal_closure_from_value(item, signals)


class SignalSamplingResult(subprocess.CompletedProcess[str]):
    """Sampling process result with one final CSV path per input spec, in order."""

    def __init__(
        self,
        args: list[str],
        stdout: str,
        stderr: str,
        output_paths: tuple[Path, ...],
    ) -> None:
        super().__init__(args, 0, stdout, stderr)
        self.output_paths = output_paths


class SignalSampling:
    """Thin wrapper around the Rust signal sampling binary."""

    @staticmethod
    def run(
        spec: SignalSamplingSpec,
        *,
        binary_path: str | Path | Sequence[str | Path] | None = None,
        env: Mapping[str, str | Path] | None = None,
    ) -> SignalSamplingResult:
        return SignalSampling.run_many([spec], binary_path=binary_path, env=env)

    @staticmethod
    def run_many(
        specs: Sequence[SignalSamplingSpec],
        *,
        binary_path: str | Path | Sequence[str | Path] | None = None,
        env: Mapping[str, str | Path] | None = None,
    ) -> SignalSamplingResult:
        """Replay uncached specs together, with one distinct CSV per spec.

        Rust checks that replay times, ordered feeds, feed settings and clock
        schedules match across the specs it receives. The returned output_paths
        includes cached results in the original spec order.
        """
        if not specs:
            raise ValueError("run_many requires at least one sampling spec")
        sampling_env = _sampling_env(env)
        command, binary = _sampling_command_and_binary(binary_path, sampling_env)
        with ExitStack() as stack:
            tmpdir = stack.enter_context(TemporaryDirectory(prefix="monte-sampling-spec-"))
            jobs = [
                _prepare_sampling(
                    spec, command, sampling_env, binary, Path(tmpdir) / f"{i}.json",
                )
                for i, spec in enumerate(specs)
            ]
            _check_destinations(jobs)
            output_paths = tuple(job.output_path for job in jobs)
            pending = []
            reused = []
            for job in jobs:
                if job.reusable():
                    job.save_spec()
                    reused.append(f"reused sampling {job.output_path}\n")
                else:
                    pending.append(job)

            # Rust renames CSVs individually. Keep managed batch outputs away
            # from existing cache entries until every rename has succeeded.
            outputs = []
            for job in pending or jobs:
                output = job.output_path
                if len(pending) > 1 and job.metadata is not None:
                    output.parent.mkdir(parents=True, exist_ok=True)
                    stage = stack.enter_context(TemporaryDirectory(dir=output.parent))
                    output = Path(stage) / output.name
                outputs.append(output)

            active = pending or jobs
            published_args = _sampling_args(command, active)
            if not pending:
                return SignalSamplingResult(published_args, "".join(reused), "", output_paths)

            for job in pending:
                job.spec_path.write_text(f"{job.spec_json}\n", encoding="utf-8")
            result = subprocess.run(
                _sampling_args(command, pending, outputs),
                text=True,
                capture_output=True,
                check=True,
                cwd=_repo_root(),
                env=sampling_env,
            )
            for job, output in zip(pending, outputs):
                if job.metadata is not None:
                    # A failure during publication must leave a cache miss.
                    job.metadata_path.unlink(missing_ok=True)
                    if output != job.output_path:
                        output.replace(job.output_path)
                    job.save_spec()
                    _write_sampling_metadata(job.metadata_path, job.metadata)
            return SignalSamplingResult(
                published_args, "".join(reused) + result.stdout, result.stderr, output_paths
            )

    @staticmethod
    def run_json(
        spec_json: str,
        *,
        output_path: str | Path | None = None,
        binary_path: str | Path | Sequence[str | Path] | None = None,
        env: Mapping[str, str | Path] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        sampling_env = _sampling_env(env)
        command = _sampling_command(binary_path, sampling_env)
        if output_path is not None:
            command = [*command, "--output-path", str(output_path)]
        return subprocess.run(
            command,
            input=spec_json,
            text=True,
            capture_output=True,
            check=True,
            cwd=_repo_root(),
            env=sampling_env,
        )


def sampling_book_fields_from_market_data_to_csv(
    *,
    spec: SignalSamplingSpec,
    output_path: str | Path,
    market_data_root: str | Path | None = None,
    binary_path: str | Path | Sequence[str | Path] | None = None,
) -> subprocess.CompletedProcess[str]:
    payload = spec.to_dict()
    payload["output_path"] = str(output_path)
    payload["output_format"] = payload.get("output_format") or "csv"

    env: dict[str, str | Path] = {}
    if market_data_root is not None:
        env["MARKET_DATA_ROOT"] = market_data_root

    return SignalSampling.run_json(
        json.dumps(payload, separators=(",", ":")),
        output_path=output_path,
        binary_path=binary_path,
        env=env,
    )


def _sampling_command(
    binary_path: str | Path | Sequence[str | Path] | None,
    env: Mapping[str, str] | None = None,
) -> list[str]:
    if binary_path is None:
        override = prebuilt_binary_override(SIGNAL_SAMPLING_BINARY_ENV, env)
        if override is not None:
            return [str(override)]
        return _default_sampling_command(env)
    if isinstance(binary_path, Sequence) and not isinstance(binary_path, str | bytes | bytearray):
        return [str(part) for part in binary_path]
    return [str(binary_path)]


def _sampling_command_and_binary(
    binary_path: str | Path | Sequence[str | Path] | None,
    env: Mapping[str, str],
) -> tuple[list[str], JsonObject]:
    if binary_path is None:
        override = prebuilt_binary_override(SIGNAL_SAMPLING_BINARY_ENV, env)
        if override is not None:
            command = [str(override)]
            return command, _binary_fingerprint(command)
        binary = _build_default_sampling_binary(env)
        command = [str(binary["path"])]
        fingerprint = {
            "kind": "compiled_binary",
            "path": str(binary["path"]),
            "build_command": binary["build_command"],
            "sha256": file_sha256(binary["path"]),
        }
        return command, {**fingerprint, "hash": canonical_json_digest(fingerprint)}

    command = _sampling_command(binary_path, env)
    return command, _binary_fingerprint(command)


def _build_default_sampling_binary(env: Mapping[str, str]) -> JsonObject:
    build_command = [
        "cargo",
        "build",
        "--message-format=json",
        *cargo_profile_args(env),
        *cargo_target_args("monte-signal-sampling", "signal_sampling", env),
    ]
    result = subprocess.run(
        build_command,
        text=True,
        capture_output=True,
        check=True,
        cwd=_repo_root(),
        env=dict(env),
    )

    executable = _compiled_binary_from_cargo_output(result.stdout)
    if executable is None:
        executable = _default_sampling_binary_path(env)
    if not executable.is_file():
        raise FileNotFoundError(f"compiled signal_sampling binary not found: {executable}")

    return {
        "path": executable,
        "build_command": build_command,
    }


def _compiled_binary_from_cargo_output(output: str) -> Path | None:
    for line in output.splitlines():
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            continue

        executable = message.get("executable")
        target = message.get("target", {})
        if (
            message.get("reason") == "compiler-artifact"
            and executable
            and "bin" in target.get("kind", [])
            and target.get("name") == "signal_sampling"
        ):
            return Path(executable)
    return None


def _default_sampling_binary_path(env: Mapping[str, str]) -> Path:
    manifest = cargo_manifest_path(env)
    base_dir = manifest.parent if manifest is not None else _repo_root()
    target_dir = Path(env.get("CARGO_TARGET_DIR", base_dir / "target"))
    if not target_dir.is_absolute():
        target_dir = base_dir / target_dir
    executable = "signal_sampling.exe" if os.name == "nt" else "signal_sampling"
    return target_dir / cargo_profile_dir(env) / executable


def _default_sampling_command(env: Mapping[str, str] | None = None) -> list[str]:
    return [
        "cargo",
        "run",
        "-q",
        *cargo_profile_args(env),
        *cargo_target_args("monte-signal-sampling", "signal_sampling", env),
        "--",
    ]


def _sampling_env(env: Mapping[str, str | Path] | None) -> dict[str, str]:
    merged = _dotenv_values(_repo_root() / ".env")
    merged.update(os.environ)
    if env is not None:
        merged.update({key: str(value) for key, value in env.items()})
    return merged


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


@dataclass(frozen=True)
class _SamplingJob:
    spec_json: str
    spec_path: Path
    output_path: Path
    named_output: bool
    metadata: JsonObject | None

    @property
    def cached_spec_path(self) -> Path:
        return self.output_path.parent / SAMPLING_SPEC_FILENAME

    @property
    def metadata_path(self) -> Path:
        return self.output_path.parent / SAMPLING_METADATA_FILENAME

    def destinations(self) -> tuple[Path, ...]:
        if self.metadata is None:
            return (self.output_path,)
        return self.output_path, self.cached_spec_path, self.metadata_path

    def save_spec(self) -> None:
        self.cached_spec_path.parent.mkdir(parents=True, exist_ok=True)
        self.cached_spec_path.write_text(f"{self.spec_json}\n", encoding="utf-8")

    def reusable(self) -> bool:
        return self.metadata is not None and _can_reuse_sampling(
            self.output_path,
            self.metadata_path,
            self.metadata,
            spec_path=self.cached_spec_path,
            log_cache_miss=_directory_has_files(self.output_path.parent),
        )


def _check_destinations(jobs: Sequence[_SamplingJob]) -> None:
    paths = [path for job in jobs for path in job.destinations()]
    resolved = set()
    for path in paths:
        destination = path.resolve()
        if destination in resolved:
            raise ValueError(f"duplicate sampling destination {path}")
        resolved.add(destination)

    if len(jobs) < 2:
        return
    # Staging hides final paths from Rust. Probe names in a temporary directory
    # per physical parent, including for cached jobs and their sidecar files.
    with ExitStack() as stack:
        probes: dict[tuple[int, int], Path] = {}
        for path in paths:
            path.parent.mkdir(parents=True, exist_ok=True)
            info = path.parent.stat()
            key = (info.st_dev, info.st_ino)
            if key not in probes:
                probes[key] = Path(stack.enter_context(TemporaryDirectory(dir=path.parent)))
            try:
                (probes[key] / path.name).touch(exist_ok=False)
            except FileExistsError as error:
                raise ValueError(f"duplicate sampling destination {path}") from error


def _sampling_args(
    command: Sequence[str],
    jobs: Sequence[_SamplingJob],
    staged_outputs: Sequence[Path] | None = None,
) -> list[str]:
    args = list(command)
    for i, job in enumerate(jobs):
        spec = job.spec_path
        output = job.output_path
        if staged_outputs is not None:
            output = staged_outputs[i]
        elif job.metadata is not None:
            spec = job.cached_spec_path
        if i == 0:
            args.extend(["--spec", str(spec)])
            if not job.named_output or output != job.output_path:
                args.extend(["--output-path", str(output)])
        else:
            args.extend(["--also-sample", str(spec), str(output)])
    return args


def _prepare_sampling(
    spec: SignalSamplingSpec,
    command: Sequence[str],
    env: Mapping[str, str],
    binary: JsonObject,
    temporary_spec: Path,
) -> _SamplingJob:
    spec_json = spec.to_json(indent=2)
    sampling_id = _sampling_run_id(
        spec_json=spec_json, command=command, env=env, binary=binary
    )
    output_path = _sampling_output_path(spec, env, sampling_id=sampling_id)
    if output_path is None:
        raise ValueError("SignalSamplingSpec.output_path or SIGNAL_SAMPLING_ROOT is required")
    if spec._output_path is not None:
        return _SamplingJob(spec_json, temporary_spec, output_path, False, None)

    metadata = _sampling_metadata(
        spec_json=spec_json,
        command=command,
        env=env,
        output_path=output_path,
        binary=binary,
        sampling_id=sampling_id,
    )
    return _SamplingJob(
        spec_json,
        temporary_spec,
        output_path,
        spec.name is not None,
        metadata,
    )


def _sampling_output_path(
    spec: SignalSamplingSpec,
    env: Mapping[str, str],
    *,
    sampling_id: str | None = None,
) -> Path | None:
    output_path = _sampling_output_path_value(spec, env, sampling_id=sampling_id)
    if output_path is None:
        return None
    return _repo_relative_path(output_path)


def _sampling_output_path_value(
    spec: SignalSamplingSpec,
    env: Mapping[str, str],
    *,
    sampling_id: str | None = None,
) -> str | None:
    if spec._output_path is not None:
        return spec._output_path

    folder_name = spec.name or sampling_id
    if folder_name is None:
        return None

    sampling_root = env.get(SIGNAL_SAMPLING_ROOT_ENV)
    if not sampling_root:
        raise ValueError(
            f"{SIGNAL_SAMPLING_ROOT_ENV} is required when "
            "SignalSamplingSpec.output_path is not specified"
        )
    return str(Path(sampling_root) / folder_name / SAMPLE_TABLE_FILENAME)


def _sampling_metadata(
    *,
    spec_json: str,
    command: Sequence[str],
    env: Mapping[str, str],
    output_path: Path,
    binary: JsonObject,
    sampling_id: str,
) -> JsonObject:
    sampling_params = _sampling_parameters(command, env, output_path)
    return {
        "version": SAMPLING_METADATA_VERSION,
        "sampling_id": sampling_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "output_path": str(output_path),
        "hashes": {
            "spec": canonical_json_digest(json.loads(spec_json)),
            "sampling_params": canonical_json_digest(sampling_params),
            "binary": binary["hash"],
        },
        "sampling_params": sampling_params,
        "binary": binary,
    }


def _sampling_run_id(
    *,
    spec_json: str,
    command: Sequence[str],
    env: Mapping[str, str],
    binary: JsonObject,
) -> str:
    run_identity = {
        "spec": json.loads(spec_json),
        "sampling_params": _sampling_identity_parameters(command, env),
        "binary": binary["hash"],
    }
    return canonical_json_digest(run_identity)[:SAMPLING_ID_LENGTH]


def _sampling_identity_parameters(
    command: Sequence[str],
    env: Mapping[str, str],
) -> JsonObject:
    selected_env = {
        key: env[key]
        for key in sorted(SAMPLING_ID_ENV_KEYS)
        if key in env
    }
    return {
        "command": list(command),
        "env": selected_env,
    }


def _sampling_parameters(
    command: Sequence[str],
    env: Mapping[str, str],
    output_path: Path,
) -> JsonObject:
    selected_env = {
        key: env[key]
        for key in sorted(SAMPLING_PARAMETER_ENV_KEYS)
        if key in env
    }
    return {
        "command": list(command),
        "env": selected_env,
        "output_path": str(output_path),
    }


def _can_reuse_sampling(
    output_path: Path,
    metadata_path: Path,
    expected_metadata: JsonObject,
    *,
    spec_path: Path,
    log_cache_miss: bool,
) -> bool:
    reusable, reasons = _sampling_reuse_check(
        output_path,
        metadata_path,
        expected_metadata,
        spec_path,
    )
    if reusable:
        return True
    if log_cache_miss:
        _log_sampling_cache_miss(output_path, reasons)
    return False


def _sampling_reuse_check(
    output_path: Path,
    metadata_path: Path,
    expected_metadata: JsonObject,
    spec_path: Path,
) -> tuple[bool, list[str]]:
    if not output_path.exists() or output_path.stat().st_size == 0:
        return False, [f"sampling output missing or empty: {output_path}"]
    if not metadata_path.exists():
        return False, [f"sampling metadata missing: {metadata_path}"]

    try:
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    except OSError as error:
        return False, [f"sampling metadata unreadable: {metadata_path}: {error}"]
    except json.JSONDecodeError as error:
        return False, [f"sampling metadata invalid JSON: {metadata_path}: {error}"]

    if metadata.get("version") != SAMPLING_METADATA_VERSION:
        return False, [
            "sampling metadata version changed: "
            f"{metadata.get('version')} -> {SAMPLING_METADATA_VERSION}"
        ]

    stored_hashes = metadata.get("hashes")
    expected_hashes = expected_metadata["hashes"]
    if not isinstance(stored_hashes, Mapping):
        return False, [f"sampling metadata missing hashes: {metadata_path}"]

    reasons: list[str] = []
    for key in sorted(set(stored_hashes) | set(expected_hashes)):
        if stored_hashes.get(key) == expected_hashes.get(key):
            continue
        reasons.extend(
            _sampling_hash_mismatch_reasons(
                key,
                metadata,
                expected_metadata,
                spec_path,
            )
        )

    return not reasons, reasons


def _sampling_hash_mismatch_reasons(
    key: str,
    metadata: Mapping[str, Any],
    expected_metadata: Mapping[str, Any],
    spec_path: Path,
) -> list[str]:
    if key == "spec":
        return [f"spec file changed: {spec_path}"]
    if key == "sampling_params":
        return _sampling_param_mismatch_reasons(
            metadata.get("sampling_params"),
            expected_metadata.get("sampling_params"),
        )
    if key == "binary":
        return _binary_mismatch_reasons(
            metadata.get("binary"),
            expected_metadata.get("binary"),
        )
    return [f"sampling metadata hash changed: {key}"]


def _sampling_param_mismatch_reasons(
    previous: Any,
    current: Any,
) -> list[str]:
    if not isinstance(previous, Mapping) or not isinstance(current, Mapping):
        return ["sampling parameters changed"]

    reasons: list[str] = []
    for key in sorted(set(previous) | set(current)):
        previous_value = previous.get(key)
        current_value = current.get(key)
        if previous_value == current_value:
            continue
        if (
            key == "env"
            and isinstance(previous_value, Mapping)
            and isinstance(current_value, Mapping)
        ):
            reasons.extend(_env_mismatch_reasons(previous_value, current_value))
        else:
            reasons.append(
                f"sampling parameter changed: {key}: "
                f"{previous_value!r} -> {current_value!r}"
            )
    return reasons or ["sampling parameters changed"]


def _env_mismatch_reasons(
    previous: Mapping[str, Any],
    current: Mapping[str, Any],
) -> list[str]:
    reasons = []
    for key in sorted(set(previous) | set(current)):
        if previous.get(key) != current.get(key):
            reasons.append(
                f"sampling env changed: {key}: "
                f"{previous.get(key)!r} -> {current.get(key)!r}"
            )
    return reasons


def _binary_mismatch_reasons(previous: Any, current: Any) -> list[str]:
    if not isinstance(previous, Mapping) or not isinstance(current, Mapping):
        return ["binary changed"]

    previous_path = previous.get("path")
    current_path = current.get("path")
    if previous.get("kind") == "compiled_binary" or current.get("kind") == "compiled_binary":
        if previous_path == current_path and current_path is not None:
            return [f"compiled binary file changed: {current_path}"]
        return [
            f"compiled binary file changed: {previous_path!r} -> {current_path!r}"
        ]

    reasons = _binary_file_mismatch_reasons(previous, current)
    if reasons:
        return reasons

    return ["binary fingerprint changed"]


def _binary_file_mismatch_reasons(
    previous: Mapping[str, Any],
    current: Mapping[str, Any],
) -> list[str]:
    previous_files = _binary_files_by_path(previous)
    current_files = _binary_files_by_path(current)
    reasons: list[str] = []
    for path in sorted(set(previous_files) | set(current_files)):
        if path not in previous_files:
            reasons.append(f"binary input file added: {path}")
        elif path not in current_files:
            reasons.append(f"binary input file removed: {path}")
        elif previous_files[path] != current_files[path]:
            reasons.append(f"binary input file changed: {path}")
    return reasons


def _binary_files_by_path(binary: Mapping[str, Any]) -> dict[str, str | None]:
    files = binary.get("files")
    if not isinstance(files, Sequence) or isinstance(files, str | bytes | bytearray):
        return {}

    by_path: dict[str, str | None] = {}
    for item in files:
        if isinstance(item, Mapping) and isinstance(item.get("path"), str):
            by_path[item["path"]] = item.get("sha256")
    return by_path


def _log_sampling_cache_miss(output_path: Path, reasons: Sequence[str]) -> None:
    print(
        f"Sampling directory exists but cannot reuse {output_path}; rerunning sampling.",
        file=sys.stderr,
    )
    for reason in reasons:
        print(f"  - {reason}", file=sys.stderr)


def _directory_has_files(path: Path) -> bool:
    if not path.is_dir():
        return False
    return any(path.iterdir())


def _write_sampling_metadata(metadata_path: Path, metadata: JsonObject) -> None:
    metadata_path.parent.mkdir(parents=True, exist_ok=True)
    metadata_path.write_text(
        f"{json.dumps(metadata, indent=2, sort_keys=True)}\n",
        encoding="utf-8",
    )


def _binary_fingerprint(command: Sequence[str]) -> JsonObject:
    command_list = [str(part) for part in command]
    files = []
    for part in command_list:
        path = _command_file_path(part)
        if path is not None:
            files.append({"path": str(path), "sha256": file_sha256(path)})

    command_fingerprint = {
        "kind": "command",
        "command": command_list,
        "files": files,
    }
    return {
        **command_fingerprint,
        "hash": canonical_json_digest(command_fingerprint),
    }


def _command_file_path(value: str) -> Path | None:
    path = Path(value)
    candidates = [path] if path.is_absolute() else [_repo_root() / path]
    for candidate in candidates:
        if candidate.is_file():
            return candidate.resolve()
    return None


def _repo_relative_path(path: str | Path) -> Path:
    resolved = Path(path)
    if resolved.is_absolute():
        return resolved
    return _repo_root() / resolved


def _dotenv_values(path: Path) -> dict[str, str]:
    if not path.exists():
        return {}

    values: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue

        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not key:
            continue
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        values[key] = value
    return values


def _validate_sampling_name(name: str, field_name: str) -> None:
    if (
        not name
        or "/" in name
        or "\\" in name
        or Path(name).is_absolute()
        or Path(name).name != name
        or name in {".", ".."}
    ):
        raise ValueError(f"{field_name} must be a single directory name")
