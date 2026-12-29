from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import shlex
import subprocess
from typing import Any

from monte.market_data.colo import colo_root, require_colo
from monte.market_data.venue_names import canonical_instrument_id, persisted_venue
from monte._config import optional_str as _optional_str
from monte._hashing import canonical_json_digest
from monte._subprocess import DEFAULT_SERVICE_USER, as_service_user, validate_service_user

JsonObject = dict[str, Any]
NS_PER_SECOND = 1_000_000_000
NS_PER_DAY = 86_400 * NS_PER_SECOND
DEFAULT_CHANNEL = "default"
DEFAULT_SIGNAL_SAMPLING_COMMAND = (
    "cargo run --release -q -p monte-signal-sampling --bin signal_sampling --"
)
UTC = timezone.utc
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
RFC3339_RE = re.compile(
    r"^(?P<head>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})"
    r"(?:\.(?P<fraction>\d{1,9}))?"
    r"(?P<tz>[+-]\d{2}:\d{2})$"
)


@dataclass(frozen=True)
class PartitionKey:
    exchange: str
    instrument: str
    channel: str
    date: str

    def to_dict(self) -> JsonObject:
        return {
            "exchange": self.exchange,
            "instrument": self.instrument,
            "channel": self.channel,
            "date": self.date,
        }


@dataclass(frozen=True)
class HistoricalServer:
    name: str
    host: str | None = None
    user: str | None = None
    service_user: str = DEFAULT_SERVICE_USER
    repo_path: str | None = None
    market_data_root: str | None = None
    output_root: str | None = None
    signal_sampling_command: str | None = None
    cached_partitions: frozenset[PartitionKey] = field(default_factory=frozenset)

    def __post_init__(self) -> None:
        validate_service_user(self.service_user)

    @property
    def ssh_target(self) -> str | None:
        if self.host is None:
            return None
        if self.user:
            return f"{self.user}@{self.host}"
        return self.host

    def has_partition(self, key: PartitionKey) -> bool:
        return key in self.cached_partitions


@dataclass(frozen=True)
class DispatchConfig:
    """Servers that replay one colo's recordings.

    The config file's ``catalog_root`` and each server's ``market_data_root``
    are bases; ``colo`` picks the trees under them.
    """

    colo: str
    servers: tuple[HistoricalServer, ...]
    catalog_root: Path | None = None
    default_channel: str = DEFAULT_CHANNEL
    signal_sampling_command: str = DEFAULT_SIGNAL_SAMPLING_COMMAND
    ssh_args: tuple[str, ...] = ()

    @classmethod
    def from_file(cls, path: str | Path) -> "DispatchConfig":
        with Path(path).open(encoding="utf-8") as handle:
            return cls.from_dict(json.load(handle), base_dir=Path(path).resolve().parent)

    @classmethod
    def from_dict(cls, data: JsonObject, *, base_dir: Path | None = None) -> "DispatchConfig":
        if not isinstance(data, dict):
            raise ValueError("dispatch config must be a JSON object")

        base_dir = base_dir or Path.cwd()
        colo = require_colo(data.get("colo"))
        catalog_root = _optional_path(data.get("catalog_root"), base_dir=base_dir)
        servers = data.get("servers")
        if not isinstance(servers, list) or not servers:
            raise ValueError("dispatch config requires a non-empty servers list")

        return cls(
            colo=colo,
            servers=tuple(
                _server_from_dict(item, base_dir=base_dir, colo=colo) for item in servers
            ),
            catalog_root=colo_root(catalog_root, colo) if catalog_root is not None else None,
            default_channel=str(data.get("default_channel", DEFAULT_CHANNEL)),
            signal_sampling_command=str(
                data.get("signal_sampling_command", DEFAULT_SIGNAL_SAMPLING_COMMAND)
            ),
            ssh_args=tuple(str(arg) for arg in data.get("ssh_args", [])),
        )


@dataclass(frozen=True)
class DispatchShard:
    partition: PartitionKey
    server: HistoricalServer
    cached_on_server: bool
    start_ns: int
    end_ns: int
    init_ns: int
    output_path: str
    argv: tuple[str, ...]
    stdin_spec: JsonObject

    def to_dict(self, *, include_spec: bool = False) -> JsonObject:
        payload: JsonObject = {
            "partition": self.partition.to_dict(),
            "server": self.server.name,
            "cached_on_server": self.cached_on_server,
            "start_ns": self.start_ns,
            "end_ns": self.end_ns,
            "init_ns": self.init_ns,
            "output_path": self.output_path,
            "argv": list(self.argv),
        }
        if include_spec:
            payload["stdin_spec"] = self.stdin_spec
        return payload


@dataclass(frozen=True)
class DispatchPlan:
    kind: str
    job_id: str
    shards: tuple[DispatchShard, ...]

    def to_dict(self, *, include_specs: bool = False) -> JsonObject:
        return {
            "kind": self.kind,
            "job_id": self.job_id,
            "shards": [
                shard.to_dict(include_spec=include_specs) for shard in self.shards
            ],
        }


def build_signal_sampling_plan(
    *,
    config: DispatchConfig,
    spec: JsonObject,
    instrument: str | None = None,
    channel: str | None = None,
    start: str | int | None = None,
    end: str | int | None = None,
    output_root: str | None = None,
    init_lookback_seconds: int = 0,
    allow_missing_manifests: bool = False,
    job_id: str | None = None,
) -> DispatchPlan:
    instrument = instrument or _instrument_from_spec(spec)
    exchange, market_instrument = split_instrument(instrument)
    channel = channel or config.default_channel
    start_ns = parse_timestamp_ns(start if start is not None else spec.get("start_ts"))
    end_ns = parse_timestamp_ns(end if end is not None else spec.get("end_ts"))
    if start_ns >= end_ns:
        raise ValueError("start must be before end")

    if init_lookback_seconds < 0:
        raise ValueError("init_lookback_seconds must be non-negative")
    original_init_ns = (
        parse_timestamp_ns(spec["init_ts"]) if spec.get("init_ts") is not None else None
    )
    lookback_ns = init_lookback_seconds * NS_PER_SECOND
    job_id = job_id or _default_job_id(
        "signal-sampling",
        instrument,
        start_ns,
        end_ns,
        {
            "spec": spec,
            "init_lookback_seconds": init_lookback_seconds,
            "colo": config.colo,
        },
    )

    day_ranges = split_by_utc_day(start_ns, end_ns)
    # It fires once, at the end of the job, but each day would fire it.
    if len(day_ranges) > 1 and any(
        isinstance(sampler, dict) and sampler.get("type") == "EndSampler"
        for sampler in spec.get("samplers") or ()
    ):
        raise ValueError(
            "a job split by UTC day does not support EndSampler; "
            "dispatch one day, or sample the range in one run"
        )

    counts_by_server = {server.name: 0 for server in config.servers}
    shards: list[DispatchShard] = []
    for shard_start, shard_end in day_ranges:
        key = PartitionKey(
            exchange=exchange,
            instrument=market_instrument,
            channel=channel,
            date=utc_date(shard_start),
        )
        if not allow_missing_manifests and not partition_manifest_exists(
            config.catalog_root, key
        ):
            raise FileNotFoundError(
                "missing catalog manifest for "
                f"{key.exchange}.{key.instrument}/{key.channel}/{key.date}"
            )

        server = choose_server(config.servers, key, counts_by_server)
        counts_by_server[server.name] += 1
        init_ns = shard_init_ns(
            original_init_ns=original_init_ns,
            overall_start_ns=start_ns,
            shard_start_ns=shard_start,
            lookback_ns=lookback_ns,
        )
        shard_spec = _shard_signal_sampling_spec(spec, init_ns, shard_start, shard_end)
        output_path = _shard_output_path(
            server=server,
            output_root=output_root,
            job_id=job_id,
            key=key,
            start_ns=shard_start,
            end_ns=shard_end,
        )
        argv = _signal_sampling_argv(config=config, server=server, output_path=output_path)
        shards.append(
            DispatchShard(
                partition=key,
                server=server,
                cached_on_server=server.has_partition(key),
                start_ns=shard_start,
                end_ns=shard_end,
                init_ns=init_ns,
                output_path=output_path,
                argv=tuple(argv),
                stdin_spec=shard_spec,
            )
        )

    return DispatchPlan(kind="signal_sampling", job_id=job_id, shards=tuple(shards))


_CARGO_BUILD_OR_RUN_RE = re.compile(
    r"""(?:^|[\s;&|('"\\/])cargo(?:\s+(?:\+\S+|--[a-zA-Z0-9-]+(?:=\S+)?|-[a-zA-Z0-9]+))*\s+(?:run|build)(?:[\s'"|;&)]|$)"""
)


def validate_max_workers(max_workers: int) -> int:
    if isinstance(max_workers, bool) or not isinstance(max_workers, int) or max_workers < 1:
        raise ValueError("max_workers must be an integer >= 1")
    return max_workers


def command_uses_cargo_run(command: str) -> bool:
    return bool(_CARGO_BUILD_OR_RUN_RE.search(command))


def _uses_cargo_run(argv: tuple[str, ...]) -> bool:
    return command_uses_cargo_run(" ".join(argv))


def _execute_shard(shard: DispatchShard) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        list(shard.argv),
        input=json.dumps(shard.stdin_spec, separators=(",", ":")),
        text=True,
        capture_output=True,
        check=True,
    )


def execute_plan(
    plan: DispatchPlan,
    *,
    max_workers: int = 1,
) -> list[subprocess.CompletedProcess[str]]:
    validate_max_workers(max_workers)
    if max_workers == 1 or len(plan.shards) <= 1:
        return [_execute_shard(shard) for shard in plan.shards]
    shards_per_target: dict[tuple[str | None, str | None], list[DispatchShard]] = {}
    for shard in plan.shards:
        target_key = (shard.server.host, shard.server.repo_path)
        shards_per_target.setdefault(target_key, []).append(shard)
    for (host, repo_path), target_shards in shards_per_target.items():
        if len(target_shards) > 1 and any(_uses_cargo_run(s.argv) for s in target_shards):
            server_names = ", ".join(sorted({s.server.name for s in target_shards}))
            target_desc = f"{host or 'local'}:{repo_path or '.'}"
            raise ValueError(
                f"max_workers > 1 requires a prebuilt signal_sampling binary on "
                f"{target_desc} (servers: {server_names}; got `cargo run`/`cargo build`, "
                f"which contends on Cargo's target/ lock; set signal_sampling_command "
                f"to e.g. target/release/signal_sampling)"
            )
    worker_count = min(max_workers, len(plan.shards))
    pool = ThreadPoolExecutor(max_workers=worker_count)
    try:
        futures = [pool.submit(_execute_shard, shard) for shard in plan.shards]
        for future in as_completed(futures):
            future.result()
    except BaseException:
        pool.shutdown(wait=True, cancel_futures=True)
        raise
    else:
        pool.shutdown(wait=True)
    return [future.result() for future in futures]


def split_instrument(instrument: str) -> tuple[str, str]:
    if "." not in instrument:
        raise ValueError(f"instrument must include an exchange prefix: {instrument}")
    exchange, market_instrument = instrument.split(".", 1)
    if not exchange or not market_instrument:
        raise ValueError(f"invalid instrument: {instrument}")
    # Paths, catalogs, and the segment index keep a renamed venue's old name.
    return persisted_venue(exchange.upper()), market_instrument


def parse_timestamp_ns(value: str | int | float | None) -> int:
    if value is None:
        raise ValueError("timestamp is required")
    if isinstance(value, bool):
        raise ValueError("timestamp must not be boolean")
    if isinstance(value, int):
        if value < 0:
            raise ValueError("timestamp must be non-negative")
        return value
    if isinstance(value, float):
        if not value.is_integer():
            raise ValueError("numeric timestamps must be integer nanoseconds")
        return parse_timestamp_ns(int(value))

    text = str(value).strip()
    if text.isdigit():
        return int(text)
    if text.endswith(" GMT"):
        text = f"{text[:-4]}Z"
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        text = f"{text}T00:00:00+00:00"
    extra_ns = 0
    match = RFC3339_RE.fullmatch(text)
    if match:
        fraction = match.group("fraction") or ""
        microsecond = int(fraction[:6].ljust(6, "0")) if fraction else 0
        extra_ns = int(fraction[6:].ljust(3, "0")) if len(fraction) > 6 else 0
        text = f"{match.group('head')}.{microsecond:06d}{match.group('tz')}"

    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ValueError(f"timestamp must include timezone: {value}")
    parsed = parsed.astimezone(UTC)
    delta = parsed - EPOCH
    timestamp_ns = (
        delta.days * NS_PER_DAY
        + delta.seconds * NS_PER_SECOND
        + delta.microseconds * 1_000
        + extra_ns
    )
    if timestamp_ns < 0:
        raise ValueError("timestamp must be non-negative")
    return timestamp_ns


def format_timestamp_ns(timestamp_ns: int) -> str:
    """RFC 3339 UTC text with nanoseconds, e.g. `2026-06-01T00:00:00.000000001Z`."""
    seconds, nanoseconds = divmod(timestamp_ns, NS_PER_SECOND)
    timestamp = datetime.fromtimestamp(seconds, tz=UTC)
    return f"{timestamp:%Y-%m-%dT%H:%M:%S}.{nanoseconds:09d}Z"


def split_by_utc_day(start_ns: int, end_ns: int) -> list[tuple[int, int]]:
    if start_ns >= end_ns:
        raise ValueError("start_ns must be before end_ns")
    shards: list[tuple[int, int]] = []
    current = start_ns
    while current < end_ns:
        next_midnight = _next_utc_midnight_ns(current)
        shard_end = min(end_ns, next_midnight)
        shards.append((current, shard_end))
        current = shard_end
    return shards


def utc_date(timestamp_ns: int) -> str:
    return datetime.fromtimestamp(timestamp_ns // NS_PER_SECOND, UTC).date().isoformat()


def partition_manifest_exists(catalog_root: Path | None, key: PartitionKey) -> bool:
    if catalog_root is None:
        return True
    return any(path.exists() for path in _manifest_candidates(catalog_root, key))


def choose_server(
    servers: tuple[HistoricalServer, ...],
    key: PartitionKey,
    counts_by_server: dict[str, int],
) -> HistoricalServer:
    if not servers:
        raise ValueError("at least one historical server is required")
    return min(
        servers,
        key=lambda server: (
            0 if server.has_partition(key) else 1,
            counts_by_server.get(server.name, 0),
            server.name,
        ),
    )


def shard_init_ns(
    *,
    original_init_ns: int | None,
    overall_start_ns: int,
    shard_start_ns: int,
    lookback_ns: int,
) -> int:
    if shard_start_ns == overall_start_ns and original_init_ns is not None:
        return original_init_ns
    lower_bound = max(0, shard_start_ns - lookback_ns)
    if original_init_ns is None:
        return lower_bound
    return max(original_init_ns, lower_bound)


def main(argv: list[str] | None = None) -> int:
    parser = _arg_parser()
    args = parser.parse_args(argv)
    if args.command == "signal-sampling":
        return _main_signal_sampling(args)
    parser.error("a command is required")
    return 2


def _main_signal_sampling(args: argparse.Namespace) -> int:
    config = DispatchConfig.from_file(args.config)
    with Path(args.spec).open(encoding="utf-8") as handle:
        spec = json.load(handle)
    plan = build_signal_sampling_plan(
        config=config,
        spec=spec,
        instrument=args.instrument,
        channel=args.channel,
        start=args.start,
        end=args.end,
        output_root=args.output_root,
        init_lookback_seconds=args.init_lookback_seconds,
        allow_missing_manifests=args.allow_missing_manifests,
        job_id=args.job_id,
    )

    if args.execute:
        results = execute_plan(plan, max_workers=args.max_workers)
        print(
            json.dumps(
                {
                    "kind": plan.kind,
                    "job_id": plan.job_id,
                    "completed_shards": len(results),
                },
                indent=2,
            )
        )
        return 0

    print(json.dumps(plan.to_dict(include_specs=args.include_specs), indent=2))
    return 0


def _positive_int(raw: str) -> int:
    try:
        value = int(raw)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"must be an integer >= 1, got {raw!r}") from error
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be >= 1, got {value}")
    return value


def _arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="historical-dispatch",
        description="Dispatch historical market-data jobs to historical servers.",
    )
    subparsers = parser.add_subparsers(dest="command")
    signal_sampling = subparsers.add_parser(
        "signal-sampling",
        help="split and dispatch a signal sampling job over historical market data",
    )
    signal_sampling.add_argument("--config", required=True, help="dispatch config JSON")
    signal_sampling.add_argument("--spec", required=True, help="signal sampling spec JSON")
    signal_sampling.add_argument("--instrument", help="instrument to dispatch")
    signal_sampling.add_argument("--channel", help="feed channel, default from config")
    signal_sampling.add_argument("--start", help="job start timestamp")
    signal_sampling.add_argument("--end", help="job end timestamp")
    signal_sampling.add_argument("--output-root", help="remote/local root for shard CSVs")
    signal_sampling.add_argument("--job-id", help="stable job id used in output paths")
    signal_sampling.add_argument(
        "--init-lookback-seconds",
        type=int,
        default=0,
        help="per-shard initialization lookback after the first shard",
    )
    signal_sampling.add_argument(
        "--allow-missing-manifests",
        action="store_true",
        help="plan jobs even when catalog manifests are missing",
    )
    signal_sampling.add_argument(
        "--include-specs",
        action="store_true",
        help="include generated per-shard specs in dry-run JSON",
    )
    signal_sampling.add_argument(
        "--execute",
        action="store_true",
        help="execute the plan; default is dry-run JSON output",
    )
    signal_sampling.add_argument(
        "--max-workers",
        type=_positive_int,
        default=1,
        help=(
            "maximum number of shards to execute concurrently (default: 1; "
            "values > 1 require a prebuilt signal_sampling_command when multiple "
            "shards share a host/repo)"
        ),
    )
    return parser


def _server_from_dict(data: JsonObject, *, base_dir: Path, colo: str) -> HistoricalServer:
    if not isinstance(data, dict):
        raise ValueError("server entries must be JSON objects")
    name = data.get("name")
    if not isinstance(name, str) or not name:
        raise ValueError("server.name is required")
    cached = frozenset(
        _partition_from_value(value)
        for value in data.get("cached_partitions", [])
    )
    raw_service_user = data.get("service_user")
    service_user = (
        DEFAULT_SERVICE_USER if raw_service_user is None else str(raw_service_user)
    )
    return HistoricalServer(
        name=name,
        host=_optional_str(data.get("host")),
        user=_optional_str(data.get("user")),
        service_user=service_user,
        repo_path=_optional_str(data.get("repo_path")),
        market_data_root=_colo_tree(_optional_str(data.get("market_data_root")), colo),
        output_root=_optional_str(data.get("output_root")),
        signal_sampling_command=_optional_str(data.get("signal_sampling_command")),
        cached_partitions=cached,
    )


def _colo_tree(base: str | None, colo: str) -> str | None:
    return str(colo_root(base, colo)) if base is not None else None


def _optional_path(value: Any, *, base_dir: Path) -> Path | None:
    if value is None:
        return None
    path = Path(str(value))
    if not path.is_absolute():
        path = base_dir / path
    return path


def _partition_from_value(value: Any) -> PartitionKey:
    if isinstance(value, str):
        parts = value.split("/")
        if len(parts) == 2:
            instrument, date = parts
            channel = DEFAULT_CHANNEL
        elif len(parts) == 3:
            instrument, channel, date = parts
        else:
            raise ValueError(
                "cached partition strings must be INSTR/DATE or INSTR/CHANNEL/DATE"
            )
        exchange, market_instrument = split_instrument(instrument)
        return PartitionKey(exchange, market_instrument, channel, date)

    if not isinstance(value, dict):
        raise ValueError("cached partition entries must be strings or objects")
    exchange = value.get("exchange")
    instrument = value.get("instrument")
    if not isinstance(instrument, str):
        raise ValueError("cached partition instrument is required")
    if isinstance(exchange, str):
        venue = persisted_venue(exchange.upper())
        # A full ID starts with its venue and a dot; a symbol can hold a dot of
        # its own (HYPERLIQUID's XYZ.ANTUSDCP), so a dot alone proves nothing.
        if instrument.upper().startswith(exchange.upper() + "."):
            parsed_exchange, market_instrument = split_instrument(instrument)
            if parsed_exchange != venue:
                raise ValueError("cached partition exchange conflicts with instrument")
        else:
            market_instrument = instrument
            parsed_exchange = venue
    else:
        parsed_exchange, market_instrument = split_instrument(instrument)
    return PartitionKey(
        exchange=parsed_exchange,
        instrument=market_instrument,
        channel=str(value.get("channel", DEFAULT_CHANNEL)),
        date=str(value["date"]),
    )


def _instrument_from_spec(spec: JsonObject) -> str:
    feeds = spec.get("feeds")
    if isinstance(feeds, list) and len(feeds) == 1:
        feed = feeds[0]
        if isinstance(feed, dict) and isinstance(feed.get("instrument"), str):
            return feed["instrument"]
    raise ValueError(
        "instrument is required when the spec does not contain exactly one feed"
    )


def _next_utc_midnight_ns(timestamp_ns: int) -> int:
    return (timestamp_ns // NS_PER_DAY + 1) * NS_PER_DAY


def _manifest_candidates(root: Path, key: PartitionKey) -> list[Path]:
    positional_partition = Path(
        key.exchange,
        key.instrument,
        key.channel,
        key.date,
    )
    legacy_partition = Path(
        f"exchange={key.exchange}",
        f"instrument={key.instrument}",
        f"channel={key.channel}",
        f"date={key.date}",
    )
    return [
        root / positional_partition / "manifest.json",
        root / positional_partition / "_manifest.json",
        root / "market-data" / "v1" / positional_partition / "manifest.json",
        root / "market-data" / "v1" / positional_partition / "_manifest.json",
        root / legacy_partition / "manifest.json",
        root / legacy_partition / "_manifest.json",
        root / "market-data" / "v1" / legacy_partition / "manifest.json",
        root / "market-data" / "v1" / legacy_partition / "_manifest.json",
    ]


def _shard_signal_sampling_spec(
    spec: JsonObject,
    init_ns: int,
    start_ns: int,
    end_ns: int,
) -> JsonObject:
    shard_spec = json.loads(json.dumps(spec))
    shard_spec["init_ts"] = init_ns
    shard_spec["start_ts"] = start_ns
    shard_spec["end_ts"] = end_ns
    return shard_spec


def _shard_output_path(
    *,
    server: HistoricalServer,
    output_root: str | None,
    job_id: str,
    key: PartitionKey,
    start_ns: int,
    end_ns: int,
) -> str:
    root = output_root or server.output_root
    if root is None:
        root = (
            f"{server.repo_path.rstrip('/')}/historical-dispatch-output"
            if server.repo_path
            else "historical-dispatch-output"
        )
    # Outputs use the current venue name; only archive paths keep the old one.
    instrument_id = canonical_instrument_id(f"{key.exchange}.{key.instrument}")
    filename = f"{instrument_id}.{key.channel}.{key.date}.{start_ns}_{end_ns}.csv"
    return f"{root.rstrip('/')}/{job_id}/{filename}"


def _signal_sampling_argv(
    *,
    config: DispatchConfig,
    server: HistoricalServer,
    output_path: str,
) -> list[str]:
    command = server.signal_sampling_command or config.signal_sampling_command
    market_data_root = server.market_data_root
    if market_data_root is None:
        raise ValueError(f"server {server.name} must set market_data_root")

    inner_parts: list[str] = []
    if server.repo_path:
        inner_parts.append(f"cd {shlex.quote(server.repo_path)}")
    run_parts = [command]
    run_parts.extend(["--market-data-root", shlex.quote(market_data_root)])
    run_parts.extend(["--output-path", shlex.quote(output_path)])
    inner_parts.append(" ".join(run_parts))
    inner = " && ".join(inner_parts)

    target = server.ssh_target
    if target is None:
        return ["/bin/sh", "-lc", inner]
    remote_inner = f'export PATH="$HOME/.cargo/bin:$PATH" && {inner}'
    return [
        "ssh",
        *config.ssh_args,
        target,
        as_service_user(remote_inner, user=server.service_user),
    ]


def _default_job_id(
    kind: str, instrument: str, start_ns: int, end_ns: int, inputs: JsonObject
) -> str:
    """Name the job's output folder, which a job with the same name overwrites."""
    safe_instrument = re.sub(r"[^A-Za-z0-9_.-]+", "_", instrument).lower()
    digest = canonical_json_digest(inputs, 15)
    return f"{kind}-{safe_instrument}-{start_ns}-{end_ns}-{digest}"


if __name__ == "__main__":
    raise SystemExit(main())
