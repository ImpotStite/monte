from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
from dataclasses import dataclass, replace
from datetime import datetime, timezone
import itertools
import json
import os
import posixpath
from pathlib import Path
import secrets
import shutil
import shlex
import subprocess
import tarfile
import tempfile
import time
from typing import Any, Collection, Mapping, Sequence

from monte.signal_sampling import SignalSampling, SignalSamplingSpec
from monte.signal_sampling.npy_output import (
    concatenate_npy_shards,
    is_complete_npy_output,
    publish_npy_output,
)
from monte.signal_sampling.cloud_prefetch import (
    DEFAULT_CHANNEL,
    Runner,
    instruments_from_spec,
    partitions_for_range,
    prefetch_market_data,
)
from monte.market_data.colo import (
    DEFAULT_CATALOG_BASE,
    DEFAULT_MARKET_DATA_BASE,
    colo_root,
    require_colo,
)
from monte.market_data.funding import funding_instruments, prefetch_range
from monte.market_data.fallback import (
    allows_tardis_fallback,
    prefetch_tardis_gaps,
    validate_fallback_colos,
)
from monte.market_data.sync import (
    FetchPlan,
    ObjectStore,
)
from monte.simulation_research import SimulationResearch
from monte.signal_sampling.historical_dispatch import (
    command_uses_cargo_run,
    parse_timestamp_ns,
    validate_max_workers,
)
from monte.strategy import (
    SIMULATION_CSVS,
    SimulationBatchResult,
    SimulationOutput,
    SimulationResult,
    StrategySimulation,
    StrategySimulationBatch,
)
from monte.strategy.simulation import emit_simulation_warnings
from monte._hashing import canonical_json_digest
from monte._subprocess import (
    DEFAULT_SERVICE_USER,
    as_service_user,
    join_remote_commands_in_dir as _join_remote_commands_in_dir,
    run_labelled,
    scp_from_argv,
    scp_to_argv,
    ssh_argv,
    staged_remote_upload,
    validate_service_user,
)
from monte._config import optional_str as _optional_str, read_json as _read_json

JsonObject = dict[str, Any]


def _resolve_colo_roots(config: Any) -> None:
    """Default a frozen config's roots to its colo's trees under the default bases."""
    require_colo(config.colo)
    if config.market_data_root is None:
        object.__setattr__(
            config, "market_data_root", colo_root(DEFAULT_MARKET_DATA_BASE, config.colo)
        )
    if config.catalog_root is None:
        object.__setattr__(config, "catalog_root", colo_root(DEFAULT_CATALOG_BASE, config.colo))


@dataclass(frozen=True)
class HistoricalResearchConfig:
    """Where one colo's market data is read from and fetched to.

    ``colo`` is required, so a job always says which colo's recordings it
    replays. ``market_data_root`` and ``catalog_root`` are that colo's trees
    on this machine, by default ``/data/market_data/{colo}`` and
    ``/data/monte-catalog/{colo}``.
    """

    colo: str
    market_data_root: str | Path | None = None
    catalog_root: str | Path | None = None
    remote: str | None = None
    signal_sampling_binary_path: str | Path | Sequence[str | Path] | None = None
    rclone_bin: str = "rclone"
    fallback_colos: tuple[str, ...] = ()
    fallback_market_data_root: str | Path | None = None
    fallback_catalog_root: str | Path | None = None

    def __post_init__(self) -> None:
        _resolve_colo_roots(self)
        validated = validate_fallback_colos(self.colo, self.fallback_colos)
        object.__setattr__(self, "fallback_colos", validated)
        if "trds" in validated:
            if self.fallback_market_data_root is None:
                object.__setattr__(
                    self,
                    "fallback_market_data_root",
                    colo_root(DEFAULT_MARKET_DATA_BASE, "trds"),
                )
            if self.fallback_catalog_root is None:
                object.__setattr__(
                    self,
                    "fallback_catalog_root",
                    colo_root(DEFAULT_CATALOG_BASE, "trds"),
                )

    @classmethod
    def from_file(cls, path: str | Path) -> "HistoricalResearchConfig":
        with Path(path).open(encoding="utf-8") as handle:
            return cls.from_dict(json.load(handle), base_dir=Path(path).resolve().parent)

    @classmethod
    def from_dict(
        cls,
        data: JsonObject,
        *,
        base_dir: Path | None = None,
    ) -> "HistoricalResearchConfig":
        """Read a config file, whose ``market_data_root`` and ``catalog_root``
        are bases: the colo's trees are under them."""
        if not isinstance(data, dict):
            raise ValueError("historical research config must be a JSON object")
        base_dir = base_dir or Path.cwd()
        for key in ("data_prefix", "catalog_prefix"):
            if key in data:
                raise ValueError(f"{key} is derived from colo; remove it")
        colo = require_colo(data.get("colo"))
        raw_fallbacks = data.get("fallback_colos")
        if raw_fallbacks is not None and not isinstance(raw_fallbacks, list):
            raise ValueError("fallback_colos must be a list of colo names")
        fallback_colos = validate_fallback_colos(colo, raw_fallbacks)
        md_base = _required_path(data, "market_data_root", base_dir=base_dir)
        cat_base = _required_path(data, "catalog_root", base_dir=base_dir)
        return cls(
            colo=colo,
            market_data_root=colo_root(md_base, colo),
            catalog_root=colo_root(cat_base, colo),
            remote=_optional_str(data.get("remote")),
            signal_sampling_binary_path=_optional_command(data.get("signal_sampling_binary_path")),
            rclone_bin=str(data.get("rclone_bin", "rclone")),
            fallback_colos=fallback_colos,
            fallback_market_data_root=(
                colo_root(md_base, "trds") if "trds" in fallback_colos else None
            ),
            fallback_catalog_root=(
                colo_root(cat_base, "trds") if "trds" in fallback_colos else None
            ),
        )

    @property
    def object_store(self) -> ObjectStore:
        if self.remote is None:
            raise ValueError("remote is required for object-store fetches")
        return ObjectStore.for_colo(self.remote, self.colo)

    @property
    def tardis_fallback_object_store(self) -> ObjectStore | None:
        if "trds" not in self.fallback_colos or self.remote is None:
            return None
        return ObjectStore.for_colo(self.remote, "trds")


class HistoricalResearchClient:
    """Notebook-friendly helper for fetching market data and running SignalSampling."""

    def __init__(self, config: HistoricalResearchConfig) -> None:
        self.config = config

    def partitions_for_range(
        self,
        instruments: Sequence[str],
        *,
        start: str | int,
        end: str | int,
        channel: str = DEFAULT_CHANNEL,
    ) -> list[str]:
        return partitions_for_range(instruments, start=start, end=end, channel=channel)

    def prefetch(
        self,
        instruments: Sequence[str],
        *,
        start: str | int,
        end: str | int,
        channel: str = DEFAULT_CHANNEL,
        execute: bool = True,
        refresh_manifest: bool = False,
        runner: Runner | None = None,
        segment_window_start: str | int | None = None,
        segment_window_end: str | int | None = None,
        require_end_coverage: bool = False,
        ignore_missing_manifest: bool = False,
    ) -> list[FetchPlan]:
        """Fetch the day partitions `start` to `end` touch. With a segment
        window, fetch only the segments that overlap it, not whole days."""
        fallback_store = self.config.tardis_fallback_object_store
        if fallback_store is not None:
            eligible = [
                inst
                for inst in instruments
                if allows_tardis_fallback(inst, target_colo=self.config.colo)
            ]
            non_eligible = [
                inst
                for inst in instruments
                if not allows_tardis_fallback(inst, target_colo=self.config.colo)
            ]
            plans: list[FetchPlan] = []
            if non_eligible:
                plans.extend(
                    prefetch_market_data(
                        instruments=non_eligible,
                        start=start,
                        end=end,
                        market_data_root=self.config.market_data_root,
                        catalog_root=self.config.catalog_root,
                        store=self.config.object_store,
                        channel=channel,
                        execute=execute,
                        refresh_manifest=refresh_manifest,
                        rclone_bin=self.config.rclone_bin,
                        runner=runner,
                        segment_window_start=segment_window_start,
                        segment_window_end=segment_window_end,
                        ignore_missing_manifest=ignore_missing_manifest,
                    )
                )
            if eligible:
                plans.extend(
                    prefetch_market_data(
                        instruments=eligible,
                        start=start,
                        end=end,
                        market_data_root=self.config.market_data_root,
                        catalog_root=self.config.catalog_root,
                        store=self.config.object_store,
                        channel=channel,
                        execute=execute,
                        refresh_manifest=refresh_manifest,
                        rclone_bin=self.config.rclone_bin,
                        runner=runner,
                        segment_window_start=segment_window_start,
                        segment_window_end=segment_window_end,
                        ignore_missing_manifest=True,
                    )
                )
        else:
            plans = prefetch_market_data(
                instruments=instruments,
                start=start,
                end=end,
                market_data_root=self.config.market_data_root,
                catalog_root=self.config.catalog_root,
                store=self.config.object_store,
                channel=channel,
                execute=execute,
                refresh_manifest=refresh_manifest,
                rclone_bin=self.config.rclone_bin,
                runner=runner,
                segment_window_start=segment_window_start,
                segment_window_end=segment_window_end,
                ignore_missing_manifest=ignore_missing_manifest,
            )
        if (
            fallback_store is not None
            and self.config.fallback_market_data_root is not None
            and self.config.fallback_catalog_root is not None
        ):
            win_start_ns = parse_timestamp_ns(
                segment_window_start if segment_window_start is not None else start
            )
            win_end_ns = parse_timestamp_ns(
                segment_window_end if segment_window_end is not None else end
            )
            fb_plans, missing_messages = prefetch_tardis_gaps(
                instruments=instruments,
                start_ns=win_start_ns,
                end_ns=win_end_ns,
                primary_colo=self.config.colo,
                primary_catalog_root=self.config.catalog_root,
                fallback_market_data_root=self.config.fallback_market_data_root,
                fallback_catalog_root=self.config.fallback_catalog_root,
                fallback_store=fallback_store,
                require_end_coverage=require_end_coverage,
                channel=channel,
                execute=execute,
                refresh_manifest=refresh_manifest,
                rclone_bin=self.config.rclone_bin,
                runner=runner,
            )
            plans.extend(fb_plans)
            if missing_messages:
                raise FileNotFoundError("\n\n".join(missing_messages))
        return plans

    def sample_signals(
        self,
        spec: SignalSamplingSpec | JsonObject,
        *,
        output_path: str | Path | None = None,
        fetch: bool = True,
        channel: str = DEFAULT_CHANNEL,
        refresh_manifest: bool = False,
        fetch_runner: Runner | None = None,
    ) -> subprocess.CompletedProcess[str]:
        payload = signal_sampling_spec_dict(spec)
        cli_output_path = output_path if output_path is not None else (spec._output_path if isinstance(spec, SignalSamplingSpec) else None)
        if output_path is not None:
            payload["output_path"] = str(output_path)
        if "output_path" not in payload:
            raise ValueError("signal_sampling requires output_path or a spec with output_path")
        instruments = instruments_from_spec(payload)
        start = payload.get("start_ts")
        end = payload.get("end_ts")
        if start is None or end is None:
            raise ValueError("signal sampling spec requires start_ts and end_ts")

        if fetch:
            self.prefetch(
                instruments,
                start=_sampling_prefetch_start(payload),
                end=end,
                channel=channel,
                execute=True,
                refresh_manifest=refresh_manifest,
                runner=fetch_runner,
            )

        resolved_out = Path(payload["output_path"])
        env: dict[str, str | Path] = {
            "MARKET_DATA_ROOT": self.config.market_data_root,
            "MARKET_DATA_COLO": self.config.colo,
        }
        if "MARKET_DATA_PROVENANCE_PATH" not in os.environ:
            env["MARKET_DATA_PROVENANCE_PATH"] = resolved_out.with_suffix(
                f"{resolved_out.suffix}.source_manifest.json"
            )
        if self.config.fallback_market_data_root is not None:
            env["MARKET_DATA_FALLBACK_ROOT"] = self.config.fallback_market_data_root

        return SignalSampling.run_json(
            json.dumps(payload, separators=(",", ":")),
            output_path=cli_output_path,
            binary_path=self.config.signal_sampling_binary_path,
            env=env,
        )


@dataclass(frozen=True)
class RemoteHistoricalResearchConfig:
    """A research host that fetches and replays one colo's market data.

    ``market_data_root`` and ``catalog_root`` are the colo's trees on that
    host, by default under ``/data/market_data`` and ``/data/monte-catalog``.
    """

    host: str
    colo: str
    user: str | None = None
    service_user: str = DEFAULT_SERVICE_USER
    ssh_port: int = 22
    ssh_args: tuple[str, ...] = ("-o", "BatchMode=yes")
    repo_path: str | Path = "/srv/monte"
    market_data_root: str | Path | None = None
    catalog_root: str | Path | None = None
    remote: str = "hetzner:your-bucket-name"
    remote_rclone_config_path: str | Path = "/etc/monte/rclone.conf"
    remote_output_root: str | Path = "/data/historical_outputs"
    signal_sampling_command: str = "target/release/signal_sampling"
    simulation_command: str = "target/release/strategy_simulation"
    python_bin: str = "python3"
    fallback_colos: tuple[str, ...] = ()
    fallback_market_data_root: str | Path | None = None
    fallback_catalog_root: str | Path | None = None

    def __post_init__(self) -> None:
        _resolve_colo_roots(self)
        validate_service_user(self.service_user)
        validated = validate_fallback_colos(self.colo, self.fallback_colos)
        object.__setattr__(self, "fallback_colos", validated)
        if "trds" in validated:
            if self.fallback_market_data_root is None:
                object.__setattr__(
                    self,
                    "fallback_market_data_root",
                    colo_root(DEFAULT_MARKET_DATA_BASE, "trds"),
                )
            if self.fallback_catalog_root is None:
                object.__setattr__(
                    self,
                    "fallback_catalog_root",
                    colo_root(DEFAULT_CATALOG_BASE, "trds"),
                )

    @classmethod
    def from_deployment_files(
        cls,
        host_config_path: str | Path,
        services_config_path: str | Path,
        *,
        colo: str,
        fallback_colos: Sequence[str] = (),
    ) -> "RemoteHistoricalResearchConfig":
        """The host in ``host_config_path``, replaying ``colo``'s recordings
        under the services config's market data and catalog roots."""
        host_config = _read_json(Path(host_config_path))
        services_config = _read_json(Path(services_config_path))
        raw_service_user = services_config.get("user")
        service_user = (
            DEFAULT_SERVICE_USER
            if raw_service_user is None
            else str(raw_service_user)
        )
        validated_fallbacks = validate_fallback_colos(colo, fallback_colos)
        md_base = services_config.get("market_data_root", DEFAULT_MARKET_DATA_BASE)
        cat_base = services_config.get("catalog_root", DEFAULT_CATALOG_BASE)
        return cls(
            host=str(host_config["host"]),
            colo=colo,
            user=_optional_str(host_config.get("ssh_user")),
            service_user=service_user,
            ssh_port=int(host_config.get("ssh_port", 22)),
            ssh_args=tuple(
                str(arg)
                for arg in host_config.get("ssh_args", ["-o", "BatchMode=yes"])
            ),
            repo_path=str(
                host_config.get("repo_path")
                or services_config.get("repo_path", "/srv/monte")
            ),
            market_data_root=colo_root(md_base, colo),
            catalog_root=colo_root(cat_base, colo),
            remote=str(services_config.get("rclone_remote", "hetzner:your-bucket-name")),
            remote_rclone_config_path=str(
                host_config.get("remote_rclone_config_path", "/etc/monte/rclone.conf")
            ),
            fallback_colos=validated_fallbacks,
            fallback_market_data_root=(
                colo_root(md_base, "trds") if "trds" in validated_fallbacks else None
            ),
            fallback_catalog_root=(
                colo_root(cat_base, "trds") if "trds" in validated_fallbacks else None
            ),
        )

    @property
    def ssh_target(self) -> str:
        if self.user:
            return f"{self.user}@{self.host}"
        return self.host


class RemoteHistoricalResearchClient:
    """Run historical jobs on a remote host and copy the outputs back locally."""

    def __init__(self, config: RemoteHistoricalResearchConfig) -> None:
        self.config = config

    def sample_signals(
        self,
        spec: SignalSamplingSpec | JsonObject,
        *,
        output_path: str | Path | None = None,
        channel: str = DEFAULT_CHANNEL,
        prefetch: bool = True,
        refresh_manifest: bool = True,
        runner: Runner | None = None,
    ) -> subprocess.CompletedProcess[str]:
        runner = runner or _run_checked
        payload = signal_sampling_spec_dict(spec)
        npy = payload.get("output_format") == "npy"
        local_output_path = _local_output_path(spec, payload, output_path)
        local_output_path.parent.mkdir(parents=True, exist_ok=True)

        instruments = instruments_from_spec(payload)
        start = payload.get("start_ts")
        end = payload.get("end_ts")
        if start is None or end is None:
            raise ValueError("remote sampling spec requires start_ts and end_ts")

        # Give this run a private folder through the end of the transfer, so an
        # overlapping run can neither replace its output nor delete it.
        job_id = _remote_sampling_job_id(payload)
        remote_dir = _posix_join(str(self.config.remote_output_root), job_id)
        remote_spec_path = _posix_join(remote_dir, "spec.json")
        remote_output_path = _posix_join(remote_dir, "samples" if npy else "samples.csv")
        payload["output_path"] = remote_output_path

        with tempfile.TemporaryDirectory(prefix="monte-remote-sampling-") as tmpdir:
            spec_path = Path(tmpdir) / "spec.json"
            spec_path.write_text(
                f"{json.dumps(payload, indent=2, sort_keys=True)}\n",
                encoding="utf-8",
            )
            self._upload_remote_files(
                runner,
                [remote_dir],
                [(spec_path, remote_spec_path)],
            )

        if prefetch:
            runner(
                self._ssh_argv(
                    _join_remote_commands_in_dir(
                        str(self.config.repo_path),
                        [
                            self._remote_prefetch_command(
                                instruments=instruments,
                                start=str(_sampling_prefetch_start(payload)),
                                end=str(end),
                                channel=channel,
                                refresh_manifest=refresh_manifest,
                            )
                        ],
                    )
                )
            )

        remote_cmd = self._remote_signal_sampling_command(remote_spec_path, remote_output_path)
        remote_start = time.perf_counter()
        runner(
            self._ssh_argv(
                _join_remote_commands_in_dir(
                    str(self.config.repo_path),
                    [remote_cmd],
                )
            )
        )
        remote_elapsed = time.perf_counter() - remote_start
        remote_completed_at = datetime.now(timezone.utc).isoformat(
            timespec="seconds"
        )
        print(
            "remote sampling completed at "
            f"{remote_completed_at} in {remote_elapsed:.3f}s",
            flush=True,
        )

        copy_start = time.perf_counter()
        if npy:
            self._copy_npy_output(runner, remote_output_path, local_output_path)
        else:
            runner(self._scp_from_argv(remote_output_path, local_output_path))
        if self.config.fallback_colos:
            local_manifest = local_output_path.with_suffix(
                f"{local_output_path.suffix}.source_manifest.json"
            )
            runner(
                self._scp_from_argv(
                    f"{remote_output_path}.source_manifest.json",
                    local_manifest,
                )
            )
        runner(self._ssh_argv(f"rm -rf -- {shlex.quote(remote_dir)}"))
        copy_elapsed = time.perf_counter() - copy_start
        print(
            f"remote sampling copied back to {local_output_path} "
            f"in {copy_elapsed:.3f}s",
            flush=True,
        )
        return subprocess.CompletedProcess(
            args=self._ssh_argv(remote_cmd),
            returncode=0,
            stdout=f"remote sampling copied to {local_output_path}\n",
            stderr="",
        )

    def _copy_npy_output(self, runner: Runner, remote_path: str, local_path: Path) -> None:
        # Copy beside the destination, so a failed copy leaves an older output whole.
        with tempfile.TemporaryDirectory(dir=local_path.parent) as staged:
            argv = scp_from_argv(
                self.config.ssh_target,
                remote_path,
                staged,
                ssh_args=self.config.ssh_args,
                ssh_port=self.config.ssh_port,
                recursive=True,
            )
            runner(argv)
            copied = Path(staged) / posixpath.basename(remote_path)
            if not is_complete_npy_output(copied):
                raise RuntimeError(f"incomplete npy output copied from {remote_path}")
            publish_npy_output(copied, local_path)

    def sample_signals_sharded(
        self,
        spec: SignalSamplingSpec | JsonObject,
        *,
        output_path: str | Path | None = None,
        shard_duration_seconds: int | float,
        lookahead_padding_seconds: int | float = 0,
        init_lookback_seconds: int | float = 0,
        channel: str = DEFAULT_CHANNEL,
        prefetch: bool = True,
        refresh_manifest: bool = True,
        runner: Runner | None = None,
        max_workers: int = 1,
    ) -> subprocess.CompletedProcess[str]:
        validate_max_workers(max_workers)
        payload = signal_sampling_spec_dict(spec)
        npy = payload.get("output_format") == "npy"
        local_output_path = _local_output_path(spec, payload, output_path)

        start = payload.get("start_ts")
        end = payload.get("end_ts")
        if start is None or end is None:
            raise ValueError("remote sharded sampling spec requires start_ts and end_ts")
        start_ns = _timestamp_ns(start)
        end_ns = _timestamp_ns(end)
        if start_ns >= end_ns:
            raise ValueError("remote sharded sampling start_ts must be before end_ts")
        # Its row covers the whole run, which no single shard replays.
        if any(
            isinstance(sampler, Mapping) and sampler.get("type") == "EndSampler"
            for sampler in payload.get("samplers") or ()
        ):
            raise ValueError(
                "remote sharded sampling does not support EndSampler; "
                "use sample_signals to sample the range in one run"
            )

        shard_duration_ns = _duration_ns(
            shard_duration_seconds,
            name="shard_duration_seconds",
        )
        lookahead_padding_ns = _duration_ns(
            lookahead_padding_seconds,
            name="lookahead_padding_seconds",
            allow_zero=True,
        )
        init_lookback_ns = _duration_ns(
            init_lookback_seconds,
            name="init_lookback_seconds",
            allow_zero=True,
        )

        shard_ranges = _split_range_ns(start_ns, end_ns, shard_duration_ns)
        if max_workers > 1 and len(shard_ranges) > 1 and command_uses_cargo_run(
            self.config.signal_sampling_command
        ):
            raise ValueError(
                "max_workers > 1 requires a prebuilt signal_sampling_command "
                "(e.g. target/release/signal_sampling) instead of `cargo run`/`cargo build`, "
                "which contends on Cargo's target/ lock"
            )

        local_output_path.parent.mkdir(parents=True, exist_ok=True)

        with tempfile.TemporaryDirectory(prefix="monte-remote-sampling-shards-") as tmpdir:
            tmp_path = Path(tmpdir)
            shard_jobs: list[tuple[JsonObject, Path, int, int]] = []
            for shard_index, (shard_start_ns, shard_end_ns) in enumerate(shard_ranges):
                shard_payload = json.loads(json.dumps(payload))
                shard_payload["start_ts"] = shard_start_ns
                shard_payload["end_ts"] = min(
                    end_ns,
                    shard_end_ns + lookahead_padding_ns,
                )
                if init_lookback_ns:
                    shard_payload["init_ts"] = max(0, shard_start_ns - init_lookback_ns)
                if isinstance(shard_payload.get("name"), str):
                    shard_payload["name"] = (
                        f"{shard_payload['name']}_shard_{shard_index:04d}"
                    )

                shard_output_path = tmp_path / (
                    f"shard-{shard_index:04d}" if npy else f"shard-{shard_index:04d}.csv"
                )
                shard_jobs.append(
                    (shard_payload, shard_output_path, shard_start_ns, shard_end_ns)
                )

            if max_workers == 1 or len(shard_jobs) <= 1:
                for shard_payload, shard_output_path, _, _ in shard_jobs:
                    self.sample_signals(
                        shard_payload,
                        output_path=shard_output_path,
                        channel=channel,
                        prefetch=prefetch,
                        refresh_manifest=refresh_manifest,
                        runner=runner,
                    )
            else:
                if prefetch:
                    effective_runner = runner or _run_checked
                    prefetch_start_ns = min(
                        _sampling_prefetch_start(shard_payload)
                        for shard_payload, _, _, _ in shard_jobs
                    )
                    effective_runner(
                        self._ssh_argv(
                            _join_remote_commands_in_dir(
                                str(self.config.repo_path),
                                [
                                    self._remote_prefetch_command(
                                        instruments=instruments_from_spec(payload),
                                        start=str(prefetch_start_ns),
                                        end=str(end_ns),
                                        channel=channel,
                                        refresh_manifest=refresh_manifest,
                                    )
                                ],
                            )
                        )
                    )

                def _run_shard(job: tuple[JsonObject, Path, int, int]) -> None:
                    shard_payload, shard_output_path, _, _ = job
                    self.sample_signals(
                        shard_payload,
                        output_path=shard_output_path,
                        channel=channel,
                        prefetch=False,
                        refresh_manifest=False,
                        runner=runner,
                    )

                worker_count = min(max_workers, len(shard_jobs))
                pool = ThreadPoolExecutor(max_workers=worker_count)
                try:
                    futures = [pool.submit(_run_shard, job) for job in shard_jobs]
                    for future in as_completed(futures):
                        future.result()
                except BaseException:
                    pool.shutdown(wait=True, cancel_futures=True)
                    raise
                else:
                    pool.shutdown(wait=True)

            shard_outputs = [
                (shard_output_path, shard_start_ns, shard_end_ns)
                for _, shard_output_path, shard_start_ns, shard_end_ns in shard_jobs
            ]

            rows_written = (concatenate_npy_shards if npy else _concatenate_csv_shards)(
                shard_outputs,
                output_path=local_output_path,
            )
            if self.config.fallback_colos:
                _merge_provenance_manifests(
                    [
                        shard_path.with_suffix(
                            f"{shard_path.suffix}.source_manifest.json"
                        )
                        for shard_path, _, _ in shard_outputs
                    ],
                    output_path=local_output_path.with_suffix(
                        f"{local_output_path.suffix}.source_manifest.json"
                    ),
                )

        print(
            f"remote sharded sampling wrote {rows_written} rows to {local_output_path}",
            flush=True,
        )
        return subprocess.CompletedProcess(
            args=["remote-sharded-sampling", str(local_output_path)],
            returncode=0,
            stdout=f"remote sharded sampling copied to {local_output_path}\n",
            stderr="",
        )

    def run_simulation(
        self,
        simulation: StrategySimulation | JsonObject,
        *,
        prefetch: bool = True,
        prefetch_funding: bool = True,
        channel: str = DEFAULT_CHANNEL,
        refresh_manifest: bool = True,
        runner: Runner | None = None,
        research: SimulationResearch | None = None,
    ) -> SimulationResult:
        runner = runner or _run_checked
        payload = simulation_spec_dict(simulation)
        local_output = (
            simulation.output
            if isinstance(simulation, StrategySimulation)
            else _output_from_spec(payload.get("output"), "remote simulation")
        )
        if research is not None:
            research.validate(payload, local_output.directory)
        local_output.prepare()

        instruments = _simulation_instruments(payload)
        start = payload.get("start_ns")
        end = payload.get("end_ns")
        if start is None or end is None:
            raise ValueError("remote simulation spec requires start_ns and end_ns")

        strategy_payload = simulation_strategy_payload(simulation, payload)
        payload["market_data_root"] = str(self.config.market_data_root)
        job_id = _remote_simulation_job_id(payload, strategy_payload, self.config)
        remote_dir = _posix_join(str(self.config.remote_output_root), job_id)
        remote_spec_path = _posix_join(remote_dir, "simulation.json")
        remote_strategy_path = _posix_join(remote_dir, "strategy.json")
        remote_summary_path = _posix_join(remote_dir, "summary.json")
        remote_archive_path = _posix_join(remote_dir, "results.tar.gz")
        if strategy_payload is not None:
            payload["strategy_path"] = remote_strategy_path
            payload.pop("strategy", None)
        payload["output"] = _remote_output_dict(remote_dir, local_output.csvs)

        with tempfile.TemporaryDirectory(prefix="monte-remote-simulation-") as tmpdir:
            tmp_path = Path(tmpdir)
            spec_path = tmp_path / "simulation.json"
            strategy_path = tmp_path / "strategy.json"
            archive_path = tmp_path / "results.tar.gz"
            if strategy_payload is not None:
                strategy_path.write_text(
                    f"{json.dumps(strategy_payload, indent=2, sort_keys=True)}\n",
                    encoding="utf-8",
                )
            spec_path.write_text(
                f"{json.dumps(payload, indent=2, sort_keys=True)}\n",
                encoding="utf-8",
            )
            uploads: list[tuple[Path, str]] = []
            if strategy_payload is not None:
                uploads.append((strategy_path, remote_strategy_path))
            uploads.append((spec_path, remote_spec_path))
            self._upload_remote_files(runner, [remote_dir], uploads)

            self._prefetch_simulation(
                payload, instruments, prefetch, prefetch_funding, channel, refresh_manifest, runner
            )

            remote_start = time.perf_counter()
            completed = runner(
                self._ssh_argv(
                    _join_remote_commands_in_dir(
                        str(self.config.repo_path),
                        [
                            self._remote_simulation_command(
                                remote_spec_path,
                                remote_summary_path,
                            ),
                            _remote_tar_command(
                                remote_dir,
                                remote_archive_path,
                                [
                                    *_csv_names(local_output),
                                    "summary.json",
                                    *(["source_manifest.json"] if self.config.fallback_colos else []),
                                ],
                            ),
                        ],
                    )
                )
            )
            remote_elapsed = time.perf_counter() - remote_start
            remote_completed_at = datetime.now(timezone.utc).isoformat(
                timespec="seconds"
            )
            print(
                "remote simulation completed at "
                f"{remote_completed_at} in {remote_elapsed:.3f}s",
                flush=True,
            )

            copy_start = time.perf_counter()
            runner(self._scp_from_argv(remote_archive_path, archive_path))
            _extract_remote_simulation_results(archive_path, local_output)
            copy_elapsed = time.perf_counter() - copy_start

        print(
            "remote simulation copied back to "
            f"{local_output.directory} in {copy_elapsed:.3f}s",
            flush=True,
        )
        summary = _read_json(local_output.directory / "summary.json")
        emit_simulation_warnings(completed.stderr)
        if research is not None:
            research.publish(payload, summary)
        return SimulationResult(
            summary=summary,
            output=local_output,
            stdout=json.dumps(summary, separators=(",", ":")),
            stderr=completed.stderr,
        )

    def run_simulation_batch(
        self,
        simulation: StrategySimulationBatch | JsonObject,
        *,
        prefetch: bool = True,
        prefetch_funding: bool = True,
        channel: str = DEFAULT_CHANNEL,
        refresh_manifest: bool = True,
        runner: Runner | None = None,
        research: SimulationResearch | None = None,
    ) -> SimulationBatchResult:
        runner = runner or _run_checked
        payload = simulation_spec_dict(simulation)
        local_outputs = (
            {case.name: case.output for case in simulation.cases}
            if isinstance(simulation, StrategySimulationBatch)
            else _local_simulation_case_outputs(payload)
        )
        if research is not None:
            research.validate(payload, *(output.directory for output in local_outputs.values()))
        for output in local_outputs.values():
            output.prepare()

        instruments = _simulation_instruments(payload)
        start = payload.get("start_ns")
        end = payload.get("end_ns")
        if start is None or end is None:
            raise ValueError("remote simulation spec requires start_ns and end_ns")

        strategy_payloads = simulation_case_strategy_payloads(simulation, payload)
        payload["market_data_root"] = str(self.config.market_data_root)
        job_id = _remote_simulation_job_id(payload, strategy_payloads, self.config)
        remote_dir = _posix_join(str(self.config.remote_output_root), job_id)
        remote_spec_path = _posix_join(remote_dir, "simulation.json")
        remote_summary_path = _posix_join(remote_dir, "summary.json")
        remote_archive_path = _posix_join(remote_dir, "results.tar.gz")
        remote_case_dirs = _remote_simulation_case_dirs(payload)

        for case in payload["strategy_cases"]:
            name = _simulation_case_name(case)
            remote_case_dir = _posix_join(remote_dir, remote_case_dirs[name])
            if name in strategy_payloads:
                case["strategy_path"] = _posix_join(remote_case_dir, "strategy.json")
                case.pop("strategy", None)
            case["output"] = _remote_output_dict(remote_case_dir, local_outputs[name].csvs)

        with tempfile.TemporaryDirectory(prefix="monte-remote-simulation-batch-") as tmpdir:
            tmp_path = Path(tmpdir)
            spec_path = tmp_path / "simulation.json"
            archive_path = tmp_path / "results.tar.gz"
            strategy_uploads: list[tuple[Path, str]] = []
            for name, strategy_payload in strategy_payloads.items():
                local_strategy_path = tmp_path / f"{remote_case_dirs[name]}-strategy.json"
                remote_strategy_path = _posix_join(
                    remote_dir,
                    remote_case_dirs[name],
                    "strategy.json",
                )
                local_strategy_path.write_text(
                    f"{json.dumps(strategy_payload, indent=2, sort_keys=True)}\n",
                    encoding="utf-8",
                )
                strategy_uploads.append((local_strategy_path, remote_strategy_path))

            spec_path.write_text(
                f"{json.dumps(payload, indent=2, sort_keys=True)}\n",
                encoding="utf-8",
            )
            self._upload_remote_files(
                runner,
                [
                    remote_dir,
                    *(
                        _posix_join(remote_dir, case_dir)
                        for case_dir in remote_case_dirs.values()
                    ),
                ],
                [*strategy_uploads, (spec_path, remote_spec_path)],
            )

            self._prefetch_simulation(
                payload, instruments, prefetch, prefetch_funding, channel, refresh_manifest, runner
            )

            remote_start = time.perf_counter()
            completed = runner(
                self._ssh_argv(
                    _join_remote_commands_in_dir(
                        str(self.config.repo_path),
                        [
                            self._remote_simulation_command(
                                remote_spec_path,
                                remote_summary_path,
                            ),
                            _remote_tar_command(
                                remote_dir,
                                remote_archive_path,
                                [
                                    *remote_case_dirs.values(),
                                    "summary.json",
                                    *(["source_manifest.json"] if self.config.fallback_colos else []),
                                ],
                            ),
                        ],
                    )
                )
            )
            remote_elapsed = time.perf_counter() - remote_start
            remote_completed_at = datetime.now(timezone.utc).isoformat(
                timespec="seconds"
            )
            print(
                "remote simulation batch completed at "
                f"{remote_completed_at} in {remote_elapsed:.3f}s",
                flush=True,
            )

            copy_start = time.perf_counter()
            runner(self._scp_from_argv(remote_archive_path, archive_path))
            summary_path = _local_simulation_batch_summary_path(local_outputs)
            summary = _extract_remote_simulation_batch_results(
                archive_path,
                outputs=local_outputs,
                case_dirs=remote_case_dirs,
                summary_path=summary_path,
            )
            copy_elapsed = time.perf_counter() - copy_start

        print(
            "remote simulation batch copied back to "
            f"{summary_path.parent} "
            f"in {copy_elapsed:.3f}s",
            flush=True,
        )
        emit_simulation_warnings(completed.stderr)
        if research is not None:
            research.publish(payload, summary)
        return SimulationBatchResult(
            summary=summary,
            outputs=local_outputs,
            stdout=json.dumps(summary, separators=(",", ":")),
            stderr=completed.stderr,
        )

    def prefetch_funding(
        self,
        simulation: StrategySimulation | StrategySimulationBatch | JsonObject,
        *,
        refresh_manifest: bool = False,
        binary: str = "target/release/funding_sync",
        runner: Runner | None = None,
    ) -> None:
        """Fetch and check only funding on the research host before a sweep."""
        payload = simulation_spec_dict(simulation)
        commands = self._funding_prefetch_commands(payload, refresh_manifest, check_binary=binary)
        if commands:
            command = _join_remote_commands_in_dir(str(self.config.repo_path), commands)
            (runner or _run_checked)(self._ssh_argv(command))

    def _prefetch_simulation(
        self,
        payload: JsonObject,
        instruments: Sequence[str],
        books: bool,
        funding: bool,
        channel: str,
        refresh_manifest: bool,
        runner: Runner,
    ) -> None:
        commands = []
        if books:
            commands.append(
                self._remote_prefetch_command(
                    instruments=instruments,
                    start=str(_simulation_prefetch_start(payload)),
                    require_end_coverage=True,
                    end=str(_simulation_prefetch_end(payload)),
                    channel=channel,
                    refresh_manifest=refresh_manifest,
                )
            )
        if funding:
            commands.extend(self._funding_prefetch_commands(payload, refresh_manifest))
        if commands:
            runner(self._ssh_argv(_join_remote_commands_in_dir(str(self.config.repo_path), commands)))

    def _funding_prefetch_commands(
        self,
        payload: JsonObject,
        refresh_manifest: bool,
        *,
        check_binary: str | None = None,
    ) -> list[str]:
        instruments = funding_instruments(payload)
        if not instruments:
            return []
        universal = replace(
            self.config,
            colo="univ",
            fallback_colos=(),
            market_data_root=payload.get("funding_root")
            or Path(self.config.market_data_root).parent / "univ",
            catalog_root=Path(self.config.catalog_root).parent / "univ",
            fallback_market_data_root=None,
            fallback_catalog_root=None,
        )
        commands = [
            RemoteHistoricalResearchClient(universal)._remote_prefetch_command(
                instruments=instruments,
                start=str(payload["start_ns"]),
                end=str(payload["end_ns"]),
                channel=DEFAULT_CHANNEL,
                refresh_manifest=refresh_manifest,
            )
            + " --funding"
        ]
        # Ordinary runs validate in the simulation binary. A standalone
        # prefetch must detect withheld days before a sweep starts.
        if check_binary:
            commands.append(
                shlex.join(
                    [
                        check_binary,
                        "--check",
                        str(universal.market_data_root),
                        str(payload["start_ns"]),
                        str(payload["end_ns"]),
                        *instruments,
                    ]
                )
            )
        return commands

    def _remote_prefetch_command(
        self,
        *,
        instruments: Sequence[str],
        start: str,
        end: str,
        channel: str,
        refresh_manifest: bool,
        require_end_coverage: bool = False,
    ) -> str:
        args = [
            self.config.python_bin,
            "scripts/signal_sampling/historical_research.py",
            "prefetch",
            "--market-data-root",
            str(self.config.market_data_root),
            "--catalog-root",
            str(self.config.catalog_root),
            "--remote",
            self.config.remote,
            "--colo",
            self.config.colo,
            "--start",
            start,
            "--end",
            end,
            "--channel",
            channel,
            "--execute",
        ]
        if refresh_manifest:
            args.append("--refresh-manifest")
        if require_end_coverage:
            args.append("--require-end-coverage")
        for fc in self.config.fallback_colos:
            args.extend(["--fallback-colo", fc])
        if self.config.fallback_market_data_root is not None:
            args.extend(["--fallback-market-data-root", str(self.config.fallback_market_data_root)])
        if self.config.fallback_catalog_root is not None:
            args.extend(["--fallback-catalog-root", str(self.config.fallback_catalog_root)])
        for instrument in instruments:
            args.extend(["--instrument", instrument])

        prefix = (
            f"RCLONE_CONFIG={shlex.quote(str(self.config.remote_rclone_config_path))} "
            "PYTHONPATH=src "
        )
        return prefix + " ".join(shlex.quote(str(arg)) for arg in args)

    def _remote_replay_env_prefix(self, provenance_path: str | None = None) -> str:
        parts = [f"MARKET_DATA_COLO={shlex.quote(self.config.colo)}"]
        if self.config.fallback_market_data_root is not None:
            parts.append(
                f"MARKET_DATA_FALLBACK_ROOT={shlex.quote(str(self.config.fallback_market_data_root))}"
            )
        if provenance_path is not None:
            parts.append(f"MARKET_DATA_PROVENANCE_PATH={shlex.quote(provenance_path)}")
        parts.append(f"MARKET_DATA_ROOT={shlex.quote(str(self.config.market_data_root))}")
        return " ".join(parts)

    def _remote_signal_sampling_command(self, remote_spec_path: str, remote_output_path: str | None = None) -> str:
        suffix = f" --output-path {shlex.quote(remote_output_path)}" if remote_output_path is not None else ""
        prov_path = (
            f"{remote_output_path}.source_manifest.json"
            if remote_output_path is not None
            else None
        )
        return (
            f"{self._remote_replay_env_prefix(prov_path)} "
            f"{self.config.signal_sampling_command} --spec {shlex.quote(remote_spec_path)}{suffix}"
        )

    def _remote_simulation_command(
        self,
        remote_spec_path: str,
        remote_summary_path: str,
    ) -> str:
        prov_path = posixpath.join(posixpath.dirname(remote_summary_path), "source_manifest.json")
        return (
            f"{self._remote_replay_env_prefix(prov_path)} "
            f"{self.config.simulation_command} "
            f"--config {shlex.quote(remote_spec_path)} "
            f"> {shlex.quote(remote_summary_path)}"
        )

    def _raw_ssh_argv(self, command: str) -> list[str]:
        return ssh_argv(self.config.ssh_target, command, ssh_args=self.config.ssh_args, ssh_port=self.config.ssh_port)

    def _ssh_argv(self, command: str) -> list[str]:
        return self._raw_ssh_argv(as_service_user(command, user=self.config.service_user))

    def _upload_remote_files(self, runner: Runner, remote_dirs: Sequence[str], uploads: Sequence[tuple[Path, str]]) -> None:
        staged_remote_upload(runner=runner, raw_ssh_argv=self._raw_ssh_argv, scp_to_argv=self._scp_to_argv, service_user=self.config.service_user, remote_dirs=remote_dirs, uploads=uploads)

    def _scp_to_argv(self, local_path: str | Path, remote_path: str) -> list[str]:
        return scp_to_argv(local_path, self.config.ssh_target, remote_path, ssh_args=self.config.ssh_args, ssh_port=self.config.ssh_port)

    def _scp_from_argv(self, remote_path: str, local_path: str | Path) -> list[str]:
        return scp_from_argv(self.config.ssh_target, remote_path, local_path, ssh_args=self.config.ssh_args, ssh_port=self.config.ssh_port)


def main(argv: list[str] | None = None) -> int:
    parser = _arg_parser()
    args = parser.parse_args(argv)
    if args.command == "partitions":
        partitions = partitions_for_range(
            args.instrument,
            start=args.start,
            end=args.end,
            channel=args.channel,
        )
        print(json.dumps({"partitions": partitions}, indent=2))
        return 0

    if args.command == "prefetch":
        client = HistoricalResearchClient(
            HistoricalResearchConfig(
                colo=args.colo,
                market_data_root=args.market_data_root,
                catalog_root=args.catalog_root,
                remote=args.remote,
                rclone_bin=args.rclone_bin,
                fallback_colos=tuple(args.fallback_colo or ()),
                fallback_market_data_root=args.fallback_market_data_root,
                fallback_catalog_root=args.fallback_catalog_root,
            )
        )
        if args.funding:
            if args.colo != "univ":
                parser.error("--funding requires --colo univ")
            plans = prefetch_range(
                instruments=args.instrument, start=args.start, end=args.end,
                market_data_root=args.market_data_root, catalog_root=args.catalog_root,
                store=client.config.object_store, execute=args.execute,
                refresh_manifest=args.refresh_manifest, rclone_bin=args.rclone_bin,
            )
        else:
            plans = client.prefetch(
                args.instrument,
                start=args.start,
                end=args.end,
                channel=args.channel,
                execute=args.execute,
                refresh_manifest=args.refresh_manifest,
                require_end_coverage=args.require_end_coverage,
            )
        print(json.dumps({"plans": [plan.to_dict() for plan in plans]}, indent=2))
        return 0

    parser.error("a command is required")
    return 2


def signal_sampling_spec_dict(spec: SignalSamplingSpec | JsonObject) -> JsonObject:
    if isinstance(spec, SignalSamplingSpec):
        return spec.to_dict()
    return json.loads(json.dumps(spec))


def simulation_spec_dict(
    spec: StrategySimulation | StrategySimulationBatch | JsonObject,
) -> JsonObject:
    if isinstance(spec, (StrategySimulation, StrategySimulationBatch)):
        return spec.to_dict()
    return json.loads(json.dumps(spec))


def simulation_strategy_payload(
    spec: StrategySimulation | JsonObject,
    payload: JsonObject,
) -> JsonObject | None:
    if isinstance(spec, StrategySimulation):
        return spec.strategy.to_dict()
    strategy = payload.get("strategy")
    if isinstance(strategy, dict):
        return json.loads(json.dumps(strategy))
    strategy_path = payload.get("strategy_path")
    if isinstance(strategy_path, str):
        path = Path(strategy_path)
        if path.exists():
            return _read_json(path)
    return None


def simulation_case_strategy_payloads(
    spec: StrategySimulationBatch | JsonObject,
    payload: JsonObject,
) -> dict[str, JsonObject]:
    cases = payload.get("strategy_cases")
    if not isinstance(cases, list) or not cases:
        raise ValueError("remote simulation batch requires strategy_cases")
    if isinstance(spec, StrategySimulationBatch):
        return {case.name: case.strategy.to_dict() for case in spec.cases}

    payloads: dict[str, JsonObject] = {}
    for case in cases:
        if not isinstance(case, dict):
            raise ValueError("remote simulation batch strategy_cases must be objects")
        name = _simulation_case_name(case)
        strategy = case.get("strategy")
        if isinstance(strategy, dict):
            payloads[name] = json.loads(json.dumps(strategy))
            continue
        strategy_path = case.get("strategy_path")
        if isinstance(strategy_path, str):
            path = Path(strategy_path)
            if path.exists():
                payloads[name] = _read_json(path)
    return payloads


def _local_output_path(
    spec: SignalSamplingSpec | JsonObject,
    payload: JsonObject,
    output_path: str | Path | None,
) -> Path:
    path = _requested_output_path(spec, payload, output_path)
    # Fail before the remote run, not when copying its output back.
    if payload.get("output_format") == "npy":
        if path.is_file():
            raise ValueError(f"npy output needs a directory, but {path} is a file")
    elif path.is_dir():
        raise ValueError(f"CSV output needs a file, but {path} is a directory")
    return path


def _requested_output_path(
    spec: SignalSamplingSpec | JsonObject,
    payload: JsonObject,
    output_path: str | Path | None,
) -> Path:
    if output_path is not None:
        return Path(output_path)
    payload_output_path = payload.get("output_path")
    if isinstance(payload_output_path, str):
        return Path(payload_output_path)
    if isinstance(spec, SignalSamplingSpec) and spec.output_path is not None:
        return Path(spec.output_path)
    raise ValueError("remote sampling requires output_path or a spec with output_path")


def _output_from_spec(output: object, description: str) -> SimulationOutput:
    """The local output of a JSON spec, which names where its CSVs go; a run
    that writes none has nowhere to put its summary."""
    if not isinstance(output, dict) or not output:
        raise ValueError(
            f"{description} of a JSON spec requires an output path, "
            "to place its summary; pass a StrategySimulation to write no CSVs"
        )
    return SimulationOutput.from_dict(output)


def _remote_output_dict(directory: str, csvs: Collection[str]) -> JsonObject:
    """A remote run's ``output``: its CSVs, but no ``summary_json``. The remote
    command already sends the summary to ``summary.json`` through stdout, which
    a second writer would corrupt, and a host whose binary predates
    ``summary_json`` refuses the key."""
    output = SimulationOutput(Path(directory), csvs).to_dict()
    output.pop("summary_json", None)
    return output


def _csv_names(output: SimulationOutput) -> list[str]:
    return [f"{name}.csv" for name in SIMULATION_CSVS if name in output.csvs]


def _local_simulation_case_outputs(payload: JsonObject) -> dict[str, SimulationOutput]:
    cases = payload.get("strategy_cases")
    if not isinstance(cases, list) or not cases:
        raise ValueError("remote simulation batch requires strategy_cases")
    outputs: dict[str, SimulationOutput] = {}
    for case in cases:
        if not isinstance(case, dict):
            raise ValueError("remote simulation batch strategy_cases must be objects")
        name = _simulation_case_name(case)
        outputs[name] = _output_from_spec(
            case.get("output"), f"remote simulation case {name}"
        )
    return outputs


def _local_simulation_batch_summary_path(
    outputs: Mapping[str, SimulationOutput],
) -> Path:
    if not outputs:
        raise ValueError("remote simulation batch requires at least one output")
    parents = [output.directory for output in outputs.values()]
    common_parent = Path(os.path.commonpath([str(parent) for parent in parents]))
    return common_parent / "summary.json"


def _simulation_instruments(payload: JsonObject) -> list[str]:
    instruments = payload.get("instruments")
    if not isinstance(instruments, list) or not instruments:
        raise ValueError("remote simulation requires instruments")
    return [str(instrument) for instrument in instruments]


def _simulation_case_name(case: JsonObject) -> str:
    name = case.get("name")
    if not isinstance(name, str) or not name:
        raise ValueError("remote simulation batch cases require non-empty names")
    return name


def _remote_simulation_case_dirs(payload: JsonObject) -> dict[str, str]:
    cases = payload.get("strategy_cases")
    if not isinstance(cases, list) or not cases:
        raise ValueError("remote simulation batch requires strategy_cases")
    case_dirs: dict[str, str] = {}
    used: set[str] = set()
    for index, case in enumerate(cases, start=1):
        if not isinstance(case, dict):
            raise ValueError("remote simulation batch strategy_cases must be objects")
        name = _simulation_case_name(case)
        candidate = _safe_remote_case_dir(name)
        if candidate in used:
            candidate = f"{candidate}_{index}"
        used.add(candidate)
        case_dirs[name] = candidate
    return case_dirs


def _safe_remote_case_dir(name: str) -> str:
    safe = "".join(
        char if char.isalnum() or char in {"-", "_", "."} else "_"
        for char in name
    ).strip("._")
    return safe or "strategy"


def _timestamp_ns(value: Any) -> int:
    if isinstance(value, bool):
        raise ValueError("timestamp must not be boolean")
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not value.is_integer():
            raise ValueError("numeric timestamps must be integer nanoseconds")
        return int(value)

    text = str(value).strip()
    if text.isdigit():
        return int(text)
    if text.endswith(" GMT"):
        text = f"{text[:-4]}+00:00"
    elif text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ValueError(f"timestamp must include timezone: {value}")
    parsed = parsed.astimezone(timezone.utc)
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    delta = parsed - epoch
    return (
        delta.days * 86_400 * 1_000_000_000
        + delta.seconds * 1_000_000_000
        + delta.microseconds * 1_000
    )


def _duration_ns(
    value: Any,
    *,
    name: str,
    allow_zero: bool = False,
) -> int:
    total_seconds = (
        value.total_seconds()
        if hasattr(value, "total_seconds")
        else float(value)
    )
    if total_seconds < 0 or (total_seconds == 0 and not allow_zero):
        qualifier = "non-negative" if allow_zero else "positive"
        raise ValueError(f"{name} must be {qualifier}")
    return int(total_seconds * 1_000_000_000)


def _split_range_ns(
    start_ns: int,
    end_ns: int,
    shard_duration_ns: int,
) -> list[tuple[int, int]]:
    shards = []
    shard_start_ns = start_ns
    while shard_start_ns < end_ns:
        shard_end_ns = min(end_ns, shard_start_ns + shard_duration_ns)
        shards.append((shard_start_ns, shard_end_ns))
        shard_start_ns = shard_end_ns
    return shards


def _concatenate_csv_shards(
    shard_outputs: Sequence[tuple[Path, int, int]],
    *,
    output_path: Path,
) -> int:
    header: list[str] | None = None
    timestamp_index: int | None = None
    rows_written = 0
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8", newline="") as output_file:
        writer = csv.writer(output_file, lineterminator="\n")
        for shard_path, shard_start_ns, shard_end_ns in shard_outputs:
            with shard_path.open(encoding="utf-8", newline="") as shard_file:
                # Parse the header once per shard with csv.reader so multiline
                # quoted headers remain intact without hot-loop overhead.
                shard_header = next(csv.reader(shard_file), None)
                if shard_header is None:
                    continue
                if header is None:
                    header = shard_header
                    try:
                        timestamp_index = header.index("timestamp")
                    except ValueError as error:
                        raise ValueError(
                            f"sampling shard {shard_path} is missing timestamp column"
                        ) from error
                    writer.writerow(header)
                elif shard_header != header:
                    raise ValueError(f"sampling shard {shard_path} header changed")

                assert timestamp_index is not None
                split_limit = timestamp_index + 1
                for raw_line in shard_file:
                    if raw_line in ("\n", "\r\n", "\r"):
                        continue
                    if '"' in raw_line:
                        row = next(
                            csv.reader(itertools.chain([raw_line], shard_file)),
                        )
                        timestamp = int(row[timestamp_index])
                        if shard_start_ns <= timestamp < shard_end_ns:
                            writer.writerow(row)
                            rows_written += 1
                    else:
                        if timestamp_index == 0:
                            comma = raw_line.find(",")
                            ts_text = raw_line[:comma] if comma != -1 else raw_line
                        else:
                            ts_text = raw_line.split(",", split_limit)[timestamp_index]
                        timestamp = int(ts_text)
                        if shard_start_ns <= timestamp < shard_end_ns:
                            if raw_line.endswith("\r\n"):
                                output_file.write(raw_line[:-2])
                                output_file.write("\n")
                            elif raw_line.endswith("\n"):
                                output_file.write(raw_line)
                            elif raw_line.endswith("\r"):
                                output_file.write(raw_line[:-1])
                                output_file.write("\n")
                            else:
                                output_file.write(raw_line)
                                output_file.write("\n")
                            rows_written += 1

    if header is None:
        raise ValueError("remote sharded sampling produced no CSV headers")
    return rows_written


def _remote_sampling_job_id(spec: JsonObject) -> str:
    """Name a new folder on the host for one run.

    The random token keeps overlapping runs apart, even of the same spec. The
    spec's name only makes the folder recognizable, so it is cut to fit the
    usual 255-byte limit on a folder name.
    """
    token = secrets.token_hex(16)
    name = spec.get("name")
    if isinstance(name, str) and name:
        prefix = _safe_remote_name(name).encode()[:200].decode(errors="ignore")
        return f"{prefix}_{token}"
    return token


def _remote_simulation_job_id(
    spec: JsonObject, strategies: Any, config: RemoteHistoricalResearchConfig
) -> str:
    """Name the run's folder on the host.

    Runs of one instrument and window can overlap, so the name covers the whole
    spec, the strategies it may only name by path, and the market data
    settings passed separately to the replay command.
    """
    fallback_root = config.fallback_market_data_root
    digest = canonical_json_digest(
        {
            "spec": spec,
            "strategies": strategies,
            "colo": config.colo,
            "fallback_colos": config.fallback_colos,
            "fallback_market_data_root": str(fallback_root) if fallback_root is not None else None,
        },
        15,
    )
    simulator = spec.get("simulator")
    instrument = None
    if isinstance(simulator, dict):
        instrument = simulator.get("instrument")
    if isinstance(instrument, str) and instrument:
        safe_instrument = _safe_remote_name(instrument)
        return (
            f"simulation_{safe_instrument}_"
            f"{spec.get('start_ns')}_{spec.get('end_ns')}_{digest}"
        )
    return f"simulation_{digest}"


def _safe_remote_name(value: str) -> str:
    safe = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in value)
    return safe.strip("._-") or canonical_json_digest({"name": None, "value": value}, 15)


def _posix_join(*parts: str) -> str:
    cleaned = [str(part) for part in parts if str(part)]
    if not cleaned:
        return ""
    return posixpath.join(
        cleaned[0].rstrip("/"),
        *(part.strip("/") for part in cleaned[1:] if part.strip("/")),
    )



def _remote_tar_command(
    remote_dir: str,
    remote_archive_path: str,
    filenames: Sequence[str],
) -> str:
    args = [
        "tar",
        "-czf",
        remote_archive_path,
        "-C",
        remote_dir,
        *filenames,
    ]
    return " ".join(shlex.quote(str(arg)) for arg in args)


def _extract_remote_simulation_results(archive_path: Path, output: SimulationOutput) -> None:
    output.directory.mkdir(parents=True, exist_ok=True)
    with tarfile.open(archive_path, "r:gz") as archive:
        for name in [*_csv_names(output), "summary.json"]:
            _extract_archive_file(archive, name, output.directory / name)
        _extract_optional_archive_file(
            archive, "source_manifest.json", output.directory / "source_manifest.json"
        )


def _extract_archive_file(archive: tarfile.TarFile, name: str, destination: Path) -> None:
    source = archive.extractfile(name)
    if source is None:
        raise ValueError(f"remote simulation archive missing {name}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("wb") as target:
        shutil.copyfileobj(source, target)


def _extract_optional_archive_file(
    archive: tarfile.TarFile, name: str, destination: Path
) -> None:
    try:
        member = archive.getmember(name)
    except KeyError:
        return
    source = archive.extractfile(member)
    if source is None:
        return
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("wb") as target:
        shutil.copyfileobj(source, target)


def _extract_remote_simulation_batch_results(
    archive_path: Path,
    *,
    outputs: Mapping[str, SimulationOutput],
    case_dirs: Mapping[str, str],
    summary_path: Path,
) -> JsonObject:
    with tarfile.open(archive_path, "r:gz") as archive:
        _extract_archive_file(archive, "summary.json", summary_path)
        _extract_optional_archive_file(
            archive, "source_manifest.json", summary_path.parent / "source_manifest.json"
        )
        # Each case gets its own summary beside its CSVs, as a local batch
        # writes it. A one-case batch prints that case's summary alone, at
        # its own directory's summary.json.
        # A case can write its own summary to the same path as the batch.
        # Keep the full result before writing the per-case files.
        summary = _read_json(summary_path)
        strategies = summary.get("strategies")
        if isinstance(strategies, dict):
            for name, output in outputs.items():
                output.summary_json.parent.mkdir(parents=True, exist_ok=True)
                output.summary_json.write_text(
                    json.dumps(strategies[name], indent=2) + "\n", encoding="utf-8"
                )
        for name, output in outputs.items():
            for csv_name in _csv_names(output):
                _extract_archive_file(
                    archive,
                    f"{case_dirs[name]}/{csv_name}",
                    output.directory / csv_name,
                )
        return summary


def _run_checked(argv: list[str]) -> subprocess.CompletedProcess[str]:
    return run_labelled(argv, label="historical research command")


def _arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="historical-research",
        description="Notebook-oriented helpers for fetching market data and running signal sampling.",
    )
    subparsers = parser.add_subparsers(dest="command")

    partitions = subparsers.add_parser(
        "partitions",
        help="print object-store/catalog partitions needed for a time range",
    )
    _add_range_args(partitions)

    prefetch = subparsers.add_parser(
        "prefetch",
        help="fetch market-data partitions into a local research cache",
    )
    _add_range_args(prefetch)
    prefetch.add_argument("--market-data-root", required=True)
    prefetch.add_argument("--catalog-root", required=True)
    prefetch.add_argument("--remote", required=True, help="rclone remote, e.g. hetzner:bucket")
    prefetch.add_argument("--colo", required=True, help="the colo whose recordings to fetch")
    prefetch.add_argument(
        "--fallback-colo",
        action="append",
        default=[],
        help="ordered fallback colo for gap filling (e.g. trds)",
    )
    prefetch.add_argument("--fallback-market-data-root", default=None)
    prefetch.add_argument("--fallback-catalog-root", default=None)
    prefetch.add_argument("--rclone-bin", default="rclone")
    prefetch.add_argument("--refresh-manifest", action="store_true")
    prefetch.add_argument("--funding", action="store_true", help="fetch universal funding, including today")
    prefetch.add_argument(
        "--require-end-coverage",
        action="store_true",
        help="Check Tardis fallback through the exact end of a simulation window.",
    )
    prefetch.add_argument("--execute", action="store_true")
    return parser


def _add_range_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--instrument",
        action="append",
        required=True,
        help="instrument to fetch, e.g. KURU2.MONUSDC; repeat for multiple feeds",
    )
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--channel", default=DEFAULT_CHANNEL)


def _required_path(data: JsonObject, key: str, *, base_dir: Path) -> Path:
    if key not in data:
        raise ValueError(f"{key} is required")
    return _resolve_path(data[key], base_dir=base_dir)


def _optional_path(value: Any, *, base_dir: Path) -> Path | None:
    if value is None:
        return None
    return _resolve_path(value, base_dir=base_dir)


def _resolve_path(value: Any, *, base_dir: Path) -> Path:
    path = Path(str(value))
    if not path.is_absolute():
        path = base_dir / path
    return path


def _optional_command(value: Any) -> str | Path | Sequence[str | Path] | None:
    if value is None:
        return None
    if isinstance(value, list):
        return [str(part) for part in value]
    return str(value)


def _merge_provenance_manifests(
    manifest_paths: Sequence[Path],
    *,
    output_path: Path,
) -> bool:
    """Merge per-shard replay provenance manifests into a single manifest file.

    Returns True if at least one shard manifest existed and was written.
    """
    existing = [path for path in manifest_paths if path.exists()]
    if not existing:
        return False
    by_instrument: dict[str, list[dict[str, Any]]] = {}
    for path in existing:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            continue
        for instrument, spans in data.items():
            if not isinstance(spans, list):
                continue
            by_instrument.setdefault(str(instrument), []).extend(
                span for span in spans if isinstance(span, dict)
            )

    merged: dict[str, list[dict[str, Any]]] = {}
    for instrument, spans in sorted(by_instrument.items()):
        spans.sort(key=lambda s: (int(s.get("start_ns", 0)), int(s.get("end_ns", 0))))
        coalesced: list[dict[str, Any]] = []
        for span in spans:
            if (
                coalesced
                and coalesced[-1].get("source") == span.get("source")
                and coalesced[-1].get("colo") == span.get("colo")
                and coalesced[-1].get("recording_colo") == span.get("recording_colo")
                and coalesced[-1].get("shift_ns") == span.get("shift_ns")
                and int(span.get("start_ns", 0)) <= int(coalesced[-1].get("end_ns", 0))
            ):
                coalesced[-1]["end_ns"] = max(
                    int(coalesced[-1].get("end_ns", 0)),
                    int(span.get("end_ns", 0)),
                )
            else:
                coalesced.append(dict(span))
        merged[instrument] = coalesced

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(merged, indent=2) + "\n", encoding="utf-8")
    return True


_DEFAULT_SIGNAL_SAMPLING_WARMUP_NS = 10_000_000_000


def _sampling_prefetch_start(payload: JsonObject) -> int:
    """Return the earliest timestamp signal_sampling will read for `payload`.

    Matches `crates/signal_sampling/src/util.rs`: explicit `init_ts` if set,
    otherwise `max(0, start_ts - 10s)` so prefetch and fallback gap prompts
    cover the default warmup window.
    """
    init_ts = payload.get("init_ts")
    if init_ts is not None:
        return parse_timestamp_ns(init_ts)
    start_ns = parse_timestamp_ns(payload["start_ts"])
    return max(0, start_ns - _DEFAULT_SIGNAL_SAMPLING_WARMUP_NS)


def _simulation_prefetch_start(payload: JsonObject) -> int:
    """Return the earliest timestamp strategy_simulation will read for `payload`.

    Matches `crates/runtime/src/strategy_simulation/run.rs`: explicit `init_ns`
    if set, otherwise `max(0, start_ns - 10s)`.
    """
    init_ns = payload.get("init_ns")
    if init_ns is not None:
        return parse_timestamp_ns(init_ns)
    start_ns = parse_timestamp_ns(payload["start_ns"])
    return max(0, start_ns - _DEFAULT_SIGNAL_SAMPLING_WARMUP_NS)


def _simulation_prefetch_end(payload: JsonObject) -> int:
    """Return the latest timestamp strategy_simulation will read for `payload`.

    Matches `replay_end_ns` in `crates/runtime/src/strategy_simulation/run.rs`:
    a negative `fill_delta_vs_md_ms` reads that far past `end_ns`.
    """
    shared = payload.get("simulators") or [payload.get("simulator") or {}]
    cases = payload.get("strategy_cases") or []
    if cases:
        simulators = [
            simulator
            for case in cases
            for simulator in (case.get("simulators") or shared)
        ]
    else:
        simulators = shared
    lookahead_ms = max(
        (
            -simulator.get("latency_model", {}).get("fill_delta_vs_md_ms", 0)
            for simulator in simulators
        ),
        default=0,
    )
    return parse_timestamp_ns(payload["end_ns"]) + max(0, lookahead_ms) * 1_000_000


if __name__ == "__main__":
    raise SystemExit(main())
