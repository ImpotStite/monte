from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import subprocess
import tempfile
import time

from build_strategy_signal_sampling_5min import (
    SAMPLING_END_TS,
    SAMPLING_START_TS,
    REPO_ROOT,
    build_combined_sampling_spec,
)
from monte.deployment.research_files import research_deploy_files
from monte.signal_sampling.historical_research import (
    RemoteHistoricalResearchClient,
    RemoteHistoricalResearchConfig,
    _join_remote_commands_in_dir,
    _posix_join,
    _remote_sampling_job_id,
    signal_sampling_spec_dict,
    instruments_from_spec,
)


OUTPUT_PATH = REPO_ROOT / "examples" / "mon_fit1_5min_sampling_profile.csv"


@dataclass(frozen=True)
class PhaseTiming:
    name: str
    seconds: float
    stdout_bytes: int
    stderr_bytes: int


def run_phase(name: str, argv: list[str]) -> tuple[subprocess.CompletedProcess[str], PhaseTiming]:
    before = time.perf_counter()
    result = subprocess.run(argv, text=True, capture_output=True, check=True)
    elapsed = time.perf_counter() - before
    timing = PhaseTiming(
        name=name,
        seconds=elapsed,
        stdout_bytes=len(result.stdout.encode("utf-8")),
        stderr_bytes=len(result.stderr.encode("utf-8")),
    )
    print(
        f"{name}: {elapsed:.3f}s "
        f"stdout={timing.stdout_bytes}B stderr={timing.stderr_bytes}B"
    )
    return result, timing


def main() -> int:
    remote_sampling = RemoteHistoricalResearchClient(
        RemoteHistoricalResearchConfig.from_deployment_files(
            *research_deploy_files(),
            colo="fal",
        )
    )

    spec_start = time.perf_counter()
    spec = build_combined_sampling_spec()
    payload = signal_sampling_spec_dict(spec)
    instruments = instruments_from_spec(payload)
    payload["output_path"] = "__REMOTE_OUTPUT_PATH__"
    spec_elapsed = time.perf_counter() - spec_start
    timings = [
        PhaseTiming(
            name="local_build_spec",
            seconds=spec_elapsed,
            stdout_bytes=0,
            stderr_bytes=0,
        )
    ]
    print(f"local_build_spec: {spec_elapsed:.3f}s")

    job_id = _remote_sampling_job_id(payload)
    remote_dir = _posix_join(str(remote_sampling.config.remote_output_root), job_id)
    remote_spec_path = _posix_join(remote_dir, "spec.json")
    remote_output_path = _posix_join(remote_dir, "samples.csv")
    payload["output_path"] = remote_output_path
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    print(f"sampling_start_ts={SAMPLING_START_TS}")
    print(f"sampling_end_ts={SAMPLING_END_TS}")
    print(f"remote_host={remote_sampling.config.ssh_target}")
    print(f"remote_dir={remote_dir}")
    print(f"local_output_path={OUTPUT_PATH}")

    overall_before = time.perf_counter()
    _, timing = run_phase(
        "remote_mkdir",
        remote_sampling._ssh_argv(f"mkdir -p {remote_dir!r}"),
    )
    timings.append(timing)

    with tempfile.TemporaryDirectory(prefix="monte-profile-sampling-") as tmpdir:
        spec_path = Path(tmpdir) / "spec.json"
        write_before = time.perf_counter()
        spec_path.write_text(
            f"{json.dumps(payload, indent=2, sort_keys=True)}\n",
            encoding="utf-8",
        )
        write_elapsed = time.perf_counter() - write_before
        timings.append(
            PhaseTiming(
                name="local_write_spec",
                seconds=write_elapsed,
                stdout_bytes=0,
                stderr_bytes=0,
            )
        )
        print(f"local_write_spec: {write_elapsed:.3f}s")

        _, timing = run_phase(
            "scp_spec_to_remote",
            remote_sampling._scp_to_argv(spec_path, remote_spec_path),
        )
        timings.append(timing)

    prefetch_command = _join_remote_commands_in_dir(
        str(remote_sampling.config.repo_path),
        [
            remote_sampling._remote_prefetch_command(
                instruments=instruments,
                start=str(payload["start_ts"]),
                end=str(payload["end_ts"]),
                channel="default",
                refresh_manifest=True,
            )
        ],
    )
    _, timing = run_phase(
        "remote_prefetch",
        remote_sampling._ssh_argv(prefetch_command),
    )
    timings.append(timing)

    signal_sampling_command = _join_remote_commands_in_dir(
        str(remote_sampling.config.repo_path),
        [remote_sampling._remote_signal_sampling_command(remote_spec_path, remote_output_path)],
    )
    _, timing = run_phase(
        "remote_signal_sampling",
        remote_sampling._ssh_argv(signal_sampling_command),
    )
    timings.append(timing)

    _, timing = run_phase(
        "scp_csv_from_remote",
        remote_sampling._scp_from_argv(remote_output_path, OUTPUT_PATH),
    )
    timings.append(timing)

    overall_elapsed = time.perf_counter() - overall_before
    timings.append(
        PhaseTiming(
            name="overall_after_spec",
            seconds=overall_elapsed,
            stdout_bytes=0,
            stderr_bytes=0,
        )
    )

    _, timing = run_phase(
        "remote_cleanup",
        remote_sampling._ssh_argv(f"rm -rf -- {remote_dir!r}"),
    )
    timings.append(timing)

    print("\nphase,seconds,stdout_bytes,stderr_bytes")
    for timing in timings:
        print(
            f"{timing.name},{timing.seconds:.6f},"
            f"{timing.stdout_bytes},{timing.stderr_bytes}"
        )
    print(f"\noutput_path={OUTPUT_PATH}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
