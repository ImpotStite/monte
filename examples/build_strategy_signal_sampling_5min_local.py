from __future__ import annotations

from pathlib import Path
import os
import subprocess
import time

from build_strategy_signal_sampling_5min import (
    SAMPLING_END_TS,
    SAMPLING_START_TS,
    REPO_ROOT,
    build_combined_sampling_spec,
)


LOCAL_MARKET_DATA_ROOT = REPO_ROOT / "examples" / "profile_data" / "market_data"
OUTPUT_PATH = REPO_ROOT / "examples" / "profile_data" / "mon_fit1_5min_local_sampling.csv"
SPEC_PATH = REPO_ROOT / "examples" / "profile_data" / "mon_fit1_5min_spec.json"
SIGNAL_SAMPLING_BINARY = Path(
    os.environ.get("SIGNAL_SAMPLING_BINARY", REPO_ROOT / "target" / "debug" / "signal_sampling")
)


def main() -> int:
    spec = build_combined_sampling_spec()
    spec = type(spec)(
        name=spec.name,
        signals=spec.signals,
        output_signals=spec.output_signals,
        lookaheads=spec.lookaheads,
        samplers=spec.samplers,
        start_ts=spec.start_ts,
        end_ts=spec.end_ts,
        output_path=OUTPUT_PATH,
        output_format=spec.output_format,
    )

    print(f"sampling_start_ts={SAMPLING_START_TS}")
    print(f"sampling_end_ts={SAMPLING_END_TS}")
    print(f"market_data_root={LOCAL_MARKET_DATA_ROOT}")
    print(f"spec_path={SPEC_PATH}")
    print(f"output_path={OUTPUT_PATH}")
    print(f"signal_sampling_binary={SIGNAL_SAMPLING_BINARY}")

    if not SIGNAL_SAMPLING_BINARY.exists():
        raise FileNotFoundError(
            f"{SIGNAL_SAMPLING_BINARY} does not exist; run "
            "`cargo build -p monte-signal-sampling --bin signal_sampling` first."
        )

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    SPEC_PATH.write_text(f"{spec.to_json(indent=2)}\n", encoding="utf-8")

    env = os.environ.copy()
    env["MARKET_DATA_ROOT"] = str(LOCAL_MARKET_DATA_ROOT)

    before = time.perf_counter()
    subprocess.run(
        [str(SIGNAL_SAMPLING_BINARY), "--spec", str(SPEC_PATH), "--output-path", str(OUTPUT_PATH)],
        cwd=REPO_ROOT,
        env=env,
        text=True,
        capture_output=True,
        check=True,
    )
    elapsed = time.perf_counter() - before
    print(f"local_sampling_elapsed_seconds={elapsed:.3f}")
    print(f"local_sampling_elapsed_minutes={elapsed / 60:.3f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
