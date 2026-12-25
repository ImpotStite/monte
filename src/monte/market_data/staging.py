"""Opt-in archive I/O around the offline market data quality check."""

from __future__ import annotations

import argparse
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from monte._subprocess import run_checked, run_labelled
from monte.signal_sampling.cloud_prefetch import (
    _filter_plan_to_window,
    _is_missing_remote_manifest_error,
    partitions_for_range,
)

from . import funding, quality
from .backfill import BackfillRequest, build_backfill_plan, execute_backfill_plan, promote_closed_segments
from .catalog import TARDIS_EXCHANGE_VENUES, build_catalog
from .segment_paths import parse_avro_window
from .sync import ObjectStore, build_fetch_partition_plan, build_upload_plan, execute_fetch_plan, execute_upload_plan


def _fetch(spec, names, source, remote, catalog, rclone_bin):
    colo = spec["colo"] if source == "primary" else "trds"
    # Tardis also seeds from snapshots in the preceding segment.
    start = max(0, spec["start_ns"] - quality.SEED_LOOKBACK_NS)
    # Older segments stop at their last packet, just short of the next one's
    # start, so the next one may be what covers the end.
    end = spec["end_ns"] + quality.SECOND
    root = Path(spec[source]).resolve()
    root.mkdir(parents=True, exist_ok=True)
    store = ObjectStore.for_colo(remote, colo)
    for partition in partitions_for_range(names, start=start, end=end):
        options = dict(market_data_root=root, catalog_root=catalog, store=store, partition=partition)
        plan = build_fetch_partition_plan(**options)
        if plan.needs_remote_manifest:
            try:
                execute_fetch_plan(plan, rclone_bin=rclone_bin)
            except subprocess.CalledProcessError as exc:
                if _is_missing_remote_manifest_error(exc):
                    continue
                raise
            plan = build_fetch_partition_plan(**options)
            # On S3, rclone exits 0 for a missing key and writes no file.
            if plan.needs_remote_manifest:
                continue
        plan = _filter_plan_to_window(plan, start_ns=start, end_ns=end)
        if not plan.actions:
            continue
        # Plan against existing files so retries reuse verified days. Sync
        # checks hashes after rclone writes, so keep the entire batch outside
        # replay discovery until all checks succeed.
        with tempfile.TemporaryDirectory(dir=root) as tmp:
            staged = replace(
                plan,
                actions=tuple(
                    replace(action, local_path=str(Path(tmp) / Path(action.local_path).relative_to(root)))
                    for action in plan.actions
                ),
            )
            execute_fetch_plan(staged, rclone_bin=rclone_bin)
            for action, target in zip(staged.actions, plan.actions, strict=True):
                path = Path(action.local_path)
                if action.kind == "download_sidecar" and not path.exists():
                    continue
                Path(target.local_path).parent.mkdir(parents=True, exist_ok=True)
                path.replace(target.local_path)


def _mapping(spec, name):
    partition = spec["feeds"][name]["fallback"]
    if not isinstance(partition, str):
        raise ValueError(f"automatic backfill needs a single Tardis partition for {name}")
    parts = Path(partition).parts
    if (
        len(parts) != 4
        or parts[0] != "tardis"
        or parts[2] != "events"
        or TARDIS_EXCHANGE_VENUES.get(parts[1]) != name.split(".", 1)[0]
    ):
        raise ValueError(f"invalid Tardis partition for {name}: {partition}")
    return {"exchange": parts[1], "symbol": parts[3]}


def _merge_day(previous, added):
    """Retain all published segments including those outside this request."""
    if previous is None:
        return added
    if previous["instrument_id"] != added["instrument_id"]:
        raise ValueError("remote manifest instrument mismatch")
    old = previous["segments"]
    for segment in added["segments"]:
        for other in old:
            if other["path"] == segment["path"] or (
                other["start_ns"] < segment["end_ns"]
                and (other.get("end_ns") is None or other["end_ns"] > segment["start_ns"])
            ):
                raise ValueError(f"overlapping remote segment: {other['path']}")
    segments = sorted(old + added["segments"], key=lambda row: row["start_ns"])
    closed = sum(bool(row.get("closed")) for row in segments)
    return previous | dict(
        segments=segments,
        segment_count=len(segments),
        closed_segment_count=closed,
        active_segment_count=len(segments) - closed,
        generated_at=added["generated_at"],
    )


def _publish(plan, catalog, store, rclone_bin):
    # Upload only new immutable objects. Check the fetched catalog again just
    # before publishing each merged day. As with sync, use one writer per day.
    previous = {}
    for partition, added in plan.manifest_payloads.items():
        path = catalog / partition / "manifest.json"
        old = json.loads(path.read_text()) if path.exists() else None
        previous[store.catalog_path(partition)] = old
        added.pop("market_data_root", None)
        plan.manifest_payloads[partition] = _merge_day(old, added)

    def publish(argv):
        destination = argv[-1]
        if destination not in previous:
            return run_checked([*argv, "--immutable", "--checksum"])
        try:
            text = run_checked([rclone_bin, "cat", destination]).stdout
            current = json.loads(text) if text else None
        except subprocess.CalledProcessError as exc:
            if exc.returncode not in (3, 4):
                raise
            current = None
        if current != previous[destination]:
            raise RuntimeError("remote manifest changed during staging; retry with a fresh catalog")
        return run_checked(argv)

    execute_upload_plan(plan, rclone_bin=rclone_bin, runner=publish)


def _backfill(spec, request, work, catalog, remote, rclone_bin, binary_dir, output):
    name = request["instrument"]
    recorded = work / "recorded.json"
    mapping = _mapping(spec, name)
    recorded.write_text(json.dumps({"instruments": [mapping]}))
    generated = work / "generated"
    # A retry may see fewer missing days if some manifests committed.
    # Use the exact validated bytes for the remaining keys. Avro sync
    # markers are random even when the underlying events are identical.
    identity = [remote, name, mapping, spec["start_ns"], spec["end_ns"]]
    pending = output / "pending" / hashlib.sha256(json.dumps(identity).encode()).hexdigest()
    if pending.exists():
        for path in pending.rglob("*.avro"):
            start, end = parse_avro_window(path)
            if any(g["start_ns"] <= start and end <= g["end_ns"] for g in request["missing"]):
                target = generated / path.relative_to(pending)
                target.parent.mkdir(parents=True, exist_ok=True)
                target.hardlink_to(path)
    else:
        _generate(request, work, generated, recorded, binary_dir)

    # A private catalog prevents an upload plan from sweeping up other jobs
    # or re-uploading the portion we just fetched from object storage.
    new_catalog = work / "catalog"
    summary = build_catalog(market_data_root=generated, catalog_root=new_catalog, closed_only=True)
    if summary.skipped_files or not summary.cataloged_segments:
        raise ValueError(f"incomplete Tardis backfill for {name}")
    store = ObjectStore.for_colo(remote, "trds")
    upload = build_upload_plan(market_data_root=generated, catalog_root=new_catalog, store=store)
    partition = Path(spec["feeds"][name]["fallback"])
    windows = []
    for day in upload.manifest_payloads.values():
        if day["instrument_id"] != name or any(Path(seg["path"]).parents[3] != partition for seg in day["segments"]):
            raise ValueError(f"Tardis backfill returned the wrong market for {name}")
        windows.extend((s["start_ns"], s["end_ns"]) for s in day["segments"])
    # Match the exact missing intervals before writing anything to the store.
    cursor = iter(sorted(windows))
    for gap in request["missing"]:
        t = gap["start_ns"]
        while t < gap["end_ns"]:
            a, b = next(cursor, (None, None))
            if a != t or b <= t or b > gap["end_ns"]:
                raise ValueError(f"unexpected Tardis coverage for {name}")
            t = b
    if next(cursor, None) is not None:
        raise ValueError(f"extra Tardis segments for {name}")
    if not pending.exists():
        checkpoint = work / "checkpoint"
        shutil.copytree(generated, checkpoint, copy_function=os.link)
        pending.parent.mkdir(exist_ok=True)
        checkpoint.rename(pending)
    _publish(upload, catalog, store, rclone_bin)
    shutil.rmtree(pending)
    promote_closed_segments(
        staging_market_data_root=generated, target_market_data_root=Path(spec["fallback"]), exchange_subdir="tardis"
    )


def _generate(request, work, generated, recorded, binary_dir):
    for gap in request["missing"]:
        plan = build_backfill_plan(
            BackfillRequest(
                exchange="tardis",
                write_start_ns=gap["start_ns"],
                write_end_ns=gap["end_ns"],
                market_data_root=generated,
                staging_root=work / "writer",
                repo_root=Path.cwd(),
                binary_dir=binary_dir,
                colo="trds",
                skip_upload=True,
                skip_catalog=True,
            )
        )
        execute_backfill_plan(
            replace(
                plan,
                writer_env=plan.writer_env
                | {
                    "MARKET_DATA_RECORDED_INSTRUMENTS": str(recorded),
                    "MARKET_DATA_SEGMENT_SPOOL": "none",
                },
            )
        )


def stage_dataset(
    spec: dict,
    output: str | Path,
    *,
    remote: str,
    binary="market_data_quality",
    backfill_upload: bool = False,
    binary_dir: Path | None = None,
    rclone_bin="rclone",
) -> dict:
    """Stage a private dataset, optionally filling and publishing missing trds ranges.

    Supply private local archive roots in the spec. The remote is an rclone
    prefix shared by the primary colo and trds. Archive failures propagate.
    """
    output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    if (output / "approved.json").exists():
        try:
            quality.verify(spec, output)
        except (OSError, ValueError):
            (output / "approved.json").unlink()
        else:
            return quality.stage(spec, output, binary=binary)
    quality._inventory(spec)  # validate all options before requesting data
    with tempfile.TemporaryDirectory(dir=output) as tmp:
        work = Path(tmp)
        _fetch(spec, list(spec["feeds"]), "primary", remote, work / "primary", rclone_bin)
        fetched = set()
        report = quality._stage(spec, output, binary=binary, fetched=fetched)
        filled = set()
        while report["status"] == "needs_fallback":
            requests = {r["instrument"]: r for r in report["requests"]}
            names = requests.keys() - fetched
            if names:
                _fetch(spec, sorted(names), "fallback", remote, work / "trds", rclone_bin)
                fetched.update(names)
            elif backfill_upload and requests.keys() - filled:
                for name in sorted(requests.keys() - filled):
                    with tempfile.TemporaryDirectory(dir=work) as directory:
                        _backfill(
                            spec, requests[name], Path(directory), work / "trds", remote, rclone_bin, binary_dir, output
                        )
                    filled.add(name)
            else:
                break
            report = quality._stage(spec, output, binary=binary, fetched=fetched)
        return report


def stage_funding(
    simulation: dict,
    output: str | Path,
    *,
    remote: str,
    binary="funding_sync",
    rclone_bin="rclone",
) -> Path:
    """Fetch and validate settlement coverage independently of book approval."""
    if not simulation.get("include_funding"):
        raise ValueError("funding staging requires include_funding=true")
    instruments = funding.funding_instruments(simulation)
    output = Path(output).resolve()
    root = Path(simulation.get("funding_root") or output / "univ").resolve()
    if not instruments:
        return root
    start, end = simulation["start_ns"], simulation["end_ns"]
    funding.prefetch_range(
        instruments=instruments,
        start=start,
        end=end,
        market_data_root=root,
        catalog_root=output / "catalog" / "univ",
        store=ObjectStore.for_colo(remote, "univ"),
        rclone_bin=rclone_bin,
    )
    run_labelled(
        [str(binary), "--check", str(root), str(start), str(end), *instruments],
        label="funding coverage check",
    )
    return root


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("spec", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--remote", required=True)
    parser.add_argument("--binary", default="market_data_quality")
    parser.add_argument("--binary-dir", type=Path)
    parser.add_argument("--funding-spec", type=Path, help="Also stage funding for this simulation JSON")
    parser.add_argument(
        "--backfill-upload",
        action="store_true",
        help="Fetch missing trds data from Tardis and publish it to the remote",
    )
    args = parser.parse_args(argv)
    report = stage_dataset(
        json.loads(args.spec.read_text()),
        args.output,
        remote=args.remote,
        binary=args.binary,
        backfill_upload=args.backfill_upload,
        binary_dir=args.binary_dir,
    )
    if report["approved"] and args.funding_spec:
        root = stage_funding(
            json.loads(args.funding_spec.read_text()), args.output, remote=args.remote,
            binary=args.binary_dir / "funding_sync" if args.binary_dir else "funding_sync",
        )
        print("funding verified", root)
    print(report["status"], args.output / "report.json")
    return int(not report["approved"])


if __name__ == "__main__":
    raise SystemExit(main())
