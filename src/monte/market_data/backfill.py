from __future__ import annotations

import argparse
from dataclasses import dataclass
import filecmp
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from typing import Any, Callable

from monte.signal_sampling.historical_dispatch import parse_timestamp_ns
from monte.market_data.catalog import CatalogBuildSummary, build_catalog
from monte.market_data.segment_paths import parse_avro_window
from monte.market_data.sync import (
    ObjectStore,
    UploadPlan,
    build_upload_plan,
    execute_upload_plan,
    merge_manifest,
    read_remote_manifest,
)
from monte._recorder import recorder_command
from monte._subprocess import run_checked as _run_checked

JsonObject = dict[str, Any]
Runner = Callable[[list[str]], subprocess.CompletedProcess[str]]
NS_PER_SECOND = 1_000_000_000


RECORDER_PACKAGE = "monte-market-data-recorder"
BACKFILL_PACKAGE = "monte-market-data-backfill"


@dataclass(frozen=True)
class ExchangeBackfillDefinition:
    exchange: str
    binary: str
    data_subdir: str
    extra_env: dict[str, str]
    block_based: bool = True
    writer_finalizes_segments: bool = False
    # Cargo package that builds `binary`: on-chain venues backfill with their
    # recorder; Databento and Pyth have separate historical-API binaries.
    package: str = RECORDER_PACKAGE
    # The variable that tells the writer which archive a staged run will be
    # promoted into, so it can check what is recorded there.
    archive_root_env: str | None = None


EXCHANGES: dict[str, ExchangeBackfillDefinition] = {
    # Databento's composite tree is `db/equsm`; single-exchange feeds live under
    # their ISO MIC (`xnas`, `arcx`, `bats`). The binary picks the dataset from
    # DATABENTO_DATASET (EQUS.MINI when unset).
    "db": ExchangeBackfillDefinition(
        exchange="db",
        binary="databento_backfill",
        data_subdir="db",
        extra_env={},
        block_based=False,
        writer_finalizes_segments=True,
        package=BACKFILL_PACKAGE,
    ),
    "xnas": ExchangeBackfillDefinition(
        exchange="xnas",
        binary="databento_backfill",
        data_subdir="xnas",
        extra_env={},
        block_based=False,
        writer_finalizes_segments=True,
        package=BACKFILL_PACKAGE,
    ),
    "arcx": ExchangeBackfillDefinition(
        exchange="arcx",
        binary="databento_backfill",
        data_subdir="arcx",
        extra_env={},
        block_based=False,
        writer_finalizes_segments=True,
        package=BACKFILL_PACKAGE,
    ),
    "bats": ExchangeBackfillDefinition(
        exchange="bats",
        binary="databento_backfill",
        data_subdir="bats",
        extra_env={},
        block_based=False,
        writer_finalizes_segments=True,
        package=BACKFILL_PACKAGE,
    ),
    "xnys": ExchangeBackfillDefinition(
        exchange="xnys",
        binary="databento_backfill",
        data_subdir="xnys",
        extra_env={},
        block_based=False,
        writer_finalizes_segments=True,
        package=BACKFILL_PACKAGE,
    ),
    "iexg": ExchangeBackfillDefinition(
        exchange="iexg",
        binary="databento_backfill",
        data_subdir="iexg",
        extra_env={},
        block_based=False,
        writer_finalizes_segments=True,
        package=BACKFILL_PACKAGE,
    ),
    "edgx": ExchangeBackfillDefinition(
        exchange="edgx",
        binary="databento_backfill",
        data_subdir="edgx",
        extra_env={},
        block_based=False,
        writer_finalizes_segments=True,
        package=BACKFILL_PACKAGE,
    ),
    # Bullet public archive (`https://data.bullet.xyz`, `v1/l2` + `v1/trades`),
    # conflated onto Bullet's 100 ms `@depth100` schedule (max 100 levels/side)
    # with a documented fixed synthetic receive delay.
    "bullet": ExchangeBackfillDefinition(
        exchange="bullet",
        binary="bullet_backfill",
        data_subdir="bullet",
        extra_env={},
        block_based=False,
        writer_finalizes_segments=True,
        package=BACKFILL_PACKAGE,
    ),
    # Phoenix Eternal flat `history/v1/` Parquet exports
    # (`trades` + end-of-slot top-50 unified FIFO + Spline `l2_book` images).
    "phoenix": ExchangeBackfillDefinition(
        exchange="phoenix",
        binary="phoenix_backfill",
        data_subdir="phoenix",
        extra_env={"PHOENIX_BACKFILL_STAGING": "1"},
        block_based=False,
        writer_finalizes_segments=True,
        package=BACKFILL_PACKAGE,
    ),
    # Pyth Pro's REST history; PYTH_PRO_API_KEY comes from the caller's
    # environment, and PYTH_PRO_CHANNEL must match the channel recorded in
    # the archive, which the writer reads from PYTH_PRO_ARCHIVE_ROOT.
    "pyth": ExchangeBackfillDefinition(
        exchange="pyth",
        binary="pyth_backfill",
        data_subdir="pyth",
        extra_env={},
        block_based=False,
        writer_finalizes_segments=True,
        package=BACKFILL_PACKAGE,
        archive_root_env="PYTH_PRO_ARCHIVE_ROOT",
    ),
    # Tardis.dev historical CSV datasets (`incremental_book_L2`, `trades`,
    # `book_ticker`) across all 13 supported crypto venues, archived under colo
    # `trds` with canonical monte instrument IDs.
    "tardis": ExchangeBackfillDefinition(
        exchange="tardis",
        binary="tardis_backfill",
        data_subdir="tardis",
        extra_env={},
        block_based=False,
        writer_finalizes_segments=True,
        package=BACKFILL_PACKAGE,
    ),
    # CryptoHFTData historical hourly Parquet files (Aster USD-M perpetuals),
    # written in Monte's Aster archive format under a separate colo (e.g. `chft`).
    "cryptohftdata": ExchangeBackfillDefinition(
        exchange="cryptohftdata",
        binary="cryptohftdata_backfill",
        data_subdir="aster",
        extra_env={},
        block_based=False,
        writer_finalizes_segments=True,
        package=BACKFILL_PACKAGE,
    ),
    "kuru": ExchangeBackfillDefinition(
        exchange="kuru",
        binary="kuru_recorder",
        data_subdir="kuru",
        extra_env={},
    ),
}

# Which DATABENTO_DATASET values record into each Databento-backed exchange tree.
DATABENTO_EXCHANGE_DATASETS: dict[str, tuple[str, ...]] = {
    "db": ("EQUS.MINI",),
    "xnas": ("XNAS.BASIC", "XNAS.ITCH"),
    "arcx": ("ARCX.PILLAR",),
    "bats": ("BATS.PITCH",),
    "xnys": ("XNYS.PILLAR",),
    "iexg": ("IEXG.TOPS",),
    "edgx": ("EDGX.PITCH",),
}


@dataclass(frozen=True)
class BackfillRequest:
    exchange: str
    write_start_ns: int
    write_end_ns: int
    market_data_root: Path
    staging_root: Path
    repo_root: Path
    binary_dir: Path | None = None
    replay_start_block: int | None = None
    end_block: int | None = None
    seed_checkpoint_path: Path | None = None
    avro_codec: str | None = None
    segment_seconds: int | None = None
    rpc_url: str | None = None
    rpc_timeout_secs: int = 30
    no_warmup: bool = False
    overwrite: bool = False
    skip_finalize: bool = False
    skip_promote: bool = False
    catalog_root: Path | None = None
    remote: str | None = None
    # The colo whose tree `market_data_root` is; uploads go under its prefix.
    colo: str | None = None
    rclone_bin: str = "rclone"
    skip_catalog: bool = False
    skip_upload: bool = False

    def validate(self) -> None:
        definition = EXCHANGES.get(self.exchange.lower())
        if definition is None:
            raise ValueError(f"unsupported exchange: {self.exchange}")
        if self.write_start_ns >= self.write_end_ns:
            raise ValueError("start must be before end")
        if self.rpc_timeout_secs <= 0:
            raise ValueError("rpc_timeout_secs must be positive")
        if self.segment_seconds is not None and self.segment_seconds <= 0:
            raise ValueError("segment_seconds must be positive")
        if (
            definition.block_based
            and self.seed_checkpoint_path is None
            and self.replay_start_block is None
            and not self.no_warmup
        ):
            raise ValueError(
                "backfill needs --seed-checkpoint or --replay-start-block; "
                "use --no-warmup only when an incomplete starting book is acceptable"
            )
        if not definition.block_based:
            block_options = {
                "seed_checkpoint": self.seed_checkpoint_path,
                "replay_start_block": self.replay_start_block,
                "end_block": self.end_block,
                "rpc_url": self.rpc_url,
            }
            used = [name for name, value in block_options.items() if value is not None]
            if used:
                raise ValueError(
                    f"{definition.exchange} backfill is timestamp-based; "
                    f"block/RPC options are not supported: {', '.join(used)}"
                )
        allowed_datasets = DATABENTO_EXCHANGE_DATASETS.get(definition.exchange)
        if allowed_datasets is not None:
            dataset = (
                os.environ.get("DATABENTO_DATASET")
                or os.environ.get("MARKET_DATA_DATASET")
                or "EQUS.MINI"
            ).strip()
            if dataset not in allowed_datasets:
                raise ValueError(
                    f"--exchange {definition.exchange} expects DATABENTO_DATASET in "
                    f"{', '.join(allowed_datasets)}, got {dataset!r}"
                )
        if self.remote is not None and self.catalog_root is None:
            raise ValueError("catalog_root is required when remote upload is configured")
        if self.remote is not None and self.colo is None:
            raise ValueError("colo is required when remote upload is configured")


@dataclass(frozen=True)
class BackfillPlan:
    request: BackfillRequest
    definition: ExchangeBackfillDefinition
    run_root: Path
    staging_market_data_root: Path
    checkpoint_path: Path
    replay_start_block: int | None
    end_block: int | None
    writer_command: tuple[str, ...]
    finalize_command: tuple[str, ...]
    writer_env: dict[str, str]
    warmup_warning: str | None = None

    def to_dict(self) -> JsonObject:
        return {
            "exchange": self.definition.exchange,
            "write_start_ns": self.request.write_start_ns,
            "write_end_ns": self.request.write_end_ns,
            "target_market_data_root": str(self.request.market_data_root),
            "staging_market_data_root": str(self.staging_market_data_root),
            "checkpoint_path": str(self.checkpoint_path),
            "replay_start_block": self.replay_start_block,
            "end_block": self.end_block,
            "writer_command": list(self.writer_command),
            "finalize_command": list(self.finalize_command),
            "writer_env": self.writer_env,
            "writer_finalizes_segments": self.definition.writer_finalizes_segments,
            "warmup_warning": self.warmup_warning,
        }


@dataclass(frozen=True)
class PromotionResult:
    copied: tuple[str, ...]
    skipped_existing: tuple[str, ...]

    def to_dict(self) -> JsonObject:
        return {
            "copied": list(self.copied),
            "skipped_existing": list(self.skipped_existing),
        }


@dataclass(frozen=True)
class BackfillResult:
    plan: BackfillPlan
    writer: subprocess.CompletedProcess[str]
    finalizer: subprocess.CompletedProcess[str] | None
    promotion: PromotionResult | None
    catalog: CatalogBuildSummary | None
    uploaded_actions: int | None

    def to_dict(self) -> JsonObject:
        return {
            "plan": self.plan.to_dict(),
            "writer_returncode": self.writer.returncode,
            "finalizer_returncode": None if self.finalizer is None else self.finalizer.returncode,
            "promotion": None if self.promotion is None else self.promotion.to_dict(),
            "catalog": None if self.catalog is None else self.catalog.to_dict(),
            "uploaded_actions": self.uploaded_actions,
        }


class RpcClient:
    def __init__(
        self,
        url: str,
        timeout_secs: int = 30,
        *,
        user_agent: str | None = None,
    ) -> None:
        self.url = url
        self.timeout_secs = timeout_secs
        self._user_agent = user_agent
        self._block_timestamps: dict[int, int] = {}

    def call(self, method: str, params: list[Any]) -> Any:
        payload = json.dumps(
            {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        ).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        if self._user_agent is not None:
            headers["User-Agent"] = self._user_agent
        request = urllib.request.Request(
            self.url,
            data=payload,
            headers=headers,
            method="POST",
        )
        for attempt in range(6):
            try:
                with urllib.request.urlopen(request, timeout=self.timeout_secs) as response:
                    body = response.read().decode("utf-8")
                break
            except urllib.error.HTTPError as error:
                body = error.read().decode("utf-8", errors="replace")
                if error.code == 429 and attempt < 5:
                    time.sleep(0.5 * (attempt + 1))
                    continue
                raise RuntimeError(f"rpc {method} failed with HTTP {error.code}: {body}") from error
            except urllib.error.URLError as error:
                raise RuntimeError(f"rpc {method} failed: {error}") from error
        else:
            raise RuntimeError(f"rpc {method} failed after retries")

        envelope = json.loads(body)
        if envelope.get("error") is not None:
            error = envelope["error"]
            raise RuntimeError(
                f"rpc {method} returned error {error.get('code')}: {error.get('message')}"
            )
        if "result" not in envelope:
            raise RuntimeError(f"rpc {method} returned no result")
        return envelope["result"]

    def finalized_block_number(self) -> int:
        # The recorders process only finalized blocks, so a backfill can end no
        # later than the finalized head.
        block = self.call("eth_getBlockByNumber", ["finalized", False])
        if block is None:
            raise RuntimeError("rpc returned no finalized block")
        return parse_hex_quantity(block["number"])

    def block_timestamp_ns(self, block_number: int) -> int:
        cached = self._block_timestamps.get(block_number)
        if cached is not None:
            return cached
        block = self.call("eth_getBlockByNumber", [hex_quantity(block_number), False])
        if block is None:
            raise RuntimeError(f"rpc returned no block for {block_number}")
        timestamp_ns = parse_hex_quantity(block["timestamp"]) * NS_PER_SECOND
        self._block_timestamps[block_number] = timestamp_ns
        return timestamp_ns

    def first_block_at_or_after(self, target_ns: int, finalized_head: int) -> int:
        if self.block_timestamp_ns(finalized_head) < target_ns:
            return finalized_head

        lo = 0
        hi = finalized_head
        answer = finalized_head
        while lo <= hi:
            mid = (lo + hi) // 2
            if self.block_timestamp_ns(mid) >= target_ns:
                answer = mid
                hi = mid - 1
            else:
                lo = mid + 1
        return answer


def build_backfill_plan(
    request: BackfillRequest,
    *,
    rpc: RpcClient | None = None,
) -> BackfillPlan:
    request.validate()
    definition = EXCHANGES[request.exchange.lower()]
    repo_root = request.repo_root.resolve()
    run_root = request.staging_root / (
        f"{definition.exchange}-{request.write_start_ns}-{request.write_end_ns}"
    )
    staging_market_data_root = run_root / "market_data"
    checkpoint_path = run_root / "checkpoints" / f"{definition.exchange}.checkpoint.json"

    replay_start_block = request.replay_start_block
    end_block = request.end_block
    warmup_warning = None
    if definition.block_based:
        if replay_start_block is None and request.seed_checkpoint_path is None:
            if not request.no_warmup:
                raise ValueError("unreachable missing warmup validation")
            rpc = rpc or _default_rpc_client(request)
            finalized_head = rpc.finalized_block_number()
            replay_start_block = rpc.first_block_at_or_after(request.write_start_ns, finalized_head)
            warmup_warning = (
                "this plan starts replay at the write start; resting orders created "
                "before that point will be absent"
            )
        if end_block is None:
            rpc = rpc or _default_rpc_client(request)
            finalized_head = rpc.finalized_block_number()
            end_block = rpc.first_block_at_or_after(request.write_end_ns, finalized_head)

    writer_env = _writer_env(
        request=request,
        definition=definition,
        checkpoint_path=checkpoint_path,
        staging_market_data_root=staging_market_data_root,
        replay_start_block=replay_start_block,
        end_block=end_block,
    )
    writer, *writer_args = (
        recorder_command(definition.binary)
        if definition.package == RECORDER_PACKAGE
        else [definition.binary]
    )
    return BackfillPlan(
        request=request,
        definition=definition,
        run_root=run_root,
        staging_market_data_root=staging_market_data_root,
        checkpoint_path=checkpoint_path,
        replay_start_block=replay_start_block,
        end_block=end_block,
        writer_command=_rust_command(
            binary=writer,
            package=definition.package,
            repo_root=repo_root,
            binary_dir=request.binary_dir,
            args=writer_args,
        ),
        finalize_command=_rust_command(
            binary="finalize_market_data_files",
            package=BACKFILL_PACKAGE,
            repo_root=repo_root,
            binary_dir=request.binary_dir,
            args=["--root", str(staging_market_data_root), "--apply"],
        ),
        writer_env=writer_env,
        warmup_warning=warmup_warning,
    )


def execute_backfill_plan(
    plan: BackfillPlan,
    *,
    runner: Runner | None = None,
) -> BackfillResult:
    runner = runner or _run_checked
    plan.staging_market_data_root.mkdir(parents=True, exist_ok=True)
    plan.checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    if plan.request.seed_checkpoint_path is not None:
        shutil.copy2(plan.request.seed_checkpoint_path, plan.checkpoint_path)

    writer_env = os.environ.copy()
    writer_env.update(plan.writer_env)
    writer = runner_with_env(
        runner,
        plan.writer_command,
        writer_env,
        cwd=plan.request.repo_root,
    )

    finalizer = None
    if not plan.request.skip_finalize and not plan.definition.writer_finalizes_segments:
        finalizer = runner_with_env(
            runner,
            plan.finalize_command,
            writer_env,
            cwd=plan.request.repo_root,
        )

    # Refuse an overlap before promoting: a promoted segment stays in the archive.
    upload = None
    if (
        plan.request.remote is not None
        and not plan.request.skip_promote
        and not plan.request.skip_catalog
        and not plan.request.skip_upload
    ):
        upload = _build_staged_upload(plan)

    promotion = None
    if not plan.request.skip_promote:
        promotion = promote_closed_segments(
            staging_market_data_root=plan.staging_market_data_root,
            target_market_data_root=plan.request.market_data_root,
            exchange_subdir=plan.definition.data_subdir,
            overwrite=plan.request.overwrite,
        )

    catalog = None
    uploaded_actions = None
    if not plan.request.skip_catalog and plan.request.catalog_root is not None:
        catalog = build_catalog(
            market_data_root=plan.request.market_data_root,
            catalog_root=plan.request.catalog_root,
            closed_only=True,
        )
        if upload is not None:
            # The store can list more of a day than this run wrote.
            execute_upload_plan(upload, rclone_bin=plan.request.rclone_bin, keep_published=True)
            uploaded_actions = len(upload.actions)

    return BackfillResult(
        plan=plan,
        writer=writer,
        finalizer=finalizer,
        promotion=promotion,
        catalog=catalog,
        uploaded_actions=uploaded_actions,
    )


def _build_staged_upload(plan: BackfillPlan) -> UploadPlan:
    """The upload of the segments this run staged, and no others in the archive.
    Raise if the store lists a segment that overlaps one of them."""
    request = plan.request
    store = ObjectStore.for_colo(request.remote, _upload_colo(request))
    with tempfile.TemporaryDirectory(prefix="monte-backfill-catalog-") as catalog_root:
        summary = build_catalog(
            market_data_root=plan.staging_market_data_root,
            catalog_root=catalog_root,
            closed_only=True,
        )
        if summary.skipped_files:
            raise ValueError(
                f"cannot catalog {summary.skipped_files} staged segments for upload "
                f"in {plan.staging_market_data_root}"
            )
        upload = build_upload_plan(
            market_data_root=plan.staging_market_data_root,
            catalog_root=catalog_root,
            store=store,
        )
    for partition, manifest in upload.manifest_payloads.items():
        manifest["market_data_root"] = str(request.market_data_root)
        remote = read_remote_manifest(store.catalog_path(partition), rclone_bin=request.rclone_bin)
        merge_manifest(remote, manifest)
    return upload


def promote_closed_segments(
    *,
    staging_market_data_root: Path,
    target_market_data_root: Path,
    exchange_subdir: str,
    overwrite: bool = False,
) -> PromotionResult:
    source_root = staging_market_data_root / exchange_subdir
    if not source_root.exists():
        return PromotionResult(copied=(), skipped_existing=())

    sources = sorted(source_root.rglob("*.avro"))
    if exchange_subdir != "phoenix":
        return _publish_segments(sources, staging_market_data_root, target_market_data_root, overwrite)

    # Each run has a separate staging tree. Serialize the interval check
    # and publication across concurrent promotions to this archive.
    import fcntl

    destination = target_market_data_root / exchange_subdir
    destination.mkdir(parents=True, exist_ok=True)
    fd = os.open(destination, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        partitions: dict[Path, set[Path]] = {}
        for source in sources:
            relative = source.relative_to(source_root)
            partition = destination.joinpath(*relative.parts[:2])
            partitions.setdefault(partition, set()).add(destination / relative)
        for partition, incoming in partitions.items():
            paths = incoming.union(partition.rglob("*.avro"))
            previous: tuple[Path, int | None] | None = None
            windows = [
                (window[0], path, window[1]) for path in paths if (window := parse_avro_window(path)) is not None
            ]
            for start, path, end in sorted(windows):
                if previous and (previous[1] is None or start < previous[1]):
                    if path in incoming or previous[0] in incoming:
                        raise FileExistsError(f"overlapping Phoenix segments: {previous[0]} and {path}")
                    if previous[1] is None or (end is not None and previous[1] >= end):
                        continue
                previous = path, end
        return _publish_segments(sources, staging_market_data_root, target_market_data_root, overwrite)
    finally:
        os.close(fd)


def _publish_segments(
    sources: list[Path], staging_market_data_root: Path, target_market_data_root: Path, overwrite: bool
) -> PromotionResult:
    copied: list[str] = []
    skipped_existing: list[str] = []
    for source in sources:
        if not _is_closed_segment(source):
            raise ValueError(f"refusing to promote active segment: {source}")
        relative = source.relative_to(staging_market_data_root)
        target = target_market_data_root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists():
            if filecmp.cmp(source, target, shallow=False):
                skipped_existing.append(str(target))
                continue
            if not overwrite:
                raise FileExistsError(f"target segment already exists with different content: {target}")
        # Overlapping promotions must never write to the same temporary file.
        with tempfile.NamedTemporaryFile(
            dir=target.parent, suffix=".partial", delete=False
        ) as tmp:
            partial = Path(tmp.name)
        try:
            shutil.copy2(source, partial)
            if overwrite:
                partial.replace(target)
            else:
                # A hard link publishes the complete copy only if the name is still free.
                try:
                    os.link(partial, target)
                except FileExistsError:
                    if not filecmp.cmp(partial, target, shallow=False):
                        raise FileExistsError(
                            f"target segment already exists with different content: {target}"
                        ) from None
                    skipped_existing.append(str(target))
                    continue
        finally:
            partial.unlink(missing_ok=True)
        copied.append(str(target))
    return PromotionResult(copied=tuple(copied), skipped_existing=tuple(skipped_existing))


def runner_with_env(
    runner: Runner,
    argv: tuple[str, ...],
    env: dict[str, str],
    cwd: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    if runner is _run_checked:
        completed = subprocess.run(
            list(argv),
            text=True,
            capture_output=True,
            env=env,
            cwd=cwd,
        )
        if completed.stdout:
            print(completed.stdout, end="")
        if completed.stderr:
            print(completed.stderr, end="", file=sys.stderr)
        completed.check_returncode()
        return completed
    return runner(list(argv))


def parse_hex_quantity(value: str) -> int:
    if not isinstance(value, str) or not value.startswith("0x"):
        raise ValueError(f"expected hex quantity, got {value!r}")
    return int(value, 16)


def hex_quantity(value: int) -> str:
    if value < 0:
        raise ValueError("hex quantity must be non-negative")
    return hex(value)


def request_from_args(args: argparse.Namespace) -> BackfillRequest:
    write_start_ns = parse_timestamp_ns(args.start)
    write_end_ns = parse_timestamp_ns(args.end)
    market_data_root = Path(args.market_data_root)
    staging_root = Path(args.staging_root) if args.staging_root else market_data_root.parent / "backfill-staging"
    return BackfillRequest(
        exchange=args.exchange,
        write_start_ns=write_start_ns,
        write_end_ns=write_end_ns,
        market_data_root=market_data_root,
        staging_root=staging_root,
        repo_root=Path(args.repo_root),
        binary_dir=Path(args.binary_dir) if args.binary_dir else None,
        replay_start_block=args.replay_start_block,
        end_block=args.end_block,
        seed_checkpoint_path=Path(args.seed_checkpoint) if args.seed_checkpoint else None,
        avro_codec=args.avro_codec,
        segment_seconds=args.segment_seconds,
        rpc_url=args.rpc_url,
        rpc_timeout_secs=args.rpc_timeout_secs,
        no_warmup=args.no_warmup,
        overwrite=args.overwrite,
        skip_finalize=args.skip_finalize,
        skip_promote=args.skip_promote,
        catalog_root=Path(args.catalog_root) if args.catalog_root else None,
        remote=args.remote,
        colo=args.colo,
        rclone_bin=args.rclone_bin,
        skip_catalog=args.skip_catalog,
        skip_upload=args.skip_upload,
    )


def main(argv: list[str] | None = None) -> int:
    parser = _arg_parser()
    args = parser.parse_args(argv)
    if args.command == "plan":
        plan = build_backfill_plan(request_from_args(args))
        print(json.dumps(plan.to_dict(), indent=2))
        return 0
    if args.command == "run":
        plan = build_backfill_plan(request_from_args(args))
        result = execute_backfill_plan(plan)
        print(json.dumps(result.to_dict(), indent=2))
        return 0
    parser.error("a command is required")
    return 2


def _writer_env(
    *,
    request: BackfillRequest,
    definition: ExchangeBackfillDefinition,
    checkpoint_path: Path,
    staging_market_data_root: Path,
    replay_start_block: int | None,
    end_block: int | None,
) -> dict[str, str]:
    env = {
        "MARKET_DATA_ROOT": str(staging_market_data_root),
        "WRITE_START_NS": str(request.write_start_ns),
        "WRITE_END_NS": str(request.write_end_ns),
    }
    if definition.block_based:
        if end_block is None:
            raise ValueError("block-based backfill requires end_block")
        env["CHECKPOINT_PATH"] = str(checkpoint_path)
        env["END_BLOCK"] = str(end_block)
        if replay_start_block is not None:
            env["START_BLOCK"] = str(replay_start_block)
    if request.avro_codec is not None:
        env["AVRO_CODEC"] = request.avro_codec
    if request.segment_seconds is not None:
        env["SEGMENT_SECONDS"] = str(request.segment_seconds)
    if request.rpc_url is not None:
        env["RPC_URL"] = request.rpc_url
    if definition.archive_root_env is not None:
        env[definition.archive_root_env] = str(request.market_data_root)
    if "MARKET_DATA_SEGMENT_SPOOL" not in os.environ:
        env["MARKET_DATA_SEGMENT_SPOOL"] = "none"
    env.update(definition.extra_env)
    return env


def _rust_command(
    *,
    binary: str,
    package: str,
    repo_root: Path,
    binary_dir: Path | None,
    args: list[str] | None = None,
) -> tuple[str, ...]:
    args = args or []
    if binary_dir is not None:
        return tuple([str(binary_dir / binary), *args])
    # Release, as the production recorders are, so backfilled segments come
    # from the same build as live ones.
    command = [
        "cargo",
        "run",
        "--release",
        "-q",
        "-p",
        package,
        "--bin",
        binary,
    ]
    if args:
        command.extend(["--", *args])
    return tuple(command)


def _default_rpc_client(request: BackfillRequest) -> RpcClient:
    return RpcClient(
        request.rpc_url or os.environ.get("RPC_URL") or "https://rpc.monad.xyz",
        timeout_secs=request.rpc_timeout_secs,
    )


def _is_closed_segment(path: Path) -> bool:
    window = parse_avro_window(path)
    return window is not None and window[1] is not None


def _arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="market-data-backfill",
        description="Run bounded historical market-data backfills.",
    )
    subparsers = parser.add_subparsers(dest="command")
    for name in ("plan", "run"):
        subparser = subparsers.add_parser(name)
        _add_common_args(subparser)
    return parser


def _add_common_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--exchange", choices=sorted(EXCHANGES), required=True)
    parser.add_argument("--start", required=True, help="UTC write start, RFC3339 or ns")
    parser.add_argument("--end", required=True, help="UTC write end, RFC3339 or ns")
    parser.add_argument("--market-data-root", required=True)
    parser.add_argument("--staging-root")
    parser.add_argument("--repo-root", default=".")
    parser.add_argument("--binary-dir")
    parser.add_argument("--replay-start-block", type=int)
    parser.add_argument("--end-block", type=int)
    parser.add_argument("--seed-checkpoint")
    parser.add_argument("--no-warmup", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--skip-finalize", action="store_true")
    parser.add_argument("--skip-promote", action="store_true")
    parser.add_argument("--avro-codec")
    parser.add_argument("--segment-seconds", type=int)
    parser.add_argument("--rpc-url")
    parser.add_argument("--rpc-timeout-secs", type=int, default=30)
    parser.add_argument("--catalog-root")
    parser.add_argument("--remote")
    parser.add_argument(
        "--colo", help="the colo whose tree --market-data-root is; required with --remote"
    )
    parser.add_argument("--rclone-bin", default="rclone")
    parser.add_argument("--skip-catalog", action="store_true")
    parser.add_argument("--skip-upload", action="store_true")


def _upload_colo(request: "BackfillRequest") -> str:
    if request.colo is None:
        raise ValueError("uploading a backfill requires colo")
    return request.colo


if __name__ == "__main__":
    raise SystemExit(main())
