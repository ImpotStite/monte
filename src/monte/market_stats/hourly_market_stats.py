from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
from dataclasses import dataclass
from datetime import date
from functools import partial
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from typing import Any, Mapping, Sequence

from monte.market_data.colo import (
    sibling_catalog_root,
)
from monte.signal_sampling import EndSampler, SignalSamplingSpec
from monte.signal_sampling.historical_research import HistoricalResearchClient, HistoricalResearchConfig
from monte.signals import (
    Aggregate,
    BookField,
    Expression,
    MarketDataCounter,
    PriceForNotional,
    Signal,
    TimeClock,
    TradePacketAccumulatorImpulse,
)
from monte.market_stats._common import (
    DAY_HOURS,
    DEFAULT_CHANNEL,
    HOUR_NS,
    Runner,
    add_remote_args,
    build_remote_stats_command,
    day_start_ns,
    default_catalog_root,
    default_market_data_root,
    discover_instruments,
    float_to_text,
    normalize_instrument,
    optional_number_to_text,
    parse_date_arg,
    rounded_optional,
    run_remote_command,
    safe_name,
)

JsonObject = dict[str, Any]
DEFAULT_SAMPLE_INTERVAL_MS = 60_000
# Replay starts this long before each hour, so its first clock sample has a
# book; a fresh replay has none until data arrives.
DEFAULT_WARMUP_SECONDS = 900
# One segment window, fetched before the first replay so it can seed its book.
SEED_WINDOW_NS = 900 * 1_000_000_000
DEFAULT_JOBS = 4
TARGET_NOTIONALS = (100, 1_000, 10_000, 25_000, 50_000, 100_000)
SPREAD_BPS_EXPRESSION = "(s1-s0)/((s1+s0)/2)*10000"
MIDPOINT_EXPRESSION = "(s0+s1)/2"
# Enough of signal_sampling's stderr to show the error and the file it names.
FAILURE_DETAIL_CHARS = 2_000


@dataclass(frozen=True)
class HourlyMarketStatsRow:
    instrument: str
    date: date
    hour: int
    trade_count: int
    base_volume: float
    notional: float
    buy_notional: float
    sell_notional: float
    avg_bbo_spread_bps: float | None
    spread_bps_100: float | None
    spread_bps_1000: float | None
    spread_bps_10000: float | None
    spread_bps_25000: float | None
    spread_bps_50000: float | None
    spread_bps_100000: float | None
    start_price: float | None
    min_trade_price: float | None
    max_trade_price: float | None
    packet_count: int
    update_count: int

    def to_dict(
        self,
        *,
        volume_decimals: int | None = None,
        spread_decimals: int | None = None,
        bps_decimals: int | None = None,
        price_decimals: int | None = None,
    ) -> JsonObject:
        return {
            "instrument": self.instrument,
            "date": self.date.isoformat(),
            "hour": self.hour,
            "trade_count": self.trade_count,
            "base_volume": rounded_optional(self.base_volume, volume_decimals),
            "notional": rounded_optional(self.notional, volume_decimals),
            "buy_notional": rounded_optional(self.buy_notional, volume_decimals),
            "sell_notional": rounded_optional(self.sell_notional, volume_decimals),
            "avg_bbo_spread_bps": rounded_optional(
                self.avg_bbo_spread_bps, bps_decimals
            ),
            "spread_bps_100": rounded_optional(self.spread_bps_100, bps_decimals),
            "spread_bps_1000": rounded_optional(self.spread_bps_1000, bps_decimals),
            "spread_bps_10000": rounded_optional(self.spread_bps_10000, bps_decimals),
            "spread_bps_25000": rounded_optional(self.spread_bps_25000, bps_decimals),
            "spread_bps_50000": rounded_optional(self.spread_bps_50000, bps_decimals),
            "spread_bps_100000": rounded_optional(
                self.spread_bps_100000, bps_decimals
            ),
            "start_price": rounded_optional(self.start_price, price_decimals),
            "min_trade_price": rounded_optional(self.min_trade_price, price_decimals),
            "max_trade_price": rounded_optional(self.max_trade_price, price_decimals),
            "packet_count": self.packet_count,
            "update_count": self.update_count,
        }


@dataclass(frozen=True)
class InstrumentStatsFailure:
    instrument: str
    error: str
    hour: int | None = None


@dataclass(frozen=True)
class DailyHourlyMarketStatsResult:
    date: date
    start_ns: int
    end_ns: int
    instruments: tuple[str, ...]
    rows: tuple[HourlyMarketStatsRow, ...]
    # Instruments (`hour` is None) and instrument-hours skipped under
    # `keep_going`; their rows are absent.
    failures: tuple[InstrumentStatsFailure, ...] = ()

    def to_dict(
        self,
        *,
        volume_decimals: int | None = None,
        spread_decimals: int | None = None,
        bps_decimals: int | None = None,
        price_decimals: int | None = None,
    ) -> JsonObject:
        return {
            "date": self.date.isoformat(),
            "start_ns": self.start_ns,
            "end_ns": self.end_ns,
            "instrument_count": len(self.instruments),
            "instruments": list(self.instruments),
            "failures": [
                {"instrument": failure.instrument, "hour": failure.hour, "error": failure.error}
                for failure in self.failures
            ],
            "hourly": [
                row.to_dict(
                    volume_decimals=volume_decimals,
                    spread_decimals=spread_decimals,
                    bps_decimals=bps_decimals,
                    price_decimals=price_decimals,
                )
                for row in self.rows
            ],
        }


# Each hour's statistic, in output order, and how its signal computes it.
STAT_NAMES = (
    "trade_count",
    "base_volume",
    "notional",
    "buy_notional",
    "sell_notional",
    "avg_bbo_spread_bps",
    *(f"spread_bps_{target}" for target in TARGET_NOTIONALS),
    "start_price",
    "min_trade_price",
    "max_trade_price",
    "packet_count",
    "update_count",
)


def market_stats_signals(
    *, instrument: str, start_ns: int, sample_interval_ms: int
) -> dict[str, Aggregate]:
    """One `Aggregate` per statistic, counting from `start_ns`.

    Trade statistics sum or bound each packet's trades. Spreads and the start
    price sample on a `TimeClock` every `sample_interval_ms`; spreads are in
    basis points.
    """
    clock = TimeClock(sample_interval_ms / 1000)
    bid = BookField(instrument, "bid", "price", 0)
    ask = BookField(instrument, "ask", "price", 0)

    def window(signal: Signal, mode: str, sample_signal: Signal | None = None) -> Aggregate:
        return Aggregate(signal, mode, sample_signal, start_ns=start_ns)

    def packet(attr: str) -> TradePacketAccumulatorImpulse:
        return TradePacketAccumulatorImpulse(instrument, attr)

    def spread_bps(bid_signal: Signal, ask_signal: Signal) -> Aggregate:
        return window(Expression(SPREAD_BPS_EXPRESSION, [bid_signal, ask_signal]), "mean", clock)

    signals = {
        "trade_count": window(packet("count"), "sum"),
        "base_volume": window(packet("quantity"), "sum"),
        "notional": window(packet("notional"), "sum"),
        "buy_notional": window(packet("buy_notional"), "sum"),
        "sell_notional": window(packet("sell_notional"), "sum"),
        "avg_bbo_spread_bps": spread_bps(bid, ask),
        **{
            f"spread_bps_{target}": spread_bps(
                PriceForNotional(
                    instrument=instrument,
                    target_notional=target,
                    metric="bid",
                    invalid_if_out_of_size=True,
                ),
                PriceForNotional(
                    instrument=instrument,
                    target_notional=target,
                    metric="ask",
                    invalid_if_out_of_size=True,
                ),
            )
            for target in TARGET_NOTIONALS
        },
        "start_price": window(Expression(MIDPOINT_EXPRESSION, [bid, ask]), "first", clock),
        "min_trade_price": window(packet("min_price"), "min"),
        "max_trade_price": window(packet("max_price"), "max"),
        "packet_count": window(MarketDataCounter(instrument, "packets"), "delta"),
        "update_count": window(MarketDataCounter(instrument, "updates"), "delta"),
    }
    assert tuple(signals) == STAT_NAMES
    return signals


def market_stats_signal_sampling_spec(
    *,
    start_ns: int,
    end_ns: int,
    warmup_ns: int,
    output_path: str | Path,
    signals: Mapping[str, Aggregate],
) -> SignalSamplingSpec:
    """One `EndSampler` row holding the window's statistics.

    Replay starts `warmup_ns` early so the book is built by the window's first
    clock sample; the `Aggregate`s leave the warmup out.
    """
    return SignalSamplingSpec(
        signals=list(signals.values()),
        output_signals=list(signals.values()),
        samplers=[EndSampler()],
        init_ts=start_ns - warmup_ns,
        start_ts=start_ns,
        end_ts=end_ns,
        output_path=output_path,
        output_format="csv",
        # The depth spreads walk as far as each notional needs.
        feed_settings={
            instrument: {"max_book_depth_bps": 0}
            for signal in signals.values()
            for instrument in signal.required_instruments
        },
    )


def compute_daily_hourly_market_stats(
    *,
    day: date,
    instruments: Sequence[str] | None = None,
    market_data_root: str | Path,
    catalog_root: str | Path | None = None,
    remote: str | None = None,
    colo: str,
    signal_sampling_binary_path: str | Path | Sequence[str | Path] | None = None,
    fetch: bool = False,
    refresh_manifest: bool = False,
    fetch_runner: Runner | None = None,
    sample_interval_ms: int = DEFAULT_SAMPLE_INTERVAL_MS,
    warmup_seconds: int = DEFAULT_WARMUP_SECONDS,
    jobs: int = DEFAULT_JOBS,
    keep_going: bool = False,
) -> DailyHourlyMarketStatsResult:
    """Replay each instrument-hour on its own, `jobs` at a time.

    Each replay writes one row, so nothing larger than that is ever on disk.
    """
    if sample_interval_ms <= 0:
        raise ValueError("sample_interval_ms must be positive")
    if warmup_seconds < 0:
        raise ValueError("warmup_seconds must not be negative")
    if jobs <= 0:
        raise ValueError("jobs must be positive")
    market_data_root = Path(market_data_root)
    catalog_root_path = Path(catalog_root) if catalog_root is not None else None
    selected_instruments = tuple(
        normalize_instrument(instrument)
        for instrument in (
            instruments
            if instruments
            else discover_instruments(catalog_root_path, day, channel=DEFAULT_CHANNEL)
        )
    )
    if not selected_instruments:
        raise ValueError(
            "no instruments provided or discovered; pass --instrument or --catalog-root"
        )

    start_ns = day_start_ns(day)
    end_ns = start_ns + DAY_HOURS * HOUR_NS
    warmup_ns = warmup_seconds * 1_000_000_000
    client = HistoricalResearchClient(
        HistoricalResearchConfig(
            colo=colo,
            market_data_root=market_data_root,
            catalog_root=catalog_root_path or sibling_catalog_root(market_data_root, colo),
            remote=remote,
            signal_sampling_binary_path=signal_sampling_binary_path,
        )
    )
    failures: list[InstrumentStatsFailure] = []
    if fetch:
        # One fetch covers every hour's replay, warmup included. The warmup
        # reaches into the previous day, so fetch only the segments that
        # overlap the replays, not that whole day: about as much again. One
        # more window before the first replay holds the book image that seeds
        # it, which an on-chain recorder writes just after a minute boundary.
        fetch_start_ns = start_ns - warmup_ns - SEED_WINDOW_NS
        for instrument in selected_instruments:
            prefetch = partial(
                client.prefetch,
                [instrument],
                execute=True,
                refresh_manifest=refresh_manifest,
                runner=fetch_runner,
                segment_window_start=fetch_start_ns,
                segment_window_end=end_ns,
            )
            try:
                # A market's first day has no day before it to warm up on.
                prefetch(start=fetch_start_ns, end=start_ns, ignore_missing_manifest=True)
                prefetch(start=start_ns, end=end_ns)
                # A failed manifest export looks the same as a first day from
                # here, so log it either way.
                day_before = client.partitions_for_range(
                    [instrument], start=fetch_start_ns, end=start_ns
                )[-1]
                if not (Path(client.config.catalog_root) / day_before / "manifest.json").exists():
                    print(
                        f"hourly-market-stats: no manifest for {day_before}; "
                        f"{instrument} starts the day without warmup",
                        file=sys.stderr,
                    )
            except Exception as error:
                if not keep_going:
                    raise
                failures.append(
                    InstrumentStatsFailure(
                        instrument, f"{instrument} fetch: {failure_detail(error)}"
                    )
                )

    unfetched = {failure.instrument for failure in failures}
    tasks = [
        (instrument, hour)
        for instrument in selected_instruments
        if instrument not in unfetched
        for hour in range(DAY_HOURS)
    ]
    rows: dict[tuple[str, int], HourlyMarketStatsRow] = {}
    with (
        tempfile.TemporaryDirectory(prefix="monte-hourly-market-stats-") as tmpdir,
        ThreadPoolExecutor(max_workers=jobs) as executor,
    ):
        futures = {
            executor.submit(
                compute_hour,
                client=client,
                instrument=instrument,
                day=day,
                hour=hour,
                warmup_ns=warmup_ns,
                sample_interval_ms=sample_interval_ms,
                output_path=Path(tmpdir) / f"{safe_name(instrument)}-{hour:02d}.csv",
            ): (instrument, hour)
            for instrument, hour in tasks
        }
        for future in as_completed(futures):
            instrument, hour = futures[future]
            try:
                rows[(instrument, hour)] = future.result()
            except Exception as error:
                if not keep_going:
                    for pending in futures:
                        pending.cancel()
                    raise
                failures.append(
                    InstrumentStatsFailure(
                        instrument, f"{instrument} hour {hour}: {failure_detail(error)}", hour
                    )
                )

    return DailyHourlyMarketStatsResult(
        date=day,
        start_ns=start_ns,
        end_ns=end_ns,
        instruments=selected_instruments,
        rows=tuple(rows[task] for task in tasks if task in rows),
        failures=tuple(sorted(failures, key=lambda failure: (failure.instrument, failure.hour))),
    )


def compute_hour(
    *,
    client: HistoricalResearchClient,
    instrument: str,
    day: date,
    hour: int,
    warmup_ns: int,
    sample_interval_ms: int,
    output_path: Path,
) -> HourlyMarketStatsRow:
    start_ns = day_start_ns(day) + hour * HOUR_NS
    signals = market_stats_signals(
        instrument=instrument, start_ns=start_ns, sample_interval_ms=sample_interval_ms
    )
    spec = market_stats_signal_sampling_spec(
        start_ns=start_ns,
        end_ns=start_ns + HOUR_NS,
        warmup_ns=warmup_ns,
        output_path=output_path,
        signals=signals,
    )
    try:
        client.sample_signals(spec, output_path=output_path, fetch=False)
        return hourly_row(output_path, instrument=instrument, day=day, hour=hour, signals=signals)
    finally:
        output_path.unlink(missing_ok=True)


def hourly_row(
    path: str | Path,
    *,
    instrument: str,
    day: date,
    hour: int,
    signals: Mapping[str, Signal],
) -> HourlyMarketStatsRow:
    """The statistics in an hour's single `EndSampler` row."""
    with Path(path).open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    if len(rows) != 1:
        raise ValueError(f"expected one EndSampler row in {path}, got {len(rows)}")
    row = rows[0]

    def number(name: str) -> float | None:
        raw = row[signals[name].id]
        return float(raw) if raw else None

    def total(name: str) -> float:
        return number(name) or 0.0

    return HourlyMarketStatsRow(
        instrument=instrument,
        date=day,
        hour=hour,
        trade_count=round(total("trade_count")),
        base_volume=total("base_volume"),
        notional=total("notional"),
        buy_notional=total("buy_notional"),
        sell_notional=total("sell_notional"),
        avg_bbo_spread_bps=number("avg_bbo_spread_bps"),
        spread_bps_100=number("spread_bps_100"),
        spread_bps_1000=number("spread_bps_1000"),
        spread_bps_10000=number("spread_bps_10000"),
        spread_bps_25000=number("spread_bps_25000"),
        spread_bps_50000=number("spread_bps_50000"),
        spread_bps_100000=number("spread_bps_100000"),
        start_price=number("start_price"),
        min_trade_price=number("min_trade_price"),
        max_trade_price=number("max_trade_price"),
        packet_count=round(total("packet_count")),
        update_count=round(total("update_count")),
    )


def failure_detail(error: BaseException) -> str:
    """The error with signal_sampling's stderr, which names the file it rejected.

    `check=True` keeps that output on the exception but out of its message,
    so a traceback alone does not say why the replay failed.
    """
    if not isinstance(error, subprocess.CalledProcessError):
        return str(error)
    output = (error.stderr or error.stdout or "").strip()
    if not output:
        return str(error)
    return f"{error}\n{output[-FAILURE_DETAIL_CHARS:]}"


def render_csv(
    result: DailyHourlyMarketStatsResult,
    *,
    volume_decimals: int | None,
    spread_decimals: int | None,
    bps_decimals: int | None,
    price_decimals: int | None,
) -> str:
    def price_text(value: float | None) -> str:
        if price_decimals is None or price_decimals < 0:
            # The shared formatter limits unrounded values to 12 significant digits.
            return "" if value is None else str(value)
        return optional_number_to_text(value, decimals=price_decimals)

    lines = [
        "instrument,date,hour,trade_count,base_volume,notional,buy_notional,sell_notional,avg_bbo_spread_bps,spread_bps_100,spread_bps_1000,spread_bps_10000,spread_bps_25000,spread_bps_50000,spread_bps_100000,start_price,min_trade_price,max_trade_price,packet_count,update_count"
    ]
    for row in result.rows:
        lines.append(
            ",".join(
                [
                    row.instrument,
                    row.date.isoformat(),
                    str(row.hour),
                    str(row.trade_count),
                    float_to_text(row.base_volume, volume_decimals=volume_decimals),
                    float_to_text(row.notional, volume_decimals=volume_decimals),
                    float_to_text(row.buy_notional, volume_decimals=volume_decimals),
                    float_to_text(row.sell_notional, volume_decimals=volume_decimals),
                    optional_number_to_text(
                        row.avg_bbo_spread_bps,
                        decimals=bps_decimals,
                    ),
                    optional_number_to_text(
                        row.spread_bps_100,
                        decimals=bps_decimals,
                    ),
                    optional_number_to_text(
                        row.spread_bps_1000,
                        decimals=bps_decimals,
                    ),
                    optional_number_to_text(
                        row.spread_bps_10000,
                        decimals=bps_decimals,
                    ),
                    optional_number_to_text(
                        row.spread_bps_25000,
                        decimals=bps_decimals,
                    ),
                    optional_number_to_text(
                        row.spread_bps_50000,
                        decimals=bps_decimals,
                    ),
                    optional_number_to_text(
                        row.spread_bps_100000,
                        decimals=bps_decimals,
                    ),
                    price_text(row.start_price),
                    price_text(row.min_trade_price),
                    price_text(row.max_trade_price),
                    str(row.packet_count),
                    str(row.update_count),
                ]
            )
        )
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    args = arg_parser().parse_args(argv)
    args.market_data_root = args.market_data_root or default_market_data_root(args.colo)
    args.catalog_root = args.catalog_root or default_catalog_root(args.colo)
    day = parse_date_arg(args.date)
    if args.remote_host:
        return run_remote(args, day)

    try:
        result = compute_daily_hourly_market_stats(
            day=day,
            instruments=args.instrument,
            market_data_root=args.market_data_root,
            catalog_root=args.catalog_root,
            remote=args.remote,
            colo=args.colo,
            signal_sampling_binary_path=args.signal_sampling_binary,
            fetch=args.fetch,
            refresh_manifest=args.refresh_manifest,
            sample_interval_ms=args.sample_interval_ms,
            warmup_seconds=args.warmup_seconds,
            jobs=args.jobs,
            keep_going=args.keep_going,
        )
    except subprocess.CalledProcessError as error:
        print(f"hourly-market-stats: {failure_detail(error)}", file=sys.stderr)
        return error.returncode or 1
    output = (
        render_csv(
            result,
            volume_decimals=args.volume_decimals,
            spread_decimals=args.spread_decimals,
            bps_decimals=args.bps_decimals,
            price_decimals=args.price_decimals,
        )
        if args.format == "csv"
        else f"{json.dumps(result.to_dict(volume_decimals=args.volume_decimals, spread_decimals=args.spread_decimals, bps_decimals=args.bps_decimals, price_decimals=args.price_decimals), indent=2, sort_keys=True)}\n"
    )
    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(output, encoding="utf-8")
    else:
        print(output, end="")
    # The rows that did compute are written above; a nonzero exit still marks
    # the day incomplete for whoever runs this.
    for failure in result.failures:
        print(f"hourly-market-stats: skipped {failure.error}", file=sys.stderr)
    return 1 if result.failures else 0


def arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="hourly-market-stats",
        description=(
            "Compute hourly market statistics by running one signal sampling job per "
            "instrument-hour, each writing that hour's statistics as one row."
        ),
    )
    parser.add_argument(
        "--date",
        help="UTC date to compute, YYYY-MM-DD. Defaults to yesterday UTC.",
    )
    parser.add_argument(
        "--instrument",
        action="append",
        help=(
            "instrument to compute, e.g. KURU2.MONUSDC. Repeat for multiple; "
            "if omitted, instruments are discovered from catalog manifests."
        ),
    )
    parser.add_argument(
        "--sample-interval-ms",
        type=int,
        default=DEFAULT_SAMPLE_INTERVAL_MS,
        help="TimeClock interval for spread and start-price samples; defaults to 60000",
    )
    parser.add_argument(
        "--warmup-seconds",
        type=int,
        default=DEFAULT_WARMUP_SECONDS,
        help=(
            "replay this long before each hour so its first samples have a book; "
            f"defaults to {DEFAULT_WARMUP_SECONDS}"
        ),
    )
    parser.add_argument(
        "--jobs",
        type=int,
        default=DEFAULT_JOBS,
        help=f"instrument-hours to replay at once; defaults to {DEFAULT_JOBS}",
    )
    parser.add_argument(
        "--market-data-root",
        help="the colo's local market data tree; defaults to $MARKET_DATA_ROOT or /data/market_data/{colo}",
    )
    parser.add_argument(
        "--catalog-root",
        help="the colo's catalog tree, for instrument discovery and prefetch; defaults to $CATALOG_ROOT or /data/monte-catalog/{colo}",
    )
    parser.add_argument("--remote", help="rclone remote, e.g. hetzner:your-bucket-name")
    parser.add_argument(
        "--colo", required=True, help="the colo whose recordings to replay"
    )
    parser.add_argument(
        "--signal-sampling-binary",
        help="optional signal_sampling binary path; defaults to the repo build path",
    )
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="prefetch required market-data partitions before running signal_sampling",
    )
    parser.add_argument(
        "--refresh-manifest",
        action="store_true",
        help="refresh object-store manifests during prefetch",
    )
    parser.add_argument(
        "--keep-going",
        action="store_true",
        help=(
            "skip an instrument whose fetch fails or an instrument-hour whose replay fails, "
            "write the others, and exit 1; without it the first failure aborts the whole day"
        ),
    )
    parser.add_argument("--output", help="write results to this file instead of stdout")
    parser.add_argument("--format", choices=["json", "csv"], default="json")
    parser.add_argument("--volume-decimals", type=int, default=8)
    parser.add_argument("--spread-decimals", type=int, default=8)
    parser.add_argument("--bps-decimals", type=int, default=2)
    parser.add_argument(
        "--price-decimals",
        type=int,
        default=-1,
        help="round prices to this many decimals; negative keeps them as traded",
    )
    add_remote_args(parser, job_label="stats")
    return parser


def run_remote(args: argparse.Namespace, day: date) -> int:
    return run_remote_command(
        remote_hourly_market_stats_command(args, day),
        output_path=args.output,
        allow_partial=args.keep_going,
    )


def remote_hourly_market_stats_command(args: argparse.Namespace, day: date) -> list[str]:
    trailing_args: list[str] = []
    if args.keep_going:
        trailing_args.append("--keep-going")
    if args.warmup_seconds != DEFAULT_WARMUP_SECONDS:
        trailing_args.extend(["--warmup-seconds", str(args.warmup_seconds)])
    if args.jobs != DEFAULT_JOBS:
        trailing_args.extend(["--jobs", str(args.jobs)])
    return build_remote_stats_command(
        args,
        day,
        script="scripts/market_data/hourly_market_stats.py",
        extra_args=(
            "--sample-interval-ms",
            str(args.sample_interval_ms),
            "--volume-decimals",
            str(args.volume_decimals),
            "--spread-decimals",
            str(args.spread_decimals),
            "--bps-decimals",
            str(args.bps_decimals),
            "--price-decimals",
            str(args.price_decimals),
        ),
        trailing_args=trailing_args,
    )


if __name__ == "__main__":
    raise SystemExit(main())
