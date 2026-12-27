from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass
from datetime import date
import json
import math
from pathlib import Path
import tempfile
from typing import Any, Sequence

from monte.market_data.colo import (
    sibling_catalog_root,
)
from monte.signal_sampling import ClockSampler, SignalSamplingSpec
from monte.signal_sampling.historical_research import HistoricalResearchClient, HistoricalResearchConfig
from monte.signals import Expression, PriceForSize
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
    hour_start_iso,
    normalize_instrument,
    ns_to_iso,
    optional_number_to_text,
    parse_date_arg,
    rounded_optional,
    run_remote_command,
    safe_name,
)

JsonObject = dict[str, Any]
DEFAULT_LOT_SIZE = 10_000
DEFAULT_SAMPLE_INTERVAL_MS = 60_000
SPREAD_EXPRESSION = "(s1-s0)/((s1+s0)/2)"


@dataclass(frozen=True)
class HourlySpreadRow:
    instrument: str
    lot_size: int | float
    hour_start_ns: int
    hour_start: str
    sample_count: int
    average_spread: float | None

    def to_dict(self, *, spread_decimals: int | None = None) -> JsonObject:
        return {
            "instrument": self.instrument,
            "lot_size": self.lot_size,
            "hour_start_ns": self.hour_start_ns,
            "hour_start": self.hour_start,
            "sample_count": self.sample_count,
            "average_spread": rounded_spread(self.average_spread, spread_decimals),
        }


@dataclass(frozen=True)
class InstrumentSpreadSummary:
    instrument: str
    lot_size: int | float
    sample_count: int
    average_spread: float | None

    def to_dict(self, *, spread_decimals: int | None = None) -> JsonObject:
        return {
            "instrument": self.instrument,
            "lot_size": self.lot_size,
            "sample_count": self.sample_count,
            "average_spread": rounded_spread(self.average_spread, spread_decimals),
        }


@dataclass(frozen=True)
class DailyHourlySpreadResult:
    date: date
    start_ns: int
    end_ns: int
    instruments: tuple[str, ...]
    lot_size: int | float
    sample_interval_ms: int
    rows: tuple[HourlySpreadRow, ...]

    @property
    def daily(self) -> tuple[InstrumentSpreadSummary, ...]:
        summaries = []
        for instrument in self.instruments:
            rows = [row for row in self.rows if row.instrument == instrument]
            sample_count = sum(row.sample_count for row in rows)
            spread_sum = sum(
                (row.average_spread or 0.0) * row.sample_count
                for row in rows
                if row.average_spread is not None
            )
            summaries.append(
                InstrumentSpreadSummary(
                    instrument=instrument,
                    lot_size=self.lot_size,
                    sample_count=sample_count,
                    average_spread=(
                        spread_sum / sample_count if sample_count > 0 else None
                    ),
                )
            )
        return tuple(summaries)

    def to_dict(self, *, spread_decimals: int | None = None) -> JsonObject:
        return {
            "date": self.date.isoformat(),
            "start_ns": self.start_ns,
            "end_ns": self.end_ns,
            "start": ns_to_iso(self.start_ns),
            "end": ns_to_iso(self.end_ns),
            "instrument_count": len(self.instruments),
            "instruments": list(self.instruments),
            "lot_size": self.lot_size,
            "sample_interval_ms": self.sample_interval_ms,
            "daily": [
                summary.to_dict(spread_decimals=spread_decimals)
                for summary in self.daily
            ],
            "hourly": [
                row.to_dict(spread_decimals=spread_decimals) for row in self.rows
            ],
        }


def compute_daily_hourly_spread(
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
    lot_size: int | float = DEFAULT_LOT_SIZE,
    sample_interval_ms: int = DEFAULT_SAMPLE_INTERVAL_MS,
) -> DailyHourlySpreadResult:
    if sample_interval_ms <= 0:
        raise ValueError("sample_interval_ms must be positive")
    lot_size = normalized_lot_size(lot_size)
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
    client = HistoricalResearchClient(
        HistoricalResearchConfig(
            colo=colo,
            market_data_root=market_data_root,
            catalog_root=catalog_root_path or sibling_catalog_root(market_data_root, colo),
            remote=remote,
            signal_sampling_binary_path=signal_sampling_binary_path,
        )
    )

    rows: list[HourlySpreadRow] = []
    with tempfile.TemporaryDirectory(prefix="monte-hourly-spread-") as tmpdir:
        tmpdir_path = Path(tmpdir)
        for instrument in selected_instruments:
            output_path = tmpdir_path / f"{safe_name(instrument)}.csv"
            bid, ask, spread = lot_spread_signals(
                instrument=instrument,
                lot_size=lot_size,
            )
            spec = spread_signal_sampling_spec(
                instrument=instrument,
                start_ns=start_ns,
                end_ns=end_ns,
                output_path=output_path,
                lot_size=lot_size,
                sample_interval_ms=sample_interval_ms,
                bid=bid,
                ask=ask,
                spread=spread,
            )
            client.sample_signals(
                spec,
                output_path=output_path,
                fetch=fetch,
                refresh_manifest=refresh_manifest,
                fetch_runner=fetch_runner,
            )
            rows.extend(
                aggregate_sampling_csv(
                    output_path,
                    instrument=instrument,
                    day=day,
                    start_ns=start_ns,
                    lot_size=lot_size,
                    spread_column=spread.id,
                )
            )

    return DailyHourlySpreadResult(
        date=day,
        start_ns=start_ns,
        end_ns=end_ns,
        instruments=selected_instruments,
        lot_size=lot_size,
        sample_interval_ms=sample_interval_ms,
        rows=tuple(rows),
    )


def lot_spread_signals(
    *,
    instrument: str,
    lot_size: int | float,
) -> tuple[PriceForSize, PriceForSize, Expression]:
    bid = PriceForSize(instrument=instrument, target_qty=lot_size, metric="bid")
    ask = PriceForSize(instrument=instrument, target_qty=lot_size, metric="ask")
    spread = Expression(SPREAD_EXPRESSION, [bid, ask])
    return bid, ask, spread


def spread_signal_sampling_spec(
    *,
    instrument: str,
    start_ns: int,
    end_ns: int,
    output_path: str | Path,
    lot_size: int | float = DEFAULT_LOT_SIZE,
    sample_interval_ms: int = DEFAULT_SAMPLE_INTERVAL_MS,
    bid: PriceForSize | None = None,
    ask: PriceForSize | None = None,
    spread: Expression | None = None,
) -> SignalSamplingSpec:
    if spread is None:
        bid, ask, spread = lot_spread_signals(
            instrument=instrument,
            lot_size=lot_size,
        )
    else:
        if bid is None or ask is None:
            raise ValueError("bid and ask must be provided with spread")
    return SignalSamplingSpec(
        signals=[bid, ask, spread],
        output_signals=[spread],
        samplers=[ClockSampler(sample_interval_ms)],
        init_ts=start_ns,
        start_ts=start_ns,
        end_ts=end_ns,
        output_path=output_path,
        output_format="csv",
        # The spread walks as far as `lot_size` needs.
        feed_settings={instrument: {"max_book_depth_bps": 0}},
    )


def aggregate_sampling_csv(
    path: str | Path,
    *,
    instrument: str,
    day: date,
    start_ns: int,
    lot_size: int | float,
    spread_column: str,
) -> list[HourlySpreadRow]:
    buckets = [
        {"sample_count": 0, "spread_sum": 0.0}
        for _ in range(DAY_HOURS)
    ]
    with Path(path).open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            timestamp_raw = row.get("timestamp")
            spread_raw = row.get(spread_column)
            if not timestamp_raw or not spread_raw:
                continue
            timestamp_ns = int(timestamp_raw)
            bucket_index = (timestamp_ns - start_ns) // HOUR_NS
            if bucket_index < 0 or bucket_index >= DAY_HOURS:
                continue
            spread = float(spread_raw)
            bucket = buckets[int(bucket_index)]
            bucket["sample_count"] += 1
            bucket["spread_sum"] += spread

    return [
        HourlySpreadRow(
            instrument=instrument,
            lot_size=lot_size,
            hour_start_ns=start_ns + hour * HOUR_NS,
            hour_start=hour_start_iso(day, hour),
            sample_count=int(bucket["sample_count"]),
            average_spread=(
                float(bucket["spread_sum"]) / int(bucket["sample_count"])
                if int(bucket["sample_count"]) > 0
                else None
            ),
        )
        for hour, bucket in enumerate(buckets)
    ]


def render_csv(result: DailyHourlySpreadResult, *, spread_decimals: int | None) -> str:
    lines = [
        "date,hour_start,hour_start_ns,instrument,lot_size,sample_count,average_spread"
    ]
    for row in result.rows:
        lines.append(
            ",".join(
                [
                    result.date.isoformat(),
                    row.hour_start,
                    str(row.hour_start_ns),
                    row.instrument,
                    number_to_text(row.lot_size),
                    str(row.sample_count),
                    optional_float_to_text(
                        row.average_spread,
                        spread_decimals=spread_decimals,
                    ),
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

    result = compute_daily_hourly_spread(
        day=day,
        instruments=args.instrument,
        market_data_root=args.market_data_root,
        catalog_root=args.catalog_root,
        remote=args.remote,
        colo=args.colo,
        signal_sampling_binary_path=args.signal_sampling_binary,
        fetch=args.fetch,
        refresh_manifest=args.refresh_manifest,
        lot_size=args.lot_size,
        sample_interval_ms=args.sample_interval_ms,
    )
    output = (
        render_csv(result, spread_decimals=args.spread_decimals)
        if args.format == "csv"
        else f"{json.dumps(result.to_dict(spread_decimals=args.spread_decimals), indent=2, sort_keys=True)}\n"
    )
    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(output, encoding="utf-8")
    else:
        print(output, end="")
    return 0


def arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="hourly-spread",
        description=(
            "Compute hourly average lot-size spread by running signal sampling over "
            "bid/ask PriceForSize signals sampled by ClockSampler."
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
            "instrument to compute, e.g. COINBASE.MONUSD. Repeat for multiple; "
            "if omitted, instruments are discovered from catalog manifests."
        ),
    )
    parser.add_argument(
        "--lot-size",
        type=float,
        default=DEFAULT_LOT_SIZE,
        help="base quantity to walk on each side; defaults to 10000",
    )
    parser.add_argument(
        "--sample-interval-ms",
        type=int,
        default=DEFAULT_SAMPLE_INTERVAL_MS,
        help="ClockSampler interval in milliseconds; defaults to 60000",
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
    parser.add_argument("--output", help="write results to this file instead of stdout")
    parser.add_argument("--format", choices=["json", "csv"], default="json")
    parser.add_argument(
        "--spread-decimals",
        type=int,
        default=8,
        help="decimal places for printed average_spread; use -1 for unrounded",
    )
    add_remote_args(parser, job_label="spread")
    return parser


def run_remote(args: argparse.Namespace, day: date) -> int:
    return run_remote_command(
        remote_hourly_spread_command(args, day),
        output_path=args.output,
    )


def remote_hourly_spread_command(args: argparse.Namespace, day: date) -> list[str]:
    return build_remote_stats_command(
        args,
        day,
        script="scripts/market_data/hourly_spread.py",
        extra_args=(
            "--lot-size",
            number_to_text(args.lot_size),
            "--sample-interval-ms",
            str(args.sample_interval_ms),
            "--spread-decimals",
            str(args.spread_decimals),
        ),
    )


def normalized_lot_size(value: int | float) -> int | float:
    numeric = float(value)
    if numeric <= 0 or not math.isfinite(numeric):
        raise ValueError("lot_size must be positive and finite")
    if numeric.is_integer():
        return int(numeric)
    return numeric


def rounded_spread(
    value: float | None,
    spread_decimals: int | None,
) -> float | int | None:
    return rounded_optional(value, spread_decimals)


def optional_float_to_text(
    value: float | None,
    *,
    spread_decimals: int | None,
) -> str:
    return optional_number_to_text(value, decimals=spread_decimals)


def number_to_text(value: int | float) -> str:
    if isinstance(value, int):
        return str(value)
    if float(value).is_integer():
        return str(int(value))
    return f"{value:.12g}"


if __name__ == "__main__":
    raise SystemExit(main())
