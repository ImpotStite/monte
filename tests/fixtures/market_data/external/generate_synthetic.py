"""Write synthetic external Avro segments under tests/fixtures/market_data/external/.

These segments exercise the canonical `envelope_archiver` archive layout,
`crates/market_data/schemas/canonical_market_event.avsc`, `GenericHistoricalSource`,
and the `ExternalScalar` signal end to end without external Python dependencies.

Two synthetic feeds span 90 seconds around the 2026-11-23 21:00:00 UTC segment
boundary (split into two 15-minute UTC-aligned segments):

- `EXT_SYNTH.MONUSDC`: a combined feed carrying `BookSnapshot`,
  `MultiLevelBookUpdate`, public `TradeUpdate`, and `ScalarUpdate` events
  (`fair_value`, `confidence`, and an unrelated `aux_score` key). Scalars are
  absent during the opening ticks, become valid, drop to explicit `None`
  invalidation mid-window, and recover across the segment boundary.
- `EXT_SYNTH.MACRO`: a scalar-only feed (no order book) publishing
  `regime_bias` scalar updates, including an explicit `None` invalidation
  window and subsequent recovery.

Run from the repository root to regenerate the segments:

    python3 tests/fixtures/market_data/external/generate_synthetic.py
"""

from __future__ import annotations

import json
import math
import random
import zlib
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
REPO = ROOT.parents[3]
SCHEMA_TEXT = (
    REPO / "crates" / "market_data" / "schemas" / "canonical_market_event.avsc"
).read_text(encoding="utf-8")

START_NS = 1_795_467_540_000_000_000  # 2026-11-23T20:59:00Z
BOUNDARY_NS = 1_795_467_600_000_000_000  # 2026-11-23T21:00:00Z (15m UTC boundary)
END_NS = 1_795_467_630_000_000_000  # 2026-11-23T21:00:30Z
TICK_NS = 300_000_000  # 300 ms -> 300 ticks across 90s
WINDOW_NS = 900 * 1_000_000_000
SYNC_MARKER = b"synthetic-ext!!!"


def _zigzag(value: int) -> bytes:
    encoded = (value << 1) ^ (value >> 63)
    out = bytearray()
    while True:
        byte = encoded & 0x7F
        encoded >>= 7
        if encoded:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _avro_bytes(data: bytes) -> bytes:
    return _zigzag(len(data)) + data


def _avro_string(text: str) -> bytes:
    return _avro_bytes(text.encode("utf-8"))


def _avro_opt_long(value: int | None) -> bytes:
    if value is None:
        return _zigzag(0)
    return _zigzag(1) + _zigzag(value)


def _avro_opt_string(value: str | None) -> bytes:
    if value is None:
        return _zigzag(0)
    return _zigzag(1) + _avro_string(value)


def _encode_canonical_event(row: dict[str, Any]) -> bytes:
    return b"".join(
        [
            _zigzag(int(row["receivedTimestampNs"])),  # packet time equals receive time here
            _zigzag(int(row["receivedTimestampNs"])),
            _zigzag(int(row["eventTimestampNs"])),
            _avro_opt_long(row["normalizedTimestampNs"]),
            _avro_string(str(row["exchange"])),
            _avro_string(str(row["instrument"])),
            _avro_string(str(row["channel"])),
            _avro_opt_string(row["marketType"]),
            _avro_opt_long(row["publisherSequence"]),
            _avro_opt_string(row["publisherSessionId"]),
            _avro_opt_string(row.get("sourceSequence")),
            _avro_string(str(row["updatesJson"])),
        ]
    )


def _write_avro_ocf(
    path: Path,
    metadata: dict[str, bytes],
    rows: list[dict[str, Any]],
) -> None:
    header_meta = {
        "avro.schema": SCHEMA_TEXT.encode("utf-8"),
        "avro.codec": b"deflate",
        **metadata,
    }
    header = bytearray(b"Obj\x01")
    header += _zigzag(len(header_meta))
    for key, value in header_meta.items():
        header += _avro_string(key) + _avro_bytes(value)
    header += _zigzag(0)
    header += SYNC_MARKER

    raw_body = b"".join(_encode_canonical_event(row) for row in rows)
    compressor = zlib.compressobj(level=6, wbits=-15)
    block_body = compressor.compress(raw_body) + compressor.flush()
    block = bytearray()
    if rows:
        block += _zigzag(len(rows))
        block += _zigzag(len(block_body))
        block += block_body
        block += SYNC_MARKER

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(bytes(header) + bytes(block))


def _book_snapshot(
    bids: list[tuple[float, float]],
    asks: list[tuple[float, float]],
) -> dict[str, Any]:
    return {
        "asks": [{"price": price, "quantity": qty} for price, qty in asks],
        "bids": [{"price": price, "quantity": qty} for price, qty in bids],
        "type": "BookSnapshot",
    }


def _book_deltas(
    deltas: list[tuple[str, float, float, float]],
) -> list[dict[str, Any]]:
    updates: list[dict[str, Any]] = []
    for side, price, qty_before, qty_after in deltas:
        entry: dict[str, Any] = {
            "price": price,
            "qty_after": qty_after,
            "side": side,
            "type": "BookDelta",
        }
        if qty_before != 0.0:
            entry["qty_before"] = qty_before
        updates.append(entry)
    return updates


def _trade_update(
    side: str,
    price: float,
    size: float,
) -> dict[str, Any]:
    return {
        "price": price,
        "quantity": size,
        "side": side,
        "type": "Trade",
    }


def _scalar_update(
    key: str,
    value: float | None,
) -> dict[str, Any]:
    update: dict[str, Any] = {
        "key": key,
        "type": "Scalar",
    }
    if value is not None:
        update["value"] = value
    return update


def _canonical_row(
    ts_ns: int,
    exchange: str,
    instrument: str,
    channel: str,
    seq: int,
    updates: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "receivedTimestampNs": ts_ns,
        "eventTimestampNs": ts_ns - 1_000_000,
        "normalizedTimestampNs": ts_ns,
        "exchange": exchange,
        "instrument": instrument,
        "channel": channel,
        "marketType": "external",
        "publisherSequence": seq,
        "publisherSessionId": "synthetic-session-1",
        "updatesJson": json.dumps(updates, separators=(",", ":"), sort_keys=True),
    }


def _build_combined_feed() -> list[dict[str, Any]]:
    instrument = "EXT_SYNTH.MONUSDC"
    exchange = "EXT_SYNTH"
    channel = "default"
    rng = random.Random(20261123)

    rows: list[dict[str, Any]] = []
    seq = 0
    mid = 0.02500
    tick_size = 0.00001
    bids_book: dict[float, float] = {}
    asks_book: dict[float, float] = {}

    num_ticks = (END_NS - START_NS) // TICK_NS
    for idx in range(num_ticks):
        ts_ns = START_NS + idx * TICK_NS
        mid += rng.gauss(0.0, 0.000025)
        mid = max(0.02000, min(0.03000, mid))
        half_spread = tick_size * rng.randint(2, 5)
        bid0 = round(mid - half_spread, 5)
        ask0 = round(mid + half_spread, 5)
        if bid0 >= ask0:
            ask0 = round(bid0 + tick_size, 5)
        bid1 = round(bid0 - tick_size * 2, 5)
        ask1 = round(ask0 + tick_size * 2, 5)
        bid0_qty = round(rng.uniform(400.0, 1600.0), 2)
        bid1_qty = round(rng.uniform(600.0, 2200.0), 2)
        ask0_qty = round(rng.uniform(400.0, 1600.0), 2)
        ask1_qty = round(rng.uniform(600.0, 2200.0), 2)

        new_bids = {bid0: bid0_qty, bid1: bid1_qty}
        new_asks = {ask0: ask0_qty, ask1: ask1_qty}

        updates: list[dict[str, Any]] = []
        if idx == 0 or idx % 40 == 0:
            updates.append(
                _book_snapshot(
                    sorted(new_bids.items(), reverse=True),
                    sorted(new_asks.items()),
                )
            )
        else:
            deltas: list[tuple[str, float, float, float]] = []
            for price in sorted(set(bids_book) | set(new_bids)):
                before = bids_book.get(price, 0.0)
                after = new_bids.get(price, 0.0)
                if before != after:
                    deltas.append(("buy", price, before, after))
            for price in sorted(set(asks_book) | set(new_asks)):
                before = asks_book.get(price, 0.0)
                after = new_asks.get(price, 0.0)
                if before != after:
                    deltas.append(("sell", price, before, after))
            if deltas:
                updates.extend(_book_deltas(deltas))
        bids_book = new_bids
        asks_book = new_asks

        if idx % 3 == 1:
            trade_side = "buy" if (idx // 3) % 2 == 0 else "sell"
            trade_price = ask0 if trade_side == "buy" else bid0
            trade_size = round(rng.uniform(25.0, 250.0), 2)
            updates.append(_trade_update(trade_side, trade_price, trade_size))

        # Scalar lifecycle:
        # - ticks 0..9: absent (ExternalScalar must remain invalid)
        # - ticks 10..149: active valid updates
        # - tick 150: explicit None invalidation; stays invalid through tick 174
        # - tick 175..299: recovers and stays valid across the 21:00 UTC boundary
        if idx == 150:
            updates.append(_scalar_update("fair_value", None))
            updates.append(_scalar_update("confidence", None))
        elif idx >= 10 and not (150 <= idx < 175):
            if idx == 10 or idx == 175 or idx % 2 == 0:
                lead = math.sin(idx / 12.0) * 0.00004
                fair_value = round(0.5 * (bid0 + ask0) + lead, 6)
                updates.append(_scalar_update("fair_value", fair_value))
            if idx == 10 or idx == 175 or idx % 5 == 0:
                confidence = round(0.65 + 0.25 * (0.5 + 0.5 * math.cos(idx / 15.0)), 4)
                updates.append(_scalar_update("confidence", confidence))
        if idx % 10 == 3:
            updates.append(_scalar_update("aux_score", round(idx * 0.01, 4)))

        rows.append(_canonical_row(ts_ns, exchange, instrument, channel, seq, updates))
        seq += 1

        # Emit an interleaved standalone scalar-only packet after even ticks
        # so the following odd book tick (which carries no scalar of its own)
        # observes the standalone scalar-only update.
        if idx in {24, 84, 194, 244}:
            between_ts = ts_ns + 100_000_000
            fair_between = round(0.5 * (bid0 + ask0) + 0.000015, 6)
            rows.append(
                _canonical_row(
                    between_ts,
                    exchange,
                    instrument,
                    channel,
                    seq,
                    [_scalar_update("fair_value", fair_between)],
                )
            )
            seq += 1

    return rows


def _build_scalar_only_feed() -> list[dict[str, Any]]:
    instrument = "EXT_SYNTH.MACRO"
    exchange = "EXT_SYNTH"
    channel = "default"
    rows: list[dict[str, Any]] = []
    seq = 0
    num_ticks = (END_NS - START_NS) // TICK_NS
    for idx in range(0, num_ticks, 5):
        ts_ns = START_NS + idx * TICK_NS + 50_000_000
        if idx < 15:
            continue
        if idx == 160:
            value: float | None = None
        elif 160 < idx < 185:
            continue
        else:
            value = round(0.00005 * math.sin(idx / 20.0), 6)
        rows.append(
            _canonical_row(
                ts_ns,
                exchange,
                instrument,
                channel,
                seq,
                [_scalar_update("regime_bias", value)],
            )
        )
        seq += 1
    return rows


def _write_feed_segments(
    exchange: str,
    symbol: str,
    channel: str,
    rows: list[dict[str, Any]],
) -> None:
    instrument = f"{exchange}.{symbol}"
    windows: dict[int, list[dict[str, Any]]] = {}
    for row in rows:
        windows.setdefault(row["receivedTimestampNs"] // WINDOW_NS, []).append(row)

    for window, segment_rows in sorted(windows.items()):
        start = segment_rows[0]["receivedTimestampNs"]
        stop = min((window + 1) * WINDOW_NS, END_NS)
        path = (
            ROOT
            / exchange.lower()
            / symbol.lower()
            / channel
            / "2026"
            / "11"
            / "23"
            / f"{start}_{stop}.avro"
        )
        definition = {
            "schema_version": 1,
            "instrument": instrument,
            "exchange": exchange,
            "channel": channel,
        }
        metadata = {
            "dataset_kind": b"events",
            "exchange": exchange.lower().encode("utf-8"),
            "instrument": instrument.encode("utf-8"),
            "channel": channel.encode("utf-8"),
            "schema_version": b"v1",
            "market_definition": json.dumps(definition, separators=(",", ":")).encode(
                "utf-8"
            ),
            "window_start_ns": str(start).encode("utf-8"),
            "window_end_ns": str(stop).encode("utf-8"),
        }
        _write_avro_ocf(path, metadata, segment_rows)
        print(f"{path.relative_to(ROOT.parent)}: {len(segment_rows)} records")


def main() -> None:
    _write_feed_segments("EXT_SYNTH", "MONUSDC", "default", _build_combined_feed())
    _write_feed_segments("EXT_SYNTH", "MACRO", "default", _build_scalar_only_feed())


if __name__ == "__main__":
    main()
