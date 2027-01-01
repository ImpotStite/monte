"""Write the synthetic BULK segments under tests/fixtures/market_data/bulk/.

These segments stand in for recorded BULK data, which we keep out of git so no
live exchange data is redistributed. Every price, size, timestamp, fee, and
base58-like account address in them is invented with a fixed seed; only the
archive layout, the Avro schema
(`crates/market_data/schemas/bulk_market_event.avsc`), the `market_definition`
header, and the behavior of BULK's `l2Delta` + `trades` feeds follow the
recorder:

- Two perpetual markets: `BTC-USD` (`BULK.BTCUSDCP`, crypto) and `NVDA-USD`
  (`BULK.NVDAUSDCP`, US stock perp).
- Initial full `Snapshot` followed by incremental absolute-size `L2Update`
  deltas (`size == 0.0` removes a level), a synthetic 1-minute `Snapshot`
  image (so mid-segment replay seeding works), and aggressor `Trade` records.
- Trades omit `tradeId` (`""`), include invented base58-like `maker`/`taker`
  addresses, `makerFee`/`takerFee`, and cover every `reasonCode`:
  `0` (normal), `1` (liquidation), `2` (ADL), `3` (liquidation_sweep), and
  `4` (market_closed), plus two identical fills in one message.

Run from the repository root to regenerate identical bytes, then run
`PYTHONPATH=src python3 -m unittest tests.test_bulk_signal_sampling`:

    python3 tests/fixtures/market_data/bulk/generate_synthetic.py
"""

from __future__ import annotations

import io
import json
import random
import struct
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SCHEMA_PATH = ROOT.parents[3] / "crates/market_data/schemas/bulk_market_event.avsc"
SCHEMA_TEXT = SCHEMA_PATH.read_text(encoding="utf-8")
SCHEMA_JSON = json.loads(SCHEMA_TEXT)

# 2026-12-20T14:00:00Z .. 2026-12-20T14:02:10Z (within one 15-minute window).
START_NS = 1_797_775_200_000_000_000
END_NS = START_NS + 130_000_000_000
SYNC_MARKER = b"synthetic-bulk!!"

# Invented base58-like addresses (not real Solana/BULK accounts).
MAKERS = [
    "SynthMaker111111111111111111111111111111111",
    "SynthMaker222222222222222222222222222222222",
    "SynthMaker333333333333333333333333333333333",
]
TAKERS = [
    "SynthTaker111111111111111111111111111111111",
    "SynthTaker222222222222222222222222222222222",
    "SynthTaker333333333333333333333333333333333",
]


@dataclass(frozen=True)
class MarketSpec:
    symbol: str
    base: str
    instrument: str
    tick_size: float
    tick_text: str
    min_notional: str
    start_price: float
    base_size: float
    taker_bps: float
    seed: int


MARKETS = [
    MarketSpec(
        symbol="BTC-USD",
        base="BTC",
        instrument="BULK.BTCUSDCP",
        tick_size=0.01,
        tick_text="0.01",
        min_notional="1",
        start_price=84_000.00,
        base_size=0.15,
        taker_bps=3.5,
        seed=202612201,
    ),
    MarketSpec(
        symbol="NVDA-USD",
        base="NVDA",
        instrument="BULK.NVDAUSDCP",
        tick_size=0.001,
        tick_text="0.001",
        min_notional="50",
        start_price=142.500,
        base_size=40.0,
        taker_bps=1.5,
        seed=202612202,
    ),
]


def _round_px(px: float, tick: float) -> float:
    return round(round(px / tick) * tick, 6)


def _round_sz(sz: float) -> float:
    return round(sz, 8)


def definition(spec: MarketSpec) -> dict:
    return {
        "schema_version": 1,
        "instrument": spec.instrument,
        "symbol": spec.symbol,
        "base": spec.base,
        "quote": "USDC",
        "tick_size": spec.tick_text,
        "quantity_step": "0.00000001",
        "min_quantity": "0.00000001",
        "min_notional": spec.min_notional,
    }


def build_records(spec: MarketSpec) -> list[dict]:
    rng = random.Random(spec.seed)
    mid = spec.start_price
    tick = spec.tick_size
    half_spread = tick * 5.0
    bids: dict[float, float] = {}
    asks: dict[float, float] = {}
    for i in range(10):
        b_px = _round_px(mid - half_spread - i * tick * 2.0, tick)
        a_px = _round_px(mid + half_spread + i * tick * 2.0, tick)
        bids[b_px] = _round_sz(spec.base_size * (1.2 + 0.35 * i))
        asks[a_px] = _round_sz(spec.base_size * (1.1 + 0.35 * i))

    records: list[dict] = []
    seq = 0
    inst_sym = spec.instrument.split(".", 1)[1]

    def make_row(
        event_type: str,
        source_seq: int | None,
        venue_ns: int,
        recv_ns: int,
        payload: tuple[str, dict],
    ) -> None:
        nonlocal seq
        records.append(
            {
                "eventType": event_type,
                "sequenceNumber": seq,
                "sourceSequence": source_seq,
                "eventTimestampNs": None,
                "timestampNs": venue_ns,
                "receivedTimestampNs": recv_ns,
                "category": "perp",
                "pair": spec.symbol,
                "symbol": inst_sym,
                "payload": payload,
            }
        )
        seq += 1

    # 1. Initial venue snapshot at START_NS.
    snap_venue_ns = START_NS - 1_500_000
    make_row(
        "Snapshot",
        snap_venue_ns,
        snap_venue_ns,
        START_NS,
        (
            "SnapshotPayload",
            {
                "bids": [
                    {"price": p, "size": s}
                    for p, s in sorted(bids.items(), reverse=True)
                ],
                "asks": [
                    {"price": p, "size": s} for p, s in sorted(asks.items())
                ],
            },
        ),
    )

    # 2. 220 incremental steps (every 500 ms) + synthetic minute image at +60 s.
    minute_written = False
    for step in range(1, 221):
        recv_ns = START_NS + step * 500_000_000
        venue_ns = recv_ns - rng.randint(800_000, 3_500_000)

        # Synthetic minute image at 60 s (timestampNs == receivedTimestampNs).
        if not minute_written and recv_ns >= START_NS + 60_000_000_000:
            minute_written = True
            img_ns = START_NS + 60_000_000_000
            make_row(
                "Snapshot",
                venue_ns - 10_000_000,
                img_ns,
                img_ns,
                (
                    "SnapshotPayload",
                    {
                        "bids": [
                            {"price": p, "size": s}
                            for p, s in sorted(bids.items(), reverse=True)
                        ],
                        "asks": [
                            {"price": p, "size": s}
                            for p, s in sorted(asks.items())
                        ],
                    },
                ),
            )

        # Walk midpoint slightly and update/remove levels without crossing.
        move = rng.choice([-2, -1, 0, 1, 2]) * tick
        mid = _round_px(mid + move, tick)
        new_best_bid = _round_px(mid - half_spread, tick)
        new_best_ask = _round_px(mid + half_spread, tick)
        changes: list[dict] = []

        # Remove any stale levels that would cross the new top of book.
        for px in sorted(list(bids.keys()), reverse=True):
            if px >= new_best_ask:
                del bids[px]
                changes.append({"side": "Buy", "price": px, "size": 0.0})
        for px in sorted(list(asks.keys())):
            if px <= new_best_bid:
                del asks[px]
                changes.append({"side": "Sell", "price": px, "size": 0.0})

        # Update top 2 levels on each side.
        for i in range(2):
            b_px = _round_px(new_best_bid - i * tick * 2.0, tick)
            a_px = _round_px(new_best_ask + i * tick * 2.0, tick)
            b_sz = _round_sz(spec.base_size * rng.uniform(0.6, 2.4))
            a_sz = _round_sz(spec.base_size * rng.uniform(0.6, 2.4))
            bids[b_px] = b_sz
            asks[a_px] = a_sz
            changes.append({"side": "Buy", "price": b_px, "size": b_sz})
            changes.append({"side": "Sell", "price": a_px, "size": a_sz})

        # Periodically remove the deepest level if we have > 10 levels.
        if len(bids) > 10:
            worst_bid = min(bids.keys())
            del bids[worst_bid]
            changes.append({"side": "Buy", "price": worst_bid, "size": 0.0})
        if len(asks) > 10:
            worst_ask = max(asks.keys())
            del asks[worst_ask]
            changes.append({"side": "Sell", "price": worst_ask, "size": 0.0})

        make_row(
            "L2Update",
            venue_ns,
            venue_ns,
            recv_ns,
            ("L2UpdatePayload", {"changes": changes}),
        )

        # Emit trades on selected steps: normal trades, identical duplicate
        # fills, and every special reason_code (1, 2, 3, 4).
        if step % 10 == 0:
            is_buy = (step // 10) % 2 == 1
            best_bid = max(bids.keys())
            best_ask = min(asks.keys())
            px = best_ask if is_buy else best_bid
            sz = _round_sz(spec.base_size * rng.uniform(0.2, 0.7))
            trade_ms = (recv_ns // 1_000_000) - 2
            trade_ns = trade_ms * 1_000_000
            trade_recv_ns = recv_ns + 1_000_000
            taker_fee = -round(px * sz * spec.taker_bps / 10_000.0, 6)
            maker_fee = round(px * sz * 0.5 / 10_000.0, 6)
            reason_map = {30: 1, 60: 2, 90: 3, 120: 4}
            reason_code = reason_map.get(step, 0)
            payload = (
                "TradePayload",
                {
                    "side": "Buy" if is_buy else "Sell",
                    "price": px,
                    "size": sz,
                    "tradeId": "",
                    "maker": MAKERS[step % len(MAKERS)],
                    "taker": TAKERS[step % len(TAKERS)],
                    "makerFee": maker_fee,
                    "takerFee": taker_fee,
                    "reasonCode": reason_code,
                },
            )
            make_row("Trade", None, trade_ns, trade_recv_ns, payload)
            # At step 50, emit an identical second fill in the same packet.
            if step == 50:
                make_row("Trade", None, trade_ns, trade_recv_ns, payload)

    return records


# ---- Minimal pure-Python Avro OCF writer (codec="null") ----
def _zigzag(n: int) -> bytes:
    u = (n << 1) ^ (n >> 63)
    out = bytearray()
    while u & ~0x7F:
        out.append((u & 0x7F) | 0x80)
        u >>= 7
    out.append(u & 0x7F)
    return bytes(out)


def _enc_bytes(b: bytes) -> bytes:
    return _zigzag(len(b)) + b


def _enc_str(s: str) -> bytes:
    return _enc_bytes(s.encode("utf-8"))


def _enc_double(v: float) -> bytes:
    return struct.pack("<d", v)


def _enc_opt_long(v: int | None) -> bytes:
    if v is None:
        return _zigzag(0)
    return _zigzag(1) + _zigzag(v)


EVENT_ENUM = {"Reserved0": 0, "Snapshot": 1, "L2Update": 2, "Trade": 3}
SIDE_ENUM = {"Reserved0": 0, "Buy": 1, "Sell": 2}


def _enc_record(rec: dict) -> bytes:
    buf = io.BytesIO()
    buf.write(_zigzag(EVENT_ENUM[rec["eventType"]]))
    buf.write(_zigzag(rec["sequenceNumber"]))
    buf.write(_enc_opt_long(rec["sourceSequence"]))
    buf.write(_enc_opt_long(rec["eventTimestampNs"]))
    buf.write(_zigzag(rec["timestampNs"]))
    buf.write(_zigzag(rec["receivedTimestampNs"]))
    buf.write(_enc_str(rec["category"]))
    buf.write(_enc_str(rec["pair"]))
    buf.write(_enc_str(rec["symbol"]))
    kind, data = rec["payload"]
    if kind == "SnapshotPayload":
        buf.write(_zigzag(0))
        for side_key in ("bids", "asks"):
            items = data[side_key]
            if items:
                buf.write(_zigzag(len(items)))
                for lvl in items:
                    buf.write(_enc_double(lvl["price"]))
                    buf.write(_enc_double(lvl["size"]))
            buf.write(_zigzag(0))
    elif kind == "L2UpdatePayload":
        buf.write(_zigzag(1))
        items = data["changes"]
        if items:
            buf.write(_zigzag(len(items)))
            for ch in items:
                buf.write(_zigzag(SIDE_ENUM[ch["side"]]))
                buf.write(_enc_double(ch["price"]))
                buf.write(_enc_double(ch["size"]))
        buf.write(_zigzag(0))
    elif kind == "TradePayload":
        buf.write(_zigzag(2))
        buf.write(_zigzag(SIDE_ENUM[data["side"]]))
        buf.write(_enc_double(data["price"]))
        buf.write(_enc_double(data["size"]))
        buf.write(_enc_str(data["tradeId"]))
        buf.write(_enc_str(data["maker"]))
        buf.write(_enc_str(data["taker"]))
        buf.write(_enc_double(data["makerFee"]))
        buf.write(_enc_double(data["takerFee"]))
        buf.write(_zigzag(data["reasonCode"]))
    else:
        raise ValueError(f"unknown payload kind {kind}")
    return buf.getvalue()


def write_avro_ocf(path: Path, metadata: dict[str, str], records: list[dict]) -> None:
    meta = {
        "avro.schema": json.dumps(SCHEMA_JSON, separators=(",", ":")),
        "avro.codec": "null",
        **metadata,
    }
    header = io.BytesIO()
    header.write(b"Obj\x01")
    header.write(_zigzag(len(meta)))
    for k in sorted(meta.keys()):
        header.write(_enc_str(k))
        header.write(_enc_bytes(meta[k].encode("utf-8")))
    header.write(_zigzag(0))
    header.write(SYNC_MARKER)

    block_body = b"".join(_enc_record(r) for r in records)
    block = io.BytesIO()
    block.write(_zigzag(len(records)))
    block.write(_zigzag(len(block_body)))
    block.write(block_body)
    block.write(SYNC_MARKER)

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(header.getvalue() + block.getvalue())


def main() -> None:
    market_data_root = ROOT.parent
    for spec in MARKETS:
        records = build_records(spec)
        inst_sym = spec.instrument.split(".", 1)[1]
        meta = {
            "dataset_kind": "events",
            "exchange": "bulk",
            "category": "perp",
            "pair": spec.symbol,
            "symbol": inst_sym,
            "instrument": spec.instrument,
            "market_definition": json.dumps(definition(spec), separators=(",", ":")),
            "schema_version": "v1",
            "window_start_ns": str(START_NS),
            "window_end_ns": str(END_NS),
        }
        path = (
            market_data_root
            / f"bulk/perp/events/{spec.symbol}/2026/12/20/{START_NS}_{END_NS}.avro"
        )
        write_avro_ocf(path, meta, records)
        print(f"{path.relative_to(market_data_root)}: {len(records)} records")


if __name__ == "__main__":
    main()
