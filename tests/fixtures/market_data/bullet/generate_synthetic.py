"""Write the synthetic Bullet perpetual futures segments under this directory.

These segments are invented test data: every price, size, timestamp, trade ID,
and transaction hash is synthetic. Only the archive layout, the Avro schema
(`crates/market_data/schemas/bullet_market_event.avsc`), the `market_definition`
header, and the general behavior of Bullet's `@depth100` + `@aggTrade` feeds
follow the recorder:

- `BTC-USD` (`BULLET.BTCUSDCP`) and `SOL-USD` (`BULLET.SOLUSDCP`), each with
  over 200 events over ~35 seconds inside one 15-minute UTC window.
- Initial top-100 `Snapshot` (`mt: "s"`), followed by 100 ms conflated
  `L2Update` deltas (`mt: "u"`) with absolute level sizes (`0.0` removes a
  level), periodic venue `Snapshot` refreshes (>= 8 s after the previous
  snapshot), and a sequence-ID reset across a snapshot.
- Real-time `Trade` prints (`aggTrade`) with globally numbered (non-consecutive
  per market) trade IDs, including trades that arrive ~50 ms before the 100 ms
  `L2Update` that reduces the traded level, and two same-side prints sharing
  one socket-read `receivedTimestampNs` with distinct execution `timestampNs`.
- An empty depth update that advances `sourceSequence` (`u`) without emitting
  an archive row (visible as a +2 step in archived `sourceSequence`).
- A level pushed out of the top 100 arriving with `size == 0.0` when a better
  price level enters the top 100.

Run from the repository root to rewrite the segments deterministically, then
rerun `tests/test_bullet_signal_sampling.py` and review any fixture diffs:

    python3 tests/fixtures/market_data/bullet/generate_synthetic.py
"""

from __future__ import annotations

import json
import random
from dataclasses import dataclass
from pathlib import Path

import fastavro

ROOT = Path(__file__).resolve().parent
SCHEMA = fastavro.parse_schema(
    json.loads(
        (
            ROOT.parents[3] / "crates/market_data/schemas/bullet_market_event.avsc"
        ).read_text(encoding="utf-8")
    )
)

# Invented UTC window: 2026-12-20T12:00:00Z .. 2026-12-20T12:00:35Z
START_NS = 1_797_768_000_000_000_000
DEPTH = 100
SYNC_MARKER = b"synthetic-bullet"


@dataclass(frozen=True)
class MarketSpec:
    market_id: int
    pair: str
    symbol: str
    instrument: str
    base: str
    tick: float
    step: float
    tick_str: str
    step_str: str
    mid: float
    base_size: float
    seed: int


MARKETS = [
    MarketSpec(
        market_id=1,
        pair="BTC-USD",
        symbol="BTCUSDCP",
        instrument="BULLET.BTCUSDCP",
        base="BTC",
        tick=1.0,
        step=0.0001,
        tick_str="1",
        step_str="0.0001",
        mid=80_000.0,
        base_size=0.4,
        seed=101,
    ),
    MarketSpec(
        market_id=0,
        pair="SOL-USD",
        symbol="SOLUSDCP",
        instrument="BULLET.SOLUSDCP",
        base="SOL",
        tick=0.001,
        step=0.01,
        tick_str="0.001",
        step_str="0.01",
        mid=150.0,
        base_size=25.0,
        seed=202,
    ),
]


def _round_grid(value: float, grid: float) -> float:
    return round(round(value / grid) * grid, 8)


def _definition(spec: MarketSpec) -> dict:
    return {
        "schema_version": 1,
        "instrument": spec.instrument,
        "symbol": spec.pair,
        "market_id": spec.market_id,
        "contract_type": "CryptoPerp",
        "base": spec.base,
        "quote": "USDC",
        "tick_size": spec.tick_str,
        "quantity_step": spec.step_str,
        "min_quantity": spec.step_str,
    }


def _generate_rows(spec: MarketSpec) -> list[dict]:
    rng = random.Random(spec.seed)
    rows: list[dict] = []
    seq_num = 0
    u = 10_000 + spec.market_id * 1_000
    trade_id = 500_000 + spec.market_id * 100

    # Build a full 100-level book per side so we can exercise a level leaving
    # the top 100 with size == 0.0.
    best_bid = _round_grid(spec.mid - spec.tick, spec.tick)
    best_ask = _round_grid(spec.mid + spec.tick, spec.tick)
    bids: dict[float, float] = {
        _round_grid(best_bid - i * spec.tick, spec.tick): _round_grid(
            spec.base_size * (1.0 + (i % 5) * 0.25), spec.step
        )
        for i in range(DEPTH)
    }
    asks: dict[float, float] = {
        _round_grid(best_ask + i * spec.tick, spec.tick): _round_grid(
            spec.base_size * (1.0 + (i % 5) * 0.25), spec.step
        )
        for i in range(DEPTH)
    }

    def snapshot_payload() -> dict:
        return {
            "bids": [
                {"price": p, "size": bids[p]} for p in sorted(bids, reverse=True)
            ],
            "asks": [{"price": p, "size": asks[p]} for p in sorted(asks)],
        }

    def add_row(
        event_type: str,
        source_seq: int | None,
        chain_ns: int,
        event_ns: int | None,
        recv_ns: int,
        payload: dict,
    ) -> None:
        nonlocal seq_num
        rows.append(
            {
                "eventType": event_type,
                "sequenceNumber": seq_num,
                "sourceSequence": source_seq,
                "eventTimestampNs": event_ns,
                "timestampNs": chain_ns,
                "receivedTimestampNs": recv_ns,
                "category": "perp",
                "pair": spec.pair,
                "symbol": spec.symbol,
                "payload": payload,
            }
        )
        seq_num += 1

    # Initial snapshot (mt: "s").
    t_ns = START_NS
    add_row("Snapshot", u, t_ns - 5_000_000, t_ns - 1_000_000, t_ns, snapshot_payload())
    last_snap_ns = t_ns

    # 220 x 100 ms steps (~22 seconds) plus trades in between -> > 240 rows per market.
    for step_idx in range(1, 221):
        t_ns = START_NS + step_idx * 100_000_000

        # Step 15: simulate an empty depth update (advances u without emitting a row).
        if step_idx == 15:
            u += 1
            continue

        # Step 40: insert a new best bid (inside spread) and push the 100th bid
        # level out of the top 100 with size == 0.0.
        if step_idx == 40:
            u += 1
            new_bid = _round_grid(max(bids) + spec.tick, spec.tick)
            if new_bid < min(asks):
                dropped_bid = min(bids)
                del bids[dropped_bid]
                new_sz = _round_grid(spec.base_size * 1.5, spec.step)
                bids[new_bid] = new_sz
                add_row(
                    "L2Update",
                    u,
                    t_ns - 4_000_000,
                    t_ns - 1_000_000,
                    t_ns,
                    {
                        "changes": [
                            {"side": "Buy", "price": new_bid, "size": new_sz},
                            {"side": "Buy", "price": dropped_bid, "size": 0.0},
                        ]
                    },
                )
                continue

        # Every 12th step: emit a leading trade ~50 ms BEFORE the 100 ms book
        # update that reduces the traded touch level.
        if step_idx % 12 == 0:
            is_buy = (step_idx // 12) % 2 == 0
            trade_t_ns = t_ns - 50_000_000
            trade_id += rng.randint(1, 5)  # global across markets (non-consecutive)
            if is_buy:
                px = min(asks)
                qty = _round_grid(min(asks[px] * 0.25, spec.base_size * 0.3), spec.step)
                qty = max(qty, spec.step)
                asks[px] = _round_grid(max(asks[px] - qty, spec.step), spec.step)
                side = "Buy"
                book_side = "Sell"
                new_qty = asks[px]
            else:
                px = max(bids)
                qty = _round_grid(min(bids[px] * 0.25, spec.base_size * 0.3), spec.step)
                qty = max(qty, spec.step)
                bids[px] = _round_grid(max(bids[px] - qty, spec.step), spec.step)
                side = "Sell"
                book_side = "Buy"
                new_qty = bids[px]

            add_row(
                "Trade",
                None,
                trade_t_ns - 3_000_000,
                trade_t_ns - 500_000,
                trade_t_ns,
                {
                    "side": side,
                    "price": px,
                    "size": qty,
                    "tradeId": str(trade_id),
                    "txHash": f"0xsynth{spec.market_id:02d}{trade_id:08x}",
                },
            )
            # On step 48, emit a second same-side trade in the same socket read
            # with a later execution timestamp.
            if step_idx == 48:
                trade_id += 3
                extra_qty = spec.step * 2
                if is_buy:
                    asks[px] = _round_grid(max(asks[px] - extra_qty, spec.step), spec.step)
                    new_qty = asks[px]
                else:
                    bids[px] = _round_grid(max(bids[px] - extra_qty, spec.step), spec.step)
                    new_qty = bids[px]
                add_row(
                    "Trade",
                    None,
                    trade_t_ns - 2_000_000,
                    trade_t_ns - 400_000,
                    trade_t_ns,
                    {
                        "side": side,
                        "price": px,
                        "size": extra_qty,
                        "tradeId": str(trade_id),
                        "txHash": f"0xsynth{spec.market_id:02d}{trade_id:08x}",
                    },
                )

            u += 1
            add_row(
                "L2Update",
                u,
                t_ns - 4_000_000,
                t_ns - 1_000_000,
                t_ns,
                {"changes": [{"side": book_side, "price": px, "size": new_qty}]},
            )
            continue

        # Ordinary 100 ms top-of-book size refresh.
        u += 1
        top_bid = max(bids)
        top_ask = min(asks)
        bid_sz = _round_grid(spec.base_size * rng.uniform(0.6, 2.2), spec.step)
        ask_sz = _round_grid(spec.base_size * rng.uniform(0.6, 2.2), spec.step)
        bids[top_bid] = bid_sz
        asks[top_ask] = ask_sz

        # Periodic full snapshot on first change >= 8 s after the previous one,
        # including a sequence reset on the second periodic snapshot.
        if t_ns - last_snap_ns >= 8_000_000_000:
            if step_idx >= 160:
                u = 1  # exercise sequence reset across snapshot
            add_row(
                "Snapshot",
                u,
                t_ns - 4_000_000,
                t_ns - 1_000_000,
                t_ns,
                snapshot_payload(),
            )
            last_snap_ns = t_ns
        else:
            add_row(
                "L2Update",
                u,
                t_ns - 4_000_000,
                t_ns - 1_000_000,
                t_ns,
                {
                    "changes": [
                        {"side": "Buy", "price": top_bid, "size": bid_sz},
                        {"side": "Sell", "price": top_ask, "size": ask_sz},
                    ]
                },
            )

    return rows


def main() -> None:
    for spec in MARKETS:
        rows = _generate_rows(spec)
        first_ns = rows[0]["receivedTimestampNs"]
        last_ns = rows[-1]["receivedTimestampNs"]
        out_dir = ROOT / "perp" / "events" / spec.pair / "2026" / "12" / "20"
        out_dir.mkdir(parents=True, exist_ok=True)
        for old in out_dir.glob("*.avro"):
            old.unlink()
        out_path = out_dir / f"{first_ns}_{last_ns}.avro"
        metadata = {
            "dataset_kind": "events",
            "exchange": "bullet",
            "category": "perp",
            "pair": spec.pair,
            "symbol": spec.symbol,
            "instrument": spec.instrument,
            "market_definition": json.dumps(_definition(spec), separators=(",", ":")),
            "schema_version": "v1",
        }
        with out_path.open("wb") as fp:
            fastavro.writer(
                fp,
                SCHEMA,
                rows,
                codec="zstandard",
                metadata=metadata,
                sync_marker=SYNC_MARKER,
            )
        print(f"Wrote {len(rows)} rows to {out_path.relative_to(ROOT.parents[3])}")


if __name__ == "__main__":
    main()
