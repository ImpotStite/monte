"""Write synthetic `PENDLE` pool snapshots beside the recorded `PENDLELOB` books.

The books under `../pendlelob` were recorded without the pool of their market,
which Pendle's maker rewards are centered on. These snapshots give that pool:
the state of a recorded one, stamped every minute over the books, at an implied
APY of 4.96%, the middle of the book. Only the timestamps and
`lastLnImpliedRate` are invented.

Run from the repository root to rewrite the segment deterministically, then
rerun `tests/test_strategy_simulation.py`:

    python3 tests/fixtures/market_data/pendle/generate_synthetic.py
"""

from __future__ import annotations

import math
from pathlib import Path

import fastavro

POOL = (
    Path(__file__).resolve().parent
    / "143/snapshot/0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b_yt"
)
START_NS = 1_797_427_980_000_000_000
MINUTE_NS = 60_000_000_000
SYNC_MARKER = b"synthetic-pendle"


def main() -> None:
    recorded = max((POOL / "2026/10/29").glob("*.avro"))
    with recorded.open("rb") as fp:
        reader = fastavro.reader(fp)
        schema, header = reader.writer_schema, reader.metadata
        state = list(reader)[-1]
    rows = [
        {
            **state,
            "snapshotTimestampNs": START_NS + minute * MINUTE_NS,
            "lastLnImpliedRate": str(round(math.log1p(0.0496) * 1e18)),
        }
        for minute in range(7)
    ]
    out_dir = POOL / "2026/12/16"
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("*.avro"):
        old.unlink()
    name = f"{START_NS}_{START_NS + 7 * MINUTE_NS}.avro"
    with (out_dir / name).open("wb") as fp:
        fastavro.writer(
            fp,
            schema,
            rows,
            metadata={k: v for k, v in header.items() if not k.startswith("avro.")},
            sync_marker=SYNC_MARKER,
        )


if __name__ == "__main__":
    main()
