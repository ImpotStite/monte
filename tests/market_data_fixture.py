"""Build temporary market data archives and catalog manifests for tests."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from monte.market_data.legacy_market import render_sidecar, sidecar_payload


def write_file(path: Path, body: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(body)
    return path


def write_sidecar(market_dir: Path, instrument: str) -> None:
    market_dir.mkdir(parents=True, exist_ok=True)
    (market_dir / "legacy-market.json").write_text(
        render_sidecar(
            sidecar_payload(
                venue=instrument.split(".")[0].lower(),
                instrument=instrument,
                market={},
                venue_config={},
            )
        ),
        encoding="utf-8",
    )


def segment_entry(
    market_data_root: Path,
    path: Path,
    start_ns: int,
    end_ns: int | None,
    closed: bool,
) -> dict[str, object]:
    body = path.read_bytes()
    return {
        "path": path.relative_to(market_data_root).as_posix(),
        "source_stream": "events",
        "start_ns": start_ns,
        "end_ns": end_ns,
        "closed": closed,
        "byte_size": len(body),
        "sha256": hashlib.sha256(body).hexdigest(),
    }


def write_manifest(
    path: Path,
    segments: list[dict[str, object]],
    *,
    market_data_root: Path | None = None,
) -> None:
    """Sync fixtures carry a channel. Local export fixtures carry the archive root and instrument ID."""
    exchange, instrument, channel, date = path.parts[-5:-1]
    fields = (
        {"channel": channel}
        if market_data_root is None
        else {"instrument_id": f"{exchange}.{instrument}", "market_data_root": str(market_data_root)}
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "exchange": exchange,
                "instrument": instrument,
                **fields,
                "date": date,
                "segments": segments,
            }
        ),
        encoding="utf-8",
    )
