"""Read the user metadata from an Avro object container file's header.

Recorders write facts about a segment there, such as `window_start_ns` and,
for venues that resolve their own markets, `market_definition`. Reading it
needs only the header, not the Avro library or the schema.
"""

from __future__ import annotations

from pathlib import Path
from typing import BinaryIO

MAGIC = b"Obj\x01"
# Same bound as Rust read_header_metadata during replay market selection.
MAX_HEADER_BYTES = 16 * 1024 * 1024


def read_avro_metadata(path: Path, *, require_complete_header: bool = False) -> dict[str, bytes]:
    """Read metadata, optionally requiring the schema and sync marker replay expects."""
    with path.open("rb") as handle:
        if handle.read(4) != MAGIC:
            raise ValueError(f"not an Avro object container file: {path}")
        limit = MAX_HEADER_BYTES if require_complete_header else None
        metadata: dict[str, bytes] = {}
        while True:
            count = _read_long(handle)
            if count == 0:
                if require_complete_header:
                    if handle.tell() + 16 > MAX_HEADER_BYTES:
                        raise ValueError("oversized Avro header")
                    if "avro.schema" not in metadata:
                        raise ValueError("missing Avro schema")
                    if len(handle.read(16)) != 16:
                        raise ValueError("truncated Avro sync marker")
                return metadata
            if count < 0:
                count = -count
                if _read_long(handle) < 0:
                    raise ValueError("negative Avro metadata block size")
            for _ in range(count):
                key = _read_bytes(handle, limit).decode("utf-8")
                metadata[key] = _read_bytes(handle, limit)


def _read_long(handle: BinaryIO) -> int:
    value = 0
    shift = 0
    while True:
        byte = handle.read(1)
        if not byte:
            raise ValueError("truncated Avro header")
        value |= (byte[0] & 0x7F) << shift
        if not byte[0] & 0x80:
            return (value >> 1) ^ -(value & 1)
        shift += 7
        if shift >= 64:
            raise ValueError("Avro varint overflow")


def _read_bytes(handle: BinaryIO, limit: int | None) -> bytes:
    length = _read_long(handle)
    if length < 0 or (limit is not None and handle.tell() + length > limit):
        raise ValueError("invalid Avro header field length")
    data = handle.read(length)
    if len(data) != length:
        raise ValueError("truncated Avro header")
    return data
