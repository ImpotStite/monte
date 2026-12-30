"""The Unix socket where strategies on the same host subscribe to a recorder.

With `direct_socket` set, a recorder's unit gets a directory under `/run` that
only the service user can open, and `MARKET_DATA_DIRECT_SOCKET` naming the
socket in it. The recorder puts its live stream in shared memory files beside
the socket, for the strategies that connect. systemd creates the directory when
the unit starts and removes it when it stops. The recorder still publishes
everything to NATS.

`direct_ring_mib` sets how much memory each subject takes there, and
`direct_ring_mib_overrides` sets it for single instruments.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

from monte.market_data.venue_names import canonical_instrument_id, persisted_venue

if TYPE_CHECKING:
    from monte.deployment.services import DeploymentConfig, RecorderService

DIRECT_SOCKET_ENV = "MARKET_DATA_DIRECT_SOCKET"
DIRECT_RING_MIB_ENV = "MARKET_DATA_DIRECT_RING_MIB"
DIRECT_RING_MIB_OVERRIDES_ENV = "MARKET_DATA_DIRECT_RING_MIB_OVERRIDES"
# What the recorder accepts: `RING_MIB_RANGE` in `live_publish/direct.rs`.
RING_MIB_RANGE = range(4, 257)
# An instrument ID that is safe in the setting's list and in a unit file.
_INSTRUMENT_ID = re.compile(r"[A-Z0-9]+\.[A-Za-z0-9._:/-]+")
# The name becomes a directory name in the unit file.
_DIRECTORY_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")
# The kernel allows 107 bytes on Linux.
MAX_PATH_BYTES = 107


def parse(name: str, value: Any) -> bool:
    if value is None:
        return False
    if not isinstance(value, bool):
        raise ValueError(f"recorder {name}: direct_socket must be true or false")
    return value


def parse_ring_mib(name: str, value: Any, key: str = "direct_ring_mib") -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value not in RING_MIB_RANGE:
        raise ValueError(
            f"recorder {name}: {key} must be a whole number from "
            f"{RING_MIB_RANGE[0]} to {RING_MIB_RANGE[-1]}"
        )
    return value


def parse_ring_mib_overrides(name: str, value: Any) -> dict[str, int]:
    """MiB by instrument ID, under its current name."""
    if value is None:
        return {}
    key = "direct_ring_mib_overrides"
    if not isinstance(value, dict):
        raise ValueError(f"recorder {name}: {key} must map instrument IDs to MiB")
    sizes: dict[str, int] = {}
    markets: set[tuple[str, ...]] = set()
    for instrument, mib in value.items():
        if not _INSTRUMENT_ID.fullmatch(instrument):
            raise ValueError(
                f"recorder {name}: {key} has {instrument!r}, which is not an "
                "instrument ID such as BINANCE.BTCUSDTP"
            )
        size = parse_ring_mib(name, mib, f"{key}.{instrument}")
        if size is None:
            raise ValueError(f"recorder {name}: {key}.{instrument} needs a size")
        instrument = canonical_instrument_id(instrument)
        # The recorder matches on the live subject, which ignores case and
        # punctuation, and serves nothing if two entries name one market.
        market = tuple(
            re.sub(r"[^a-z0-9]+", "_", part.lower()).strip("_")
            for part in instrument.split(".", 1)
        )
        if market in markets:
            raise ValueError(f"recorder {name}: {key} lists {instrument} twice")
        markets.add(market)
        sizes[instrument] = size
    return sizes


def _override_errors(service: "RecorderService") -> list[str]:
    """Overrides for another venue's instruments, which would do nothing."""
    # `nats_auth` imports the services module, which imports this one.
    from monte.deployment.nats_auth import recorder_nats_venue

    if not service.direct_ring_mib_overrides:
        return []
    try:
        venue = recorder_nats_venue(service)
    except ValueError as error:
        return [str(error)]
    return [
        f"recorder {service.name}: direct_ring_mib_overrides has {instrument}, "
        f"but this recorder publishes {venue.upper()} instruments"
        for instrument in service.direct_ring_mib_overrides
        if persisted_venue(instrument.partition(".")[0]).lower() != venue
    ]


def _directory(service: "RecorderService") -> str:
    return f"monte-md-{service.name}"


def path(service: "RecorderService") -> str:
    """Where a strategy connects to `service`'s recorder."""
    return f"/run/{_directory(service)}/md.sock"


def errors(config: "DeploymentConfig") -> list[str]:
    found: list[str] = []
    for service in config.recorders:
        if DIRECT_SOCKET_ENV in (service.extra_env or {}):
            found.append(
                f"recorder {service.name} sets {DIRECT_SOCKET_ENV}; give it "
                "direct_socket, which sets it and creates the directory"
            )
        if DIRECT_RING_MIB_ENV in (service.extra_env or {}):
            found.append(
                f"recorder {service.name} sets {DIRECT_RING_MIB_ENV}; give it direct_ring_mib"
            )
        if DIRECT_RING_MIB_OVERRIDES_ENV in (service.extra_env or {}):
            found.append(
                f"recorder {service.name} sets {DIRECT_RING_MIB_OVERRIDES_ENV}; give it "
                "direct_ring_mib_overrides"
            )
        if not service.direct_socket:
            for key in ("direct_ring_mib", "direct_ring_mib_overrides"):
                if getattr(service, key):
                    found.append(f"recorder {service.name}: {key} needs direct_socket")
            continue
        found.extend(_override_errors(service))
        if not _DIRECTORY_NAME.fullmatch(service.name):
            found.append(
                f"recorder {service.name!r}: direct_socket needs a name of letters, "
                "digits, - and _"
            )
        elif len(path(service)) > MAX_PATH_BYTES:
            found.append(f"recorder {service.name}: name too long for direct_socket")
    return found


def recorder_lines(service: "RecorderService") -> list[str]:
    """The `[Service]` lines of a recorder that serves a direct socket."""
    if not service.direct_socket:
        return []
    lines = [
        f"RuntimeDirectory={_directory(service)}",
        "RuntimeDirectoryMode=0700",
        f"Environment={DIRECT_SOCKET_ENV}={path(service)}",
    ]
    if service.direct_ring_mib is not None:
        lines.append(f"Environment={DIRECT_RING_MIB_ENV}={service.direct_ring_mib}")
    if service.direct_ring_mib_overrides:
        sizes = ",".join(
            f"{instrument}={mib}"
            for instrument, mib in sorted(service.direct_ring_mib_overrides.items())
        )
        lines.append(f"Environment={DIRECT_RING_MIB_OVERRIDES_ENV}={sizes}")
    return lines
