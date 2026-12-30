"""The Unix socket where strategies on the same host subscribe to a recorder.

With `direct_socket` set, a recorder's unit gets a directory under `/run` that
only the service user can open, and `MARKET_DATA_DIRECT_SOCKET` naming the
socket in it. The recorder puts its live stream in shared memory files beside
the socket, for the strategies that connect. systemd creates the directory when
the unit starts and removes it when it stops. The recorder still publishes
everything to NATS.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from monte.deployment.services import DeploymentConfig, RecorderService

DIRECT_SOCKET_ENV = "MARKET_DATA_DIRECT_SOCKET"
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
        if not service.direct_socket:
            continue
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
    return [
        f"RuntimeDirectory={_directory(service)}",
        "RuntimeDirectoryMode=0700",
        f"Environment={DIRECT_SOCKET_ENV}={path(service)}",
    ]
