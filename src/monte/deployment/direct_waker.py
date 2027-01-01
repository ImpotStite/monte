"""One process that wakes every strategy that reads a recorder directly.

With `direct_waker` set, `monte-direct-waker` spins on an isolated core and
watches the shared memory of every recorder with a `direct_socket`. Those
recorders hand it their readers' connections, so that publishing a message
costs them no system call, however many strategies read it. If the process
stops, each recorder wakes its own readers again until it is back. See
`crates/market_data/src/live_waker.rs`.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .cpu_isolation import owner_lines
from .cpu_weights import RECORDER_CPU_WEIGHT, cpu_weight_line

if TYPE_CHECKING:
    from .services import DeploymentConfig, RecorderService

UNIT_NAME = "monte-direct-waker.service"
DIRECT_WAKER_ENV = "MARKET_DATA_DIRECT_WAKER"
_DIRECTORY = "monte-direct-waker"
SOCKET_PATH = f"/run/{_DIRECTORY}/waker.sock"
# While it hangs, the memory of rings its recorders have dropped stays in use,
# and connections it has copies of stay open.
_WATCHDOG_SECONDS = 5


@dataclass(frozen=True)
class DirectWaker:
    # The isolated core it spins on; `None` runs none.
    cpu: int | None = None

    @property
    def enabled(self) -> bool:
        return self.cpu is not None

    @classmethod
    def from_dict(cls, data: Any) -> "DirectWaker":
        if data is None:
            return cls()
        if not isinstance(data, dict) or set(data) != {"cpu"}:
            raise ValueError('direct_waker must be an object with one key, "cpu"')
        cpu = data["cpu"]
        if not isinstance(cpu, int) or isinstance(cpu, bool) or cpu < 0:
            raise ValueError("direct_waker.cpu must be a CPU number")
        return cls(cpu=cpu)


def errors(config: "DeploymentConfig") -> list[str]:
    """What `cpu_isolation.errors` does not check: that has the core's owners."""
    found = [
        f"recorder {service.name} sets {DIRECT_WAKER_ENV}; set direct_waker on the "
        "host instead"
        for service in config.recorders
        if DIRECT_WAKER_ENV in (service.extra_env or {})
    ]
    if config.direct_waker.enabled and not any(
        service.direct_socket for service in config.recorders
    ):
        found.append("direct_waker needs a recorder with direct_socket")
    return found


def recorder_lines(config: "DeploymentConfig", service: "RecorderService") -> list[str]:
    if not config.direct_waker.enabled or not service.direct_socket:
        return []
    return [f"Environment={DIRECT_WAKER_ENV}={SOCKET_PATH}"]


def waker_unit(config: "DeploymentConfig") -> str:
    cpu = config.direct_waker.cpu
    assert cpu is not None
    return "\n".join(
        [
            "[Unit]",
            "Description=monte waker for strategies that read recorders directly",
            # By default systemd gives up on a unit that starts 5 times in 10 s.
            "StartLimitIntervalSec=0",
            "",
            "[Service]",
            f"User={config.user}",
            f"Group={config.group}",
            "UMask=0077",
            f"WorkingDirectory={config.repo_path}",
            # Private: whoever can connect can have it open files.
            f"RuntimeDirectory={_DIRECTORY}",
            "RuntimeDirectoryMode=0700",
            f"Environment={DIRECT_WAKER_ENV}={SOCKET_PATH}",
            f"Environment=DIRECT_WAKER_CPU={cpu}",
            *owner_lines(config, cpu),
            f"ExecStart={config.repo_path}/target/release/direct_waker",
            "Restart=always",
            "RestartSec=1",
            # Restart one that hangs. It says that it runs every second.
            # SIGKILL, since a stopped process acts on no other signal.
            f"WatchdogSec={_WATCHDOG_SECONDS}",
            "WatchdogSignal=SIGKILL",
            "NotifyAccess=main",
            "LimitNOFILE=1048576",
            cpu_weight_line(RECORDER_CPU_WEIGHT),
            "",
            "[Install]",
            "WantedBy=multi-user.target",
            "",
        ]
    )


def write_waker_unit(config: "DeploymentConfig", systemd_dir: Path) -> list[Path]:
    if not config.direct_waker.enabled:
        return []
    path = systemd_dir / UNIT_NAME
    path.write_text(waker_unit(config), encoding="utf-8")
    return [path]


def install_commands(config: "DeploymentConfig", become: str) -> list[str]:
    """Restart it before the recorders, which then find it as they start, or
    stop one an earlier config installed."""
    if not config.direct_waker.enabled:
        return [
            f"if test -f /etc/systemd/system/{UNIT_NAME}; "
            f"then {become}systemctl disable --now {UNIT_NAME}; fi"
        ]
    return [
        f"{become}systemctl enable {UNIT_NAME}",
        f"{become}systemctl restart {UNIT_NAME}",
    ]
