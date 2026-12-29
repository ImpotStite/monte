"""Default subprocess runners for tooling that shells out."""

from __future__ import annotations

from pathlib import Path
import posixpath
import re
import secrets
import shlex
import subprocess
from typing import Callable, Mapping, Sequence


DEFAULT_SERVICE_USER = "monte"
_SERVICE_USER_RE = re.compile(r"^[a-z_][a-z0-9_-]*$")


def validate_service_user(user: str) -> str:
    """Validate that `user` is a safe non-root Unix account name."""
    if not isinstance(user, str) or not user or not user.strip():
        raise ValueError("service user must be non-empty")
    if user == "root":
        raise ValueError("service user must not be root")
    if not _SERVICE_USER_RE.fullmatch(user):
        raise ValueError(f"invalid service user: {user!r}")
    return user


def as_service_user(command: str, *, user: str = DEFAULT_SERVICE_USER) -> str:
    """Run `command` as `user`, with that user's HOME.

    The service user owns the checkout, its `target/`, and the data trees, so
    remote commands must never run checkout code or binaries as root even when
    an SSH session or host alias logs in as root.
    """
    validate_service_user(user)
    return f"sudo -u {shlex.quote(user)} -H sh -c {shlex.quote(command)}"


def join_remote_commands(commands: Sequence[str]) -> str:
    """Join remote shell commands with `&&`, isolating each in a subshell."""
    return " && ".join(f"({command})" for command in commands)


def join_remote_commands_in_dir(directory: str, commands: Sequence[str]) -> str:
    """Run `commands` sequentially after `cd`-ing into `directory`."""
    return f"cd {shlex.quote(directory)} && {join_remote_commands(commands)}"


def with_cleanup(command: str, cleanup: str) -> str:
    """Run `cleanup` whether or not `command` succeeds, keeping its status."""
    return f"({command}); status=$?; {cleanup}; exit $status"


def ssh_argv(
    target: str,
    command: str,
    *,
    ssh_args: Sequence[str] = (),
    ssh_port: int = 22,
) -> list[str]:
    argv = ["ssh", *ssh_args]
    if ssh_port != 22:
        argv.extend(["-p", str(ssh_port)])
    argv.extend([target, command])
    return argv


def scp_to_argv(
    local_path: str | Path,
    target: str,
    remote_path: str,
    *,
    ssh_args: Sequence[str] = (),
    ssh_port: int = 22,
    compress: bool = True,
    recursive: bool = False,
) -> list[str]:
    argv = ["scp"]
    if compress:
        argv.append("-C")
    argv.extend(ssh_args)
    if ssh_port != 22:
        argv.extend(["-P", str(ssh_port)])
    if recursive:
        argv.append("-r")
    argv.extend([str(local_path), f"{target}:{remote_path}"])
    return argv


def scp_from_argv(
    target: str,
    remote_path: str,
    local_path: str | Path,
    *,
    ssh_args: Sequence[str] = (),
    ssh_port: int = 22,
    compress: bool = True,
    recursive: bool = False,
) -> list[str]:
    argv = ["scp"]
    if compress:
        argv.append("-C")
    argv.extend(ssh_args)
    if ssh_port != 22:
        argv.extend(["-P", str(ssh_port)])
    if recursive:
        argv.append("-r")
    argv.extend([f"{target}:{remote_path}", str(local_path)])
    return argv


def staged_remote_upload(
    *,
    runner: Callable[[list[str]], subprocess.CompletedProcess[str]],
    raw_ssh_argv: Callable[[str], list[str]],
    scp_to_argv: Callable[[Path, str], list[str]],
    service_user: str,
    remote_dirs: Sequence[str],
    uploads: Sequence[tuple[Path, str]],
) -> None:
    """Stage uploads in an owner-only (0700) directory and install as `service_user`.

    The SSH user (root or non-root sudo admin) never writes directly into
    service-user-writable directories; each staged file is piped over stdin
    into `sudo -u <service_user> -H sh -c 'cat > <dest>'`.
    """
    stage_dir = f"/tmp/monte-research-{secrets.token_hex(16)}"
    runner(raw_ssh_argv(f"mkdir -m 0700 {shlex.quote(stage_dir)}"))
    install_parts = [
        as_service_user(
            "mkdir -p " + " ".join(shlex.quote(path) for path in remote_dirs),
            user=service_user,
        )
    ]
    try:
        for index, (local_path, remote_path) in enumerate(uploads):
            staged_path = posixpath.join(stage_dir, f"upload-{index}")
            runner(scp_to_argv(local_path, staged_path))
            install_parts.append(
                as_service_user(
                    f"cat > {shlex.quote(remote_path)}",
                    user=service_user,
                )
                + f" < {shlex.quote(staged_path)}"
            )
    except Exception:
        try:
            runner(raw_ssh_argv(f"rm -rf {shlex.quote(stage_dir)}"))
        except Exception:
            pass
        raise
    install = join_remote_commands(install_parts)
    cleanup = f"rm -rf {shlex.quote(stage_dir)}"
    runner(raw_ssh_argv(with_cleanup(install, cleanup)))


class CommandError(subprocess.CalledProcessError):
    """A failed command, shown with what it printed on stderr."""

    def __str__(self) -> str:
        return "\n".join(filter(None, (super().__str__(), (self.stderr or "").strip())))


def run_checked(
    argv: list[str],
    *,
    env: Mapping[str, str] | None = None,
    timeout: float | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run `argv` capturing text output; raise CommandError on failure, or kill
    it and raise TimeoutExpired after `timeout` seconds."""
    result = subprocess.run(
        argv, text=True, capture_output=True, check=False, env=env, timeout=timeout
    )
    if result.returncode:
        raise CommandError(result.returncode, argv, result.stdout, result.stderr)
    return result


def run_labelled(
    argv: list[str],
    *,
    label: str,
    env: Mapping[str, str] | None = None,
    cwd: str | Path | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run `argv` capturing text output; on failure raise a RuntimeError that
    names `label` and includes the command, return code, stdout, and stderr."""
    result = subprocess.run(
        argv,
        text=True,
        capture_output=True,
        check=False,
        env=env,
        cwd=cwd,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"{label} failed\n"
            f"returncode: {result.returncode}\n"
            f"command: {shlex.join(argv)}\n"
            f"stdout:\n{result.stdout}\n"
            f"stderr:\n{result.stderr}"
        )
    return result
