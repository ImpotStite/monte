"""Use published release binaries so the local examples need no Rust build.

The examples run two Rust binaries, `signal_sampling` and `strategy_simulation`.
Compiling them takes several minutes on a fresh checkout. Each release publishes
them, so `use_release_binaries` downloads the release named by this checkout's
`pyproject.toml`, checks its SHA-256 digest, and points the Python wrappers at it.

Release binaries ignore Rust edits in the checkout, so they are used only when
nothing suggests the caller builds from source. Every reason not to use them
falls back to Cargo.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
import hashlib
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile

from monte._cargo import (
    CARGO_MANIFEST_PATH_ENV,
    CARGO_PROFILE_ENV,
    SIGNAL_SAMPLING_BINARY_ENV,
    STRATEGY_SIMULATION_BINARY_ENV,
    cargo_profile_dir,
)

RELEASES_URL = "https://github.com/monad-xyz/monte/releases/download"
BINARY_ENV_VARS = {
    "signal_sampling": SIGNAL_SAMPLING_BINARY_ENV,
    "strategy_simulation": STRATEGY_SIMULATION_BINARY_ENV,
}
# Targets `.github/workflows/release-build.yml` publishes.
RELEASE_TARGETS = {
    ("Linux", "x86_64"): "x86_64-unknown-linux-gnu",
    ("Darwin", "arm64"): "aarch64-apple-darwin",
}
# The Linux release is built on Ubuntu 24.04.
MIN_GLIBC = (2, 39)


class ReleaseBinariesUnavailable(Exception):
    """Release binaries cannot be used here; the message says why."""


def run_example(
    repo_root: Path,
    run: Callable[[], object],
    *,
    names: Iterable[str] = tuple(BINARY_ENV_VARS),
    build: bool = False,
) -> None:
    """Call `run`, which needs the `names` binaries, with a release's if they suit the checkout.

    `build` always uses Cargo.
    """
    released = use_release_binaries(repo_root, names, build=build)
    try:
        run()
    except (RuntimeError, subprocess.CalledProcessError) as error:
        if released:
            if isinstance(error, subprocess.CalledProcessError) and error.stderr:
                print(error.stderr.strip(), file=sys.stderr)
            print(
                f"This ran the v{release_version(repo_root)} release binaries. If this checkout is newer "
                "than that release, they may not understand it: re-run with --build to compile this "
                "checkout instead (needs Rust, https://rustup.rs).",
                file=sys.stderr,
            )
        raise


def use_release_binaries(
    repo_root: Path, names: Iterable[str] = tuple(BINARY_ENV_VARS), *, build: bool = False
) -> bool:
    """Point this process at release binaries if they suit the checkout.

    Returns whether they were selected. Otherwise the wrappers use the caller's
    own binaries or build with Cargo; exits with install guidance when they
    need Cargo and it is missing.
    """
    names = tuple(names)
    env = _wrapper_env(repo_root)
    if not build and all(env.get(BINARY_ENV_VARS[name], "").strip() for name in names):
        return False
    reason = "--build was passed" if build else source_build_reason(repo_root, env, names)
    if reason is None:
        try:
            binaries = install_release_binaries(release_version(repo_root))
        except ReleaseBinariesUnavailable as error:
            reason = str(error)
        else:
            for name, path in binaries.items():
                os.environ[BINARY_ENV_VARS[name]] = str(path)
            return True
    if build:
        # Blank rather than unset, which would let a `.env` value through.
        for name in names:
            os.environ[BINARY_ENV_VARS[name]] = ""

    if shutil.which("cargo") is None:
        raise SystemExit(
            f"The Rust binaries must be built with Cargo ({reason}), but `cargo` is not on PATH.\n"
            "Install Rust from https://rustup.rs, open a new shell, and re-run."
        )
    print(f"Building the Rust binaries with Cargo: {reason}.")
    print("The first build can take several minutes.", flush=True)
    return False


def _wrapper_env(repo_root: Path) -> dict[str, str]:
    """The settings the wrappers will see: signal sampling also reads `.env`."""
    from monte.signal_sampling.sampling import _dotenv_values

    env = _dotenv_values(repo_root / ".env")
    env.pop(STRATEGY_SIMULATION_BINARY_ENV, None)  # Simulation does not.
    return env | os.environ


def source_build_reason(
    repo_root: Path,
    env: Mapping[str, str] | None = None,
    names: Iterable[str] = tuple(BINARY_ENV_VARS),
) -> str | None:
    """Why this checkout should build from source, or None if it need not."""
    source = _wrapper_env(repo_root) if env is None else env
    names = tuple(names)
    for name in (*(BINARY_ENV_VARS[name] for name in names), CARGO_MANIFEST_PATH_ENV, CARGO_PROFILE_ENV):
        if source.get(name, "").strip():
            return f"{name} is set"
    target_dir = Path(source.get("CARGO_TARGET_DIR", "").strip() or "target")
    profile_dir = repo_root / target_dir / cargo_profile_dir(source)
    if all((profile_dir / name).is_file() for name in names):
        return "this checkout has built them before"
    if _has_rust_edits(repo_root):
        return "this checkout has uncommitted Rust changes"
    return None


def _has_rust_edits(repo_root: Path) -> bool:
    try:
        result = subprocess.run(
            ["git", "status", "--porcelain", "--", "crates", "Cargo.toml", "Cargo.lock"],
            cwd=repo_root,
            capture_output=True,
            text=True,
        )
    except OSError:
        return False
    return result.returncode == 0 and bool(result.stdout.strip())


def release_version(repo_root: Path) -> str:
    """The release this checkout is based on, from `pyproject.toml`."""
    text = (repo_root / "pyproject.toml").read_text(encoding="utf-8")
    match = re.search(r'(?m)^version\s*=\s*"([0-9A-Za-z.+-]+)"', text)
    if match is None:
        raise ReleaseBinariesUnavailable("pyproject.toml names no version")
    return match.group(1)


def release_target() -> str:
    """The release build for this machine."""
    system, machine = platform.system(), platform.machine()
    target = RELEASE_TARGETS.get((system, machine))
    if target is None:
        raise ReleaseBinariesUnavailable(f"no release is published for {system} {machine}")
    if system == "Linux":
        libc, version = platform.libc_ver()
        found = tuple(int(part) for part in re.findall(r"\d+", version)[:2])
        if libc != "glibc" or found < MIN_GLIBC:
            needed = ".".join(map(str, MIN_GLIBC))
            raise ReleaseBinariesUnavailable(
                f"they need glibc {needed} or newer, and this system has {libc or 'another libc'} {version}".rstrip()
            )
    return target


def default_cache_dir() -> Path:
    base = os.environ.get("XDG_CACHE_HOME", "").strip()
    return (Path(base) if base else Path.home() / ".cache") / "monte" / "releases"


def install_release_binaries(
    version: str,
    *,
    cache_dir: Path | None = None,
    fetch: Callable[[str, Path], None] | None = None,
) -> dict[str, Path]:
    """Paths of the release's binaries, downloading them on first use."""
    stage = f"monte-v{version}-{release_target()}"
    root = default_cache_dir() if cache_dir is None else cache_dir
    installed = root / stage
    if not installed.is_dir():
        try:
            root.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(prefix=".download-", dir=root) as tmp:
                _download(version, stage, Path(tmp), fetch or _curl)
                # A rename, so an interrupted download never looks installed.
                try:
                    (Path(tmp) / "bin").rename(installed)
                except OSError:
                    if not installed.is_dir():  # Another run may have installed it.
                        raise
        except OSError as error:
            raise ReleaseBinariesUnavailable(f"installing v{version} failed: {error}") from error
    print(f"Using monte v{version} release binaries from {installed}", flush=True)
    return {name: installed / name for name in BINARY_ENV_VARS}


def _download(version: str, stage: str, tmp: Path, fetch: Callable[[str, Path], None]) -> None:
    archive_name = f"{stage}.tar.gz"
    url = f"{RELEASES_URL}/v{version}"
    sums = tmp / "SHA256SUMS"
    fetch(f"{url}/SHA256SUMS", sums)
    digests = dict(
        reversed(line.split(maxsplit=1)) for line in sums.read_text(encoding="utf-8").splitlines() if line.strip()
    )
    if archive_name not in digests:
        raise ReleaseBinariesUnavailable(f"v{version} has no {archive_name}")

    print(f"Downloading monte v{version} release binaries (about 90 MB, first run only)...", flush=True)
    archive = tmp / archive_name
    fetch(f"{url}/{archive_name}", archive)
    digest = hashlib.sha256()
    with archive.open("rb") as handle:
        while chunk := handle.read(1 << 20):
            digest.update(chunk)
    if digest.hexdigest() != digests[archive_name]:
        raise ReleaseBinariesUnavailable(f"{archive_name} does not match its published SHA-256 digest")

    bin_dir = tmp / "bin"
    bin_dir.mkdir()
    try:
        with tarfile.open(archive) as tar:
            for name in BINARY_ENV_VARS:
                member = tar.extractfile(f"{stage}/bin/{name}")
                if member is None:
                    raise ReleaseBinariesUnavailable(f"{archive_name} has no usable {name}")
                path = bin_dir / name
                with member, path.open("wb") as out:
                    shutil.copyfileobj(member, out)
                path.chmod(0o755)
    except (KeyError, tarfile.TarError) as error:
        raise ReleaseBinariesUnavailable(f"{archive_name} could not be unpacked: {error}") from error
    for name in BINARY_ENV_VARS:
        _check_runs(bin_dir / name)


def _check_runs(binary: Path) -> None:
    result = subprocess.run([str(binary), "--help"], capture_output=True, text=True)
    # Not the exit status: `strategy_simulation` prints its usage as an error.
    if "usage:" not in result.stdout + result.stderr:
        detail = (result.stderr.strip().splitlines() or [f"exit status {result.returncode}"])[0]
        raise ReleaseBinariesUnavailable(f"{binary.name} does not run here: {detail}")


def _curl(url: str, path: Path) -> None:
    # Not urllib: python.org's macOS Python has no CA certificates until the
    # user installs them, while curl uses the system's.
    if shutil.which("curl") is None:
        raise ReleaseBinariesUnavailable("downloading them needs `curl`")
    result = subprocess.run(
        ["curl", "--fail", "--location", "--proto", "=https", "--retry", "2", "--connect-timeout", "15",
         "--progress-bar", "--output", str(path), url]
    )
    if result.returncode != 0:
        raise ReleaseBinariesUnavailable(f"downloading {url} failed")
