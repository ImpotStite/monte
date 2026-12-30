from __future__ import annotations

import hashlib
import io
import os
from pathlib import Path
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import unittest
from unittest import mock

from monte import _release_binaries as release

STAGE = "monte-v1.2.3-x86_64-unknown-linux-gnu"
# Like the real `strategy_simulation`, prints its usage and exits 1.
WORKING = b"#!/bin/sh\necho 'usage: x' >&2\nexit 1\n"


def make_fetch(script: bytes = WORKING, *, corrupt: bool = False, names=tuple(release.BINARY_ENV_VARS)):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for name in names:
            info = tarfile.TarInfo(f"{STAGE}/bin/{name}")
            info.size = len(script)
            tar.addfile(info, io.BytesIO(script))
    archive = buffer.getvalue()
    sums = f"{hashlib.sha256(archive).hexdigest()}  {STAGE}.tar.gz\n"
    calls: list[str] = []

    def fetch(url: str, path: Path) -> None:
        calls.append(url)
        if url.endswith("SHA256SUMS"):
            path.write_text(sums, encoding="utf-8")
        else:
            path.write_bytes(archive + b"x" if corrupt else archive)

    return fetch, calls


class ReleaseBinariesTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.cache = self.root / "cache"
        (self.root / "pyproject.toml").write_text('[project]\nversion = "1.2.3"\n', encoding="utf-8")
        for patcher in (
            mock.patch.dict(os.environ, {"PATH": os.environ["PATH"]}, clear=True),
            mock.patch.object(release, "release_target", return_value="x86_64-unknown-linux-gnu"),
            mock.patch("builtins.print"),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def install(self, fetch) -> dict[str, Path]:
        return release.install_release_binaries("1.2.3", cache_dir=self.cache, fetch=fetch)

    def test_installs_once_and_reuses(self) -> None:
        fetch, calls = make_fetch()
        binaries = self.install(fetch)
        for path in binaries.values():
            self.assertTrue(os.access(path, os.X_OK))
        self.assertEqual(self.install(fetch), binaries)
        self.assertEqual(len(calls), 2)
        self.assertEqual([path.name for path in self.cache.iterdir()], [STAGE])

    def test_bad_downloads_install_nothing(self) -> None:
        cases = {
            "digest": make_fetch(corrupt=True),
            "does not run here": make_fetch(b"#!/bin/sh\necho 'GLIBC not found' >&2\nexit 1\n"),
            "unpacked": make_fetch(names=("signal_sampling",)),
        }
        for message, (fetch, _) in cases.items():
            with self.subTest(message), self.assertRaisesRegex(release.ReleaseBinariesUnavailable, message):
                self.install(fetch)
            self.assertEqual(list(self.cache.iterdir()), [])

    def test_builds_from_source_when_the_checkout_suggests_it(self) -> None:
        self.assertIsNone(release.source_build_reason(self.root, {}))
        for name in ("MONTE_CARGO_PROFILE", "MONTE_CARGO_MANIFEST_PATH", "MONTE_SIGNAL_SAMPLING_BINARY"):
            self.assertIn(name, release.source_build_reason(self.root, {name: "x"}))

        debug = self.root / "target" / "debug"
        debug.mkdir(parents=True)
        (debug / "signal_sampling").touch()
        self.assertIsNone(release.source_build_reason(self.root, {}))
        (debug / "strategy_simulation").touch()
        self.assertIn("built them before", release.source_build_reason(self.root, {}))

    def test_rust_edits_build_from_source(self) -> None:
        subprocess.run(["git", "init", "-q", str(self.root)], check=True)
        self.assertIsNone(release.source_build_reason(self.root, {}))
        (self.root / "crates").mkdir()
        (self.root / "crates" / "lib.rs").touch()
        self.assertIn("uncommitted Rust", release.source_build_reason(self.root, {}))

    def test_selects_release_binaries(self) -> None:
        paths = {name: Path("/r") / name for name in release.BINARY_ENV_VARS}
        with mock.patch.object(release, "install_release_binaries", return_value=paths) as install:
            self.assertTrue(release.use_release_binaries(self.root))
        install.assert_called_once_with("1.2.3")
        self.assertEqual(os.environ["MONTE_SIGNAL_SAMPLING_BINARY"], "/r/signal_sampling")

    def test_falls_back_to_cargo_or_explains(self) -> None:
        failure = release.ReleaseBinariesUnavailable("no network")
        with mock.patch.object(release, "install_release_binaries", side_effect=failure):
            with mock.patch.object(release.shutil, "which", return_value="/usr/bin/cargo"):
                self.assertFalse(release.use_release_binaries(self.root))
            with mock.patch.object(release.shutil, "which", return_value=None):
                with self.assertRaisesRegex(SystemExit, "(?s)no network.*rustup"):
                    release.use_release_binaries(self.root)

    def test_build_flag_overrides_prebuilt_binaries(self) -> None:
        for name in release.BINARY_ENV_VARS.values():
            os.environ[name] = "/mine"
        with mock.patch.object(release.shutil, "which", return_value=None):
            self.assertFalse(release.use_release_binaries(self.root))
        with mock.patch.object(release.shutil, "which", return_value="/usr/bin/cargo"):
            self.assertFalse(release.use_release_binaries(self.root, build=True))
        self.assertEqual(os.environ["MONTE_SIGNAL_SAMPLING_BINARY"], "")

    def test_needs_only_the_named_binaries(self) -> None:
        os.environ["MONTE_STRATEGY_SIMULATION_BINARY"] = "/mine"
        with mock.patch.object(release.shutil, "which", return_value=None):
            self.assertFalse(release.use_release_binaries(self.root, ["strategy_simulation"]))
            with self.assertRaises(SystemExit):
                release.use_release_binaries(self.root)

    def test_reads_sampling_settings_from_dotenv(self) -> None:
        dotenv = self.root / ".env"
        dotenv.write_text("MONTE_CARGO_PROFILE=release\n", encoding="utf-8")
        self.assertIn("MONTE_CARGO_PROFILE", release.source_build_reason(self.root))
        dotenv.write_text("MONTE_SIGNAL_SAMPLING_BINARY=/mine\n", encoding="utf-8")
        self.assertIn("MONTE_SIGNAL_SAMPLING_BINARY", release.source_build_reason(self.root))


class ReleaseTargetTests(unittest.TestCase):
    def test_supported_and_unsupported_machines(self) -> None:
        cases = [
            ("Linux", "x86_64", ("glibc", "2.39"), "x86_64-unknown-linux-gnu"),
            ("Linux", "x86_64", ("glibc", "2.34"), None),
            ("Linux", "x86_64", ("", ""), None),
            ("Linux", "aarch64", ("glibc", "2.39"), None),
            ("Darwin", "arm64", ("", ""), "aarch64-apple-darwin"),
            ("Darwin", "x86_64", ("", ""), None),
        ]
        for system, machine, libc, expected in cases:
            with (
                self.subTest(system=system, machine=machine, libc=libc),
                mock.patch.object(release.platform, "system", return_value=system),
                mock.patch.object(release.platform, "machine", return_value=machine),
                mock.patch.object(release.platform, "libc_ver", return_value=libc),
            ):
                if expected is None:
                    with self.assertRaises(release.ReleaseBinariesUnavailable):
                        release.release_target()
                else:
                    self.assertEqual(release.release_target(), expected)


if __name__ == "__main__":
    unittest.main()
