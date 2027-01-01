from __future__ import annotations

import fcntl
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest import mock

REPO = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location(
    "prune_target", REPO / "scripts" / "prune_target.py"
)
prune_target = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(prune_target)


class PruneTargetTests(unittest.TestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.debug = self.root / "target" / "debug"
        for name in ("deps", "examples", "build", "incremental", ".fingerprint"):
            (self.debug / name).mkdir(parents=True)
        (self.root / "Cargo.toml").write_text("[workspace]\n")
        manifest = self.root / "crates" / "core" / "Cargo.toml"
        manifest.parent.mkdir(parents=True)
        manifest.write_text(
            '[package]\nname = "monte-core"\n[[bin]]\nname = "serde"\n'
        )
        # Keep the tests away from the real temp directory.
        self.temp = self.root / "tmp"
        self.temp.mkdir()
        gettempdir = mock.patch.object(
            prune_target.tempfile, "gettempdir", return_value=str(self.temp)
        )
        gettempdir.start()
        self.addCleanup(gettempdir.stop)
        patcher = mock.patch.object(prune_target, "cargo_is_running", return_value=False)
        self.cargo_is_running = patcher.start()
        self.addCleanup(patcher.stop)

    def _unit(self, number: int, package="monte-core", stem="lib-monte_core", profile=1):
        """Create one build; a higher `number` is a newer one."""
        unit_hash = f"{number:016x}"
        unit = self.debug / ".fingerprint" / f"{package}-{unit_hash}"
        unit.mkdir()
        info = unit / f"{stem}.json"
        info.write_text(json.dumps({"target": 1, "profile": profile, "features": "[]"}))
        os.utime(info, (number, number))
        crate = package.replace("-", "_")
        artifacts = [
            self.debug / "deps" / f"lib{crate}-{unit_hash}.rlib",
            self.debug / "deps" / f"{crate}-{unit_hash}",
        ]
        for artifact in artifacts:
            artifact.write_bytes(b"x" * 5000)
        return [unit, *artifacts]

    def _exist(self, paths) -> set[bool]:
        return {path.exists() for path in paths}

    def test_keeps_the_newest_copies(self) -> None:
        old, middle, new = (self._unit(number) for number in (1, 2, 3))

        self.assertGreater(prune_target.prune(self.root, keep=2), 0)
        self.assertEqual(self._exist(old), {False})
        self.assertEqual(self._exist(middle + new), {True})

        prune_target.prune(self.root, keep=1)
        self.assertEqual(self._exist(middle), {False})
        self.assertEqual(self._exist(new), {True})

    def test_keeps_different_variants_of_a_crate(self) -> None:
        paths = [
            *self._unit(1),
            *self._unit(2, profile=2),
            *self._unit(3, stem="test-lib-monte_core"),
        ]
        prune_target.prune(self.root, keep=1)
        self.assertEqual(self._exist(paths), {True})

    def test_keeps_third_party_builds(self) -> None:
        # `serde` is also the name of a binary in the workspace manifest.
        paths = [*self._unit(1, package="serde"), *self._unit(2, package="serde")]
        prune_target.prune(self.root, keep=1)
        self.assertEqual(self._exist(paths), {True})

    def test_prunes_incremental_directories_by_age(self) -> None:
        directories = []
        for age in range(4):
            path = self.debug / "incremental" / f"monte_core-{age}abc"
            path.mkdir()
            os.utime(path, (age, age))
            directories.append(path)
        prune_target.prune(self.root, keep=1)
        self.assertEqual(self._exist(directories[:2]), {False})
        self.assertEqual(self._exist(directories[2:]), {True})

    def test_checks_do_not_push_out_incremental_test_builds(self) -> None:
        compiled, checked = [], []
        for age in range(8):
            path = self.debug / "incremental" / f"monte_core-{age}abc"
            session = path / "s-session"
            session.mkdir(parents=True)
            (session / "dep-graph.bin").touch()
            if age < 2:
                (session / "unit.o").touch()
            os.utime(path, (age, age))
            (compiled if age < 2 else checked).append(path)
        prune_target.prune(self.root, keep=2)
        self.assertEqual(self._exist(compiled), {True})
        self.assertEqual(self._exist(checked[:2]), {False})
        self.assertEqual(self._exist(checked[2:]), {True})

    def _version_started(self, when: int) -> None:
        patcher = mock.patch.object(prune_target, "version_start", return_value=when)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_prunes_older_versions_even_if_nothing_replaced_them(self) -> None:
        old, new = self._unit(1), self._unit(3)
        other_variant = self._unit(2, profile=2)
        third_party = self._unit(4, package="serde")
        os.utime(third_party[0] / "lib-monte_core.json", (1, 1))
        incremental = []
        for age in (1, 3):
            path = self.debug / "incremental" / f"monte_core-{age}abc"
            path.mkdir()
            os.utime(path, (age, age))
            incremental.append(path)
        self._version_started(3)

        prune_target.prune(self.root, keep=2)
        self.assertEqual(self._exist([*old, *other_variant, incremental[0]]), {False})
        self.assertEqual(self._exist([*new, *third_party, incremental[1]]), {True})

    def test_prunes_every_profile_but_keeps_release_binaries(self) -> None:
        for profile, kept in (("perf", False), ("release", True)):
            with self.subTest(profile=profile):
                old = self._unit(1)
                self.debug.rename(self.debug.with_name(profile))
                (self.debug / "deps").mkdir(parents=True)
                (self.debug / ".fingerprint").mkdir()
                directory = self.debug.with_name(profile)
                artifact = directory / "deps" / old[2].name
                binary = directory / "monte_core"
                os.link(artifact, binary)
                self._version_started(2)
                prune_target.prune(self.root, keep=2)
                self.assertFalse(artifact.exists())
                self.assertEqual(binary.exists(), kept)

    def test_deletes_only_old_test_leftovers(self) -> None:
        names = {
            "monte-run-output-1798574933616626083": True,
            "avro_decode_empty_80938": True,
            "monte-run-output-1798574933616626084": False,  # recent
            "monte-akash-review3.A0aVVJ": False,
            "monte-research-20261230": False,
            "someone-elses-1798574933616626083": False,
        }
        for name in names:
            (self.temp / name).mkdir()
            if not name.endswith("084"):
                os.utime(self.temp / name, (1, 1))
        prune_target.prune(self.root, keep=2)
        self.assertEqual(
            {name: not (self.temp / name).exists() for name in names}, names
        )

    def test_dry_run_deletes_nothing(self) -> None:
        paths = [*self._unit(1), *self._unit(2)]
        self.assertGreater(prune_target.prune(self.root, keep=1, dry_run=True), 0)
        self.assertEqual(self._exist(paths), {True})

    def test_counts_hard_links_only_when_all_are_deleted(self) -> None:
        old = self._unit(1)
        self._unit(2)
        # A link that pruning does not delete.
        kept = self.root / "monte_core"
        os.link(old[2], kept)
        with_link = prune_target.prune(self.root, keep=1, dry_run=True)
        size = kept.stat().st_blocks * 512
        kept.unlink()
        os.link(old[2], self.debug / "deps" / f"extra-{1:016x}")
        # Deleting frees nothing until the last link goes, and counts it once.
        for dry_run in (True, False):
            freed = prune_target.prune(self.root, keep=1, dry_run=dry_run)
            self.assertEqual(freed, with_link + size)

    def test_does_nothing_during_a_build_or_test(self) -> None:
        paths = [*self._unit(1), *self._unit(2)]
        with open(self.debug / ".cargo-lock", "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            with self.assertRaises(BlockingIOError):
                prune_target.prune(self.root, keep=1)
        self.cargo_is_running.return_value = True
        with self.assertRaises(BlockingIOError):
            prune_target.prune(self.root, keep=1)
        self.assertEqual(self._exist(paths), {True})

    def test_if_below_checks_free_space(self) -> None:
        for free_gb, pruned in ((30, False), (20, True)):
            with (
                self.subTest(free_gb=free_gb),
                mock.patch("sys.argv", ["prune_target.py", "--if-below", "25"]),
                mock.patch("builtins.print"),
                mock.patch.object(prune_target, "prune", return_value=0) as prune,
                mock.patch.object(
                    prune_target.shutil,
                    "disk_usage",
                    return_value=mock.Mock(free=free_gb * 2**30),
                ),
            ):
                self.assertEqual(prune_target.main(), 0)
                self.assertEqual(prune.called, pruned)

    def test_without_a_build_directory(self) -> None:
        shutil.rmtree(self.root / "target")
        self.assertEqual(prune_target.prune(self.root, keep=1), 0)


class VersionStartTests(unittest.TestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "repo"
        self.root.mkdir()

    def _git(self, *args: str, when: int = 1_700_000_000) -> None:
        date = f"{when} +0000"
        identity = ["-c", "user.name=t", "-c", "user.email=t@example.com"]
        subprocess.run(
            ["git", "-C", str(self.root), *identity, "-c", "commit.gpgsign=false", *args],
            check=True,
            capture_output=True,
            env={**os.environ, "GIT_COMMITTER_DATE": date, "GIT_AUTHOR_DATE": date},
        )

    def _commit(self, manifest: str, when: int) -> None:
        (self.root / "Cargo.toml").write_text(manifest)
        self._git("add", "Cargo.toml")
        self._git("commit", "-m", "x", when=when)

    def test_is_the_commit_that_set_the_version(self) -> None:
        self._git("init")
        self._commit('version = "1"\n', 1_700_000_000)
        self._commit('version = "2"\n', 1_700_000_100)
        self._commit('version = "2"\nedition = "2024"\n', 1_700_000_200)
        self.assertEqual(prune_target.version_start(self.root), 1_700_000_100)

        clone = self.root.with_name("shallow")
        self._git("clone", "--depth=1", self.root.as_uri(), str(clone))
        self.assertEqual(prune_target.version_start(clone), 0)

    def test_is_unknown_outside_a_repository(self) -> None:
        self.assertEqual(prune_target.version_start(self.root), 0)


class CargoIsRunningTests(unittest.TestCase):
    def _with_ps(self, **result) -> bool:
        with mock.patch.object(prune_target.subprocess, "run", **result):
            return prune_target.cargo_is_running()

    def test_reads_process_names(self) -> None:
        for output, expected in (
            ("bash\ncargo\n", True),
            # macOS prints the full path.
            ("/bin/zsh\n/Users/me/.cargo/bin/cargo\n", True),
            ("bash\ncargo-watcher\n", False),
        ):
            with self.subTest(output=output):
                process = mock.Mock(stdout=output)
                self.assertEqual(self._with_ps(return_value=process), expected)

    def test_assumes_a_build_when_processes_cannot_be_listed(self) -> None:
        self.assertTrue(self._with_ps(side_effect=FileNotFoundError))


class DiskGuardTests(unittest.TestCase):
    def _run(self, command: str, block_gb: int, warn_gb: int) -> tuple[str, list[str]]:
        """Run the hook against a stub prune script; return its output and calls."""
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "scripts").mkdir()
            (root / "scripts" / "prune_target.py").write_text(
                "import sys\n"
                f"open({str(root / 'calls')!r}, 'a').write(sys.argv[2] + '\\n')\n"
            )
            result = subprocess.run(
                [str(REPO / ".claude/hooks/disk-guard.sh"), "pre"],
                input=json.dumps({"tool_input": {"command": command}}),
                env={
                    **os.environ,
                    "CLAUDE_PROJECT_DIR": temp,
                    "DISK_GUARD_BLOCK_GB": str(block_gb),
                    "DISK_GUARD_WARN_GB": str(warn_gb),
                },
                capture_output=True,
                text=True,
                check=True,
            )
            calls = root / "calls"
            return result.stdout, calls.read_text().split() if calls.exists() else []

    def test_leaves_builds_alone_with_enough_space(self) -> None:
        self.assertEqual(self._run("cargo test", 0, 0), ("", []))

    def test_prunes_and_allows_when_space_is_low(self) -> None:
        self.assertEqual(self._run("cargo test", 0, 10**6), ("", ["2"]))

    def test_denies_when_pruning_is_not_enough(self) -> None:
        output, calls = self._run("cargo test", 10**6, 10**6)
        self.assertEqual(calls, ["2", "1"])
        decision = json.loads(output)["hookSpecificOutput"]
        self.assertEqual(decision["permissionDecision"], "deny")

    def test_codex_runs_it_from_a_subdirectory(self) -> None:
        config = json.loads((REPO / ".codex/hooks.json").read_text())
        command = config["hooks"]["PreToolUse"][0]["hooks"][0]["command"]
        env = {k: v for k, v in os.environ.items() if k != "CLAUDE_PROJECT_DIR"}
        # A huge block threshold, and a command that lets the build through, so
        # that this never prunes the real target directory.
        env["DISK_GUARD_BLOCK_GB"] = str(10**6)
        result = subprocess.run(
            ["bash", "-c", command],
            input=json.dumps({"tool_input": {"command": "DISK_GUARD_OK=1 cargo test"}}),
            cwd=REPO / "tests",
            env=env,
            capture_output=True,
            text=True,
        )
        self.assertEqual((result.returncode, result.stdout, result.stderr), (0, "", ""))

    def test_ignores_other_commands(self) -> None:
        self.assertEqual(self._run("git status", 10**6, 10**6), ("", []))


if __name__ == "__main__":
    unittest.main()
