"""Tests for scripts/release/publish-release.sh against a fake `gh`.

The fake keeps one release, its tag, and its assets in a JSON state file and
answers the exact `gh` calls the script makes.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import textwrap
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = REPO_ROOT / "scripts" / "release" / "publish-release.sh"
TAG = "v0.1.0"
SHA = "a" * 40
NOTES = "## 0.1.0 (2026-12-22)\n\n### Features\n\n* **signals:** add a signal"
GLIBC_NOTE = "Linux binaries need glibc 2.39 or newer (Ubuntu 24.04, Debian 13 or newer)."
ARCHIVES = ["monte-v0.1.0-x86_64-unknown-linux-gnu.tar.gz", "monte-v0.1.0-aarch64-apple-darwin.tar.gz"]

FAKE_GH = textwrap.dedent(
    """\
    import hashlib, json, os, re, sys

    path = os.environ["FAKE_GH_STATE"]
    with open(path) as f:
        state = json.load(f)
    args = sys.argv[1:]
    state["calls"].append(args)
    release = state["release"]

    def save():
        with open(path, "w") as f:
            json.dump(state, f)

    if args[0] == "api":
        url = args[1]
        if re.fullmatch(r"repos/[^/]+/[^/]+/releases\\?per_page=100", url):
            tag = re.search(r'select\\(\\.tag_name == "([^"]+)"\\)', args[-1]).group(1)
            if release and release["tag_name"] == tag:
                print(f"{release['id']} {str(release['draft']).lower()} {str(release['immutable']).lower()}")
        elif re.fullmatch(r"repos/[^/]+/[^/]+/releases/\\d+/assets\\?per_page=100", url):
            for asset in release["assets"]:
                print(f"{asset['name']} {asset['digest']}")
        elif re.fullmatch(r"repos/[^/]+/[^/]+/releases/\\d+", url):
            print(release["body"])
        elif "/git/ref/tags/" in url:
            print(f"{state['tag']['type']} {state['tag']['sha']}")
        elif "/git/tags/" in url:
            print(state["tag"]["target"])
        else:
            sys.exit(f"fake gh: unexpected api call {args}")
    elif args[:2] == ["release", "upload"]:
        assert release["draft"], "upload to a published release"
        for file in args[3:]:
            if file == "--clobber":
                continue
            name = os.path.basename(file)
            with open(file, "rb") as f:
                digest = "sha256:" + hashlib.sha256(f.read()).hexdigest()
            release["assets"] = [a for a in release["assets"] if a["name"] != name]
            release["assets"].append({"name": name, "digest": digest})
    elif args[:2] == ["release", "edit"]:
        notes_file = args[args.index("--notes-file") + 1]
        with open(notes_file) as f:
            release["body"] = f.read()
        if "--draft=false" in args:
            release["draft"] = False
            release["immutable"] = state["immutable_on_publish"]
    else:
        sys.exit(f"fake gh: unexpected call {args}")
    save()
    """
)


class PublishReleaseTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.dist = self.tmp / "dist"
        self.dist.mkdir()
        sums = []
        for name in ARCHIVES:
            data = f"archive {name}".encode()
            (self.dist / name).write_bytes(data)
            line = f"{hashlib.sha256(data).hexdigest()}  {name}\n"
            (self.dist / f"{name}.sha256").write_text(line)
            sums.append(line)
        (self.dist / "SHA256SUMS").write_text("".join(sums))
        bin_dir = self.tmp / "bin"
        bin_dir.mkdir()
        gh = bin_dir / "gh"
        gh.write_text(f"#!{sys.executable}\n{FAKE_GH}")
        gh.chmod(0o755)
        self.path = f"{bin_dir}{os.pathsep}{os.environ['PATH']}"
        self.state_file = self.tmp / "state.json"
        self.state = {
            "release": {
                "id": 7,
                "tag_name": TAG,
                "draft": True,
                "immutable": False,
                "body": "notes release-please wrote",
                "assets": [],
            },
            "tag": {"type": "commit", "sha": SHA},
            "immutable_on_publish": True,
            "calls": [],
        }

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def run_script(self) -> subprocess.CompletedProcess[str]:
        self.state_file.write_text(json.dumps(self.state))
        env = {
            "PATH": self.path,
            "FAKE_GH_STATE": str(self.state_file),
            "GH_REPO": "monad-xyz/monte",
            "TAG": TAG,
            "SHA": SHA,
            "NOTES": NOTES,
            "DIST": str(self.dist),
            "RUNNER_TEMP": str(self.tmp),
        }
        result = subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True)
        self.state = json.loads(self.state_file.read_text())
        return result

    def expected_assets(self) -> list[dict[str, str]]:
        names = [*ARCHIVES, *(f"{name}.sha256" for name in ARCHIVES), "SHA256SUMS"]
        return sorted(
            ({"name": n, "digest": "sha256:" + hashlib.sha256((self.dist / n).read_bytes()).hexdigest()}
             for n in names),
            key=lambda asset: asset["name"],
        )

    def published(self) -> bool:
        return any(call[:2] == ["release", "edit"] for call in self.state["calls"])

    def test_publishes_the_build_with_the_prepare_jobs_notes(self) -> None:
        result = self.run_script()

        self.assertEqual(result.returncode, 0, result.stderr)
        release = self.state["release"]
        self.assertFalse(release["draft"])
        self.assertEqual(release["body"], f"{NOTES}\n\n{GLIBC_NOTE}\n")
        self.assertEqual(sorted(release["assets"], key=lambda a: a["name"]), self.expected_assets())

    def test_refuses_a_draft_with_an_extra_asset(self) -> None:
        self.state["release"]["assets"].append({"name": "install.sh", "digest": "sha256:" + "0" * 64})

        result = self.run_script()

        self.assertEqual(result.returncode, 1)
        self.assertIn("assets differ from the build", result.stderr)
        self.assertIn("> install.sh", result.stdout)
        self.assertTrue(self.state["release"]["draft"])
        self.assertFalse(self.published())

    def test_refuses_a_tag_at_another_commit(self) -> None:
        self.state["tag"]["sha"] = "b" * 40

        result = self.run_script()

        self.assertEqual(result.returncode, 1)
        self.assertIn(f"tag {TAG} is at {'b' * 40}, not {SHA}", result.stderr)
        self.assertFalse(any(call[:2] == ["release", "upload"] for call in self.state["calls"]))

    def test_follows_an_annotated_tag_to_its_commit(self) -> None:
        self.state["tag"] = {"type": "tag", "sha": "c" * 40, "target": SHA}

        result = self.run_script()

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(self.state["release"]["draft"])

    def test_refuses_a_release_that_is_not_immutable(self) -> None:
        self.state["immutable_on_publish"] = False

        result = self.run_script()

        self.assertEqual(result.returncode, 1)
        self.assertIn("is not immutable", result.stderr)

    def test_rerun_after_publishing_only_checks(self) -> None:
        self.assertEqual(self.run_script().returncode, 0)
        self.state["calls"] = []

        result = self.run_script()

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("already published", result.stdout)
        self.assertFalse(self.published())

    def test_rerun_refuses_published_notes_that_differ(self) -> None:
        self.assertEqual(self.run_script().returncode, 0)
        self.state["release"]["body"] = "edited"

        result = self.run_script()

        self.assertEqual(result.returncode, 1)
        self.assertIn("notes differ", result.stderr)

    def test_fails_without_a_release(self) -> None:
        self.state["release"] = None

        result = self.run_script()

        self.assertEqual(result.returncode, 1)
        self.assertIn(f"no release for {TAG}", result.stderr)


if __name__ == "__main__":
    unittest.main()
