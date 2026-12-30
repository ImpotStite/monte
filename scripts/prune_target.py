#!/usr/bin/env python3
"""Delete superseded copies of Monte's own crates from Cargo's target/.

Cargo names each artifact after a hash of its inputs, including the crate's
version and dependencies, and never deletes the old ones. After a few version
bumps and branch switches, target/debug holds many copies of the same test
binary. In each profile's directory (`debug`, `release`, `perf`), this deletes:

- builds older than the checkout's version. The version is part of the hash, so
  this checkout cannot use them, even when nothing newer has replaced them yet;
- all but the newest copies of the rest.

It keeps all third-party builds, which are small but slow to recompile. It also
deletes day-old directories that Monte's tests left in the temp directory.
Deleting too much only costs a rebuild.

Keep two copies unless space is very short. `cargo test` and `cargo build` can
resolve dependencies differently, giving two copies that are both in use but
look the same here; `--keep 1` deletes the older one.

"Newest" means last compiled, not last used: Cargo does not record reusing a
build. Returning to an older branch can therefore cost a rebuild after pruning.

    python3 scripts/prune_target.py            # keep the 2 newest copies
    python3 scripts/prune_target.py --if-below 25    # only if under 25 GB is free
    python3 scripts/prune_target.py --keep 1 --dry-run

Runs on Python 3.9, the system Python on the hosts that need it.
"""

import argparse
import fcntl
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from collections import Counter, defaultdict
from pathlib import Path

HASHED = re.compile(r"^(?P<name>.+)-(?P<hash>[0-9a-f]{16})(?:\..*)?$")
# rustc's incremental directories do not say which build variant they belong to.
# Allow for two per copy, a crate with and without its tests. Those of the large
# crates take about 1 GB each, and losing one makes a single rebuild slower.
INCREMENTAL_VARIANTS = 2
# Directories that Rust tests create and do not always delete. The first kind
# ends in a time in nanoseconds, the second in a process ID.
TEST_LEFTOVER = re.compile(r"^(monte-[a-z0-9_-]+-[0-9]{16,}|avro_decode_\w+_[0-9]+)$")
TEST_LEFTOVER_AGE = 24 * 60 * 60


def workspace_packages(root):
    """Names of the packages in this repo, which are the only ones pruned."""
    names = set()
    for manifest in [root / "Cargo.toml", *root.glob("crates/*/Cargo.toml")]:
        section = ""
        for line in manifest.read_text().splitlines():
            if line.startswith("["):
                section = line.strip()
            match = re.match(r'name\s*=\s*"([^"]+)"', line)
            if section == "[package]" and match:
                names.add(match.group(1))
    return names


def cargo_is_running():
    """Whether any cargo process is alive.

    Cargo releases its lock before running the tests it built, so the lock
    alone does not protect test binaries that have yet to start.
    """
    try:
        # `ps` rather than /proc, which macOS does not have.
        result = subprocess.run(
            ["ps", "-axo", "comm="], capture_output=True, text=True, check=True
        )
    except (OSError, subprocess.CalledProcessError):
        return True  # Cannot tell, so do not delete anything.
    names = {os.path.basename(line.strip()) for line in result.stdout.splitlines()}
    return bool(names & {"cargo", "cargo-nextest"})


def version_start(root):
    """When the checkout's version was committed, or 0 if that is unknown.

    Builds from before then have another version. A later build can too, if it
    came from an older branch; those are left to the limit on copies.
    """

    def git(*args):
        return subprocess.run(
            ["git", "-C", str(root), *args], capture_output=True, text=True, check=True
        ).stdout.strip()

    try:
        # A shallow clone seems to add every file in its oldest commit.
        if git("rev-parse", "--is-shallow-repository") != "false":
            return 0
        return int(git("log", "-1", "--format=%ct", "-G^version = ", "--", "Cargo.toml"))
    except (OSError, ValueError, subprocess.CalledProcessError):
        return 0


def superseded_units(debug, packages, keep, cutoff):
    """Hashes of builds from before `cutoff` or with `keep` newer equivalents."""
    groups = defaultdict(list)
    for unit in (debug / ".fingerprint").iterdir():
        match = HASHED.match(unit.name)
        if not match or match["name"] not in packages:
            continue
        for info in unit.glob("*.json"):
            try:
                data = json.loads(info.read_text())
                built = info.stat().st_mtime
            except (OSError, ValueError):
                continue
            # Everything that makes two builds different on purpose. What is
            # left out (dependencies, compiler, linker flags) is what changes
            # when one build replaces another.
            key = (
                match["name"],
                info.stem,
                data.get("target"),
                data.get("profile"),
                data.get("features"),
            )
            groups[key].append((built, match["hash"]))
    stale, current = set(), set()
    for units in groups.values():
        units.sort(reverse=True)
        for position, (built, unit_hash) in enumerate(units):
            is_current = position < keep and built >= cutoff
            (current if is_current else stale).add(unit_hash)
    return stale - current


def superseded_paths(root, debug, keep, cutoff):
    packages = workspace_packages(root)
    stale = superseded_units(debug, packages, keep, cutoff)
    inodes = set()
    for directory in ("deps", "examples", "build", ".fingerprint"):
        if (debug / directory).is_dir():
            for path in (debug / directory).iterdir():
                match = HASHED.match(path.name)
                if match and match["hash"] in stale:
                    if path.is_file():
                        inodes.add(path.stat().st_ino)
                    yield path

    # Cargo hard-links binaries to a name without a hash, which would keep a
    # deleted build's space in use. Leave those of `release`, where services and
    # scripts may be using them.
    if debug.name != "release":
        for directory in (debug, debug / "examples"):
            for path in directory.iterdir() if directory.is_dir() else ():
                if (
                    path.is_file()
                    and not HASHED.match(path.name)
                    and path.stat().st_ino in inodes
                ):
                    yield path

    # Test, example and binary crates are named after their file, so select
    # everything here: only workspace crates are compiled incrementally.
    if (debug / "incremental").is_dir():
        crates = defaultdict(list)
        for path in (debug / "incremental").iterdir():
            # `cargo check` and clippy write no object files. Count them
            # separately, so that running them does not push out the test
            # build's directories, which save the most time.
            compiled = any(path.glob("*/*.o"))
            crate = path.name.rpartition("-")[0]
            crates[crate, compiled].append((path.stat().st_mtime, path))
        for copies in crates.values():
            copies.sort(reverse=True)
            for position, (used, path) in enumerate(copies):
                if position >= keep * INCREMENTAL_VARIANTS or used < cutoff:
                    yield path


def test_leftovers():
    """Directories that Monte's tests left in the temp directory a day ago."""
    for entry in os.scandir(tempfile.gettempdir()):
        if not TEST_LEFTOVER.match(entry.name) or not entry.is_dir(follow_symlinks=False):
            continue
        stat = entry.stat(follow_symlinks=False)
        if stat.st_uid == os.getuid() and time.time() - stat.st_mtime > TEST_LEFTOVER_AGE:
            yield Path(entry.path)


def disk_usage(path, links):
    """Bytes freed by deleting `path`, given the `links` counted so far.

    Cargo hard-links some artifacts, so a file only frees its space once all of
    its links are deleted.
    """
    files = [path]
    if path.is_dir():
        files = [Path(top) / name for top, _, names in os.walk(path) for name in names]
    total = 0
    for file in files:
        stat = file.lstat()
        links[stat.st_ino] += 1
        if links[stat.st_ino] == stat.st_nlink:
            total += stat.st_blocks * 512
    return total


def delete(paths, dry_run):
    """Delete `paths` and return the bytes freed."""
    paths, links = list(paths), Counter()
    # Add up first: deleting a file lowers the link count of its other links.
    freed = sum(disk_usage(path, links) for path in paths)
    if not dry_run:
        for path in paths:
            if path.is_dir():
                # Something undeletable must not stop the rest being deleted.
                shutil.rmtree(path, ignore_errors=True)
            else:
                path.unlink()
    return freed


def prune(root, keep, dry_run=False):
    """Delete superseded builds and test leftovers; return the bytes freed."""
    if cargo_is_running():
        raise BlockingIOError("a cargo command is running")
    freed = delete(test_leftovers(), dry_run)
    cutoff = version_start(root)
    for fingerprints in sorted(root.glob("target/*/.fingerprint")):
        profile = fingerprints.parent
        with open(profile / ".cargo-lock", "a") as lock:
            # The lock Cargo holds while it builds.
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            freed += delete(superseded_paths(root, profile, keep, cutoff), dry_run)
    return freed


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--keep", type=int, default=2, help="copies to keep (default 2)")
    parser.add_argument(
        "--if-below", type=float, metavar="GB", help="do nothing with more disk space free"
    )
    parser.add_argument("--dry-run", action="store_true", help="only report the size")
    args = parser.parse_args()
    if args.keep < 1:
        parser.error("--keep must be at least 1")
    root = Path(__file__).resolve().parent.parent
    if args.if_below is not None:
        free = shutil.disk_usage(root).free / 2**30
        if free >= args.if_below:
            print(f"prune_target: nothing to do, {free:.0f} GB free")
            return 0
    try:
        freed = prune(root, args.keep, args.dry_run)
    except BlockingIOError:
        print("prune_target: skipped, a build or test is running", file=sys.stderr)
        return 1
    verb = "would free" if args.dry_run else "freed"
    print(f"prune_target: {verb} {freed / 2**30:.1f} GB of superseded builds and test leftovers")
    return 0


if __name__ == "__main__":
    sys.exit(main())
