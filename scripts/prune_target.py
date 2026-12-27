#!/usr/bin/env python3
"""Delete superseded copies of Monte's own crates from Cargo's target/debug.

Cargo names each artifact after a hash of its inputs, including the crate's
version and dependencies, and never deletes the old ones. After a few version
bumps and branch switches, target/debug holds many copies of the same test
binary. This keeps the newest copies of each and all third-party builds, which
are small but slow to recompile. Deleting too much only costs a rebuild.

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
from collections import Counter, defaultdict
from pathlib import Path

HASHED = re.compile(r"^(?P<name>.+)-(?P<hash>[0-9a-f]{16})(?:\..*)?$")
# rustc's incremental directories do not say which build variant they belong to.
# Allow for two per copy, a crate with and without its tests. Those of the large
# crates take about 1 GB each, and losing one makes a single rebuild slower.
INCREMENTAL_VARIANTS = 2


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


def superseded_units(debug, packages, keep):
    """Hashes of builds that have at least `keep` newer equivalents."""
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
        current.update(unit_hash for _, unit_hash in units[:keep])
        stale.update(unit_hash for _, unit_hash in units[keep:])
    return stale - current


def superseded_paths(root, debug, keep):
    packages = workspace_packages(root)
    stale = superseded_units(debug, packages, keep)
    for directory in ("deps", "examples", "build", ".fingerprint"):
        if (debug / directory).is_dir():
            for path in (debug / directory).iterdir():
                match = HASHED.match(path.name)
                if match and match["hash"] in stale:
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
            for _, path in copies[keep * INCREMENTAL_VARIANTS :]:
                yield path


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


def prune(root, keep, dry_run=False):
    """Delete superseded builds and return the bytes freed."""
    debug = root / "target" / "debug"
    if not (debug / ".fingerprint").is_dir():
        return 0
    if cargo_is_running():
        raise BlockingIOError("a cargo command is running")
    with open(debug / ".cargo-lock", "a") as lock:
        # The lock Cargo holds while it builds.
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        paths, links = list(superseded_paths(root, debug, keep)), Counter()
        # Add up first: deleting a file lowers the link count of its other links.
        freed = sum(disk_usage(path, links) for path in paths)
        if not dry_run:
            for path in paths:
                if path.is_dir():
                    shutil.rmtree(path)
                else:
                    path.unlink()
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
    print(f"prune_target: {verb} {freed / 2**30:.1f} GB of superseded builds")
    return 0


if __name__ == "__main__":
    sys.exit(main())
