"""Offline replay preflight. See docs/market-data-quality.md for the dataset contract."""

from __future__ import annotations

import argparse
from array import array
from bisect import bisect_left
from collections import Counter
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from .fallback import get_tardis_shift_ns, uncovered_intervals
from .segment_paths import parse_avro_window

SECOND = 10**9
VERSION = 10
SEED_LOOKBACK_NS = 901 * SECOND
DAY = 86_400 * SECOND
DEFAULTS = dict(gap_ns=60 * SECOND, flat_ns=300 * SECOND, peer_moves=10, trades=3)


def _utc(ns):
    return datetime.fromtimestamp(ns // SECOND, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S") + f".{ns % SECOND:09d}Z"


def _policy(spec, name):
    policy = DEFAULTS | spec.get("thresholds", {}) | spec["feeds"][name].get("thresholds", {})
    if policy.keys() != DEFAULTS.keys() or any(type(n) is not int or n <= 0 for n in policy.values()):
        raise ValueError(f"invalid thresholds for {name}")
    return policy


def _paths(partition, start, end):
    sidecar = partition / "legacy-market.json"
    if sidecar.is_file():
        yield sidecar
    # Match replay's date partitioning, one-second discovery slack and
    # fifteen-minute snapshot seed lookback.
    day = 86400 * SECOND
    for index in range((start - SEED_LOOKBACK_NS) // day, (end + SECOND) // day + 1):
        date = datetime.fromtimestamp(index * 86400, timezone.utc)
        yield from sorted((partition / date.strftime("%Y/%m/%d")).glob("*.avro"))


def _inventory(spec):
    """Pin files, including headers and legacy definitions, before replay."""
    start, end = spec["start_ns"], spec["end_ns"]
    if not spec["feeds"] or not 0 <= start < end < 2**63:
        raise ValueError("need feeds and a nonempty UTC nanosecond range")
    if set(spec) - {"primary", "fallback", "feeds", "start_ns", "end_ns", "colo", "thresholds"}:
        raise ValueError("unknown dataset option")
    files = {}
    for name, source, root, partition in _partitions(spec):
        for path in _paths(partition, start, end):
            if path.suffix == ".avro":
                window = parse_avro_window(path)
                if window is None:
                    continue
                a, b = window
                if a > end + SECOND or (b is not None and b < start - SEED_LOOKBACK_NS):
                    continue
            key = str(Path(source) / path.relative_to(root))
            if key in files:
                raise ValueError(f"shared partition {key} is ambiguous")
            st = path.stat()
            files[key] = dict(
                path=str(path.resolve()),
                stat=[st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns],
                instrument=name,
            )
    return files


def _partitions(spec):
    for name, feed in spec["feeds"].items():
        _policy(spec, name)
        if "." not in name or set(feed) - {"primary", "fallback", "asset", "thresholds", "scalar"}:
            raise ValueError(f"invalid feed {name}")
        for source in ("primary", "fallback"):
            if source == "fallback":
                if not feed.get(source):
                    continue
                if get_tardis_shift_ns(name, spec["colo"]) != 0:
                    raise ValueError(f"{name} fallback must be same-colo")
            root = Path(spec[source]).resolve()
            paths = feed[source] if isinstance(feed[source], list) else [feed[source]]
            if not paths:
                raise ValueError(f"missing {source} partition for {name}")
            for path in paths:
                rel = Path(path)
                if (
                    rel.is_absolute()
                    or ".." in rel.parts
                    or not rel.parts
                    or (rel.parts[0] == "tardis") != (source == "fallback")
                ):
                    raise ValueError(f"invalid {source} partition {rel}")
                yield name, source, root, root / rel


def _hash(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for data in iter(lambda: f.read(1024**2), b""):
            h.update(data)
    return h.hexdigest()


def _key(spec, hashes):
    metadata = os.environ.get("INSTRUMENT_METADATA_PATH")
    metadata_hash = _hash(metadata) if metadata else None
    return hashlib.sha256(
        json.dumps([VERSION, DEFAULTS, spec, hashes, metadata_hash], sort_keys=True).encode()
    ).hexdigest()


def verify(spec: dict, output: Path | str, *, rehash=False) -> dict:
    """Return replay environment only for the exact approved dataset and policy."""
    m = json.loads((Path(output) / "approved.json").read_text())
    if m.get("version") != VERSION or not m["report"]["approved"]:
        raise ValueError("invalid approval")
    files = _inventory(spec)
    if m["files"] != files or m["key"] != _key(spec, m["sha256"]):
        raise ValueError("dataset or policy changed")
    if rehash and any(_hash(files[k]["path"]) != digest for k, digest in m["sha256"].items()):
        raise ValueError("content changed")
    view = Path(m["view"])
    expected = _links(files, m["report"]["sources"])
    directories = {parent for path in expected for parent in path.parents}
    actual = set()
    for path in view.rglob("*"):
        relative = path.relative_to(view)
        if path.is_symlink():
            if str(path.readlink()) != expected.get(relative):
                raise ValueError("staged link changed")
            actual.add(relative)
        elif not path.is_dir() or relative not in directories:
            raise ValueError("staged view changed")
    if not view.is_dir() or actual != expected.keys():
        raise ValueError("staged view changed")
    # Funding is simulation-specific. Keep its mutable cache outside the
    # exact file inventory verified above, even when the view is rebuilt.
    return _env(view, spec) | {"MONTE_FUNDING_ROOT": str(Path(output).resolve() / "univ")}


def _env(view, spec):
    return dict(
        MARKET_DATA_ROOT=str(view / "primary"),
        MARKET_DATA_FALLBACK_ROOT="",
        MARKET_DATA_COLO=spec["colo"],
    )


def _scan(spec, name, view, binary):
    env = _env(view, spec)
    feed = spec["feeds"][name]
    policy = _policy(spec, name)
    request = dict(
        root=env["MARKET_DATA_ROOT"],
        fallback=None,
        colo=spec["colo"],
        instrument=name,
        start_ns=spec["start_ns"],
        end_ns=spec["end_ns"],
        gap_ns=policy["gap_ns"],
        flat_ns=policy["flat_ns"],
        scalar=feed.get("scalar", False),
    )
    r = subprocess.run([binary], input=json.dumps(request), capture_output=True, text=True)
    r.check_returncode()
    result = json.loads(r.stdout)
    if result.pop("version", None) != VERSION:
        raise ValueError(f"incompatible scanner {binary}, rebuild market_data_quality for detector version {VERSION}")
    return result


def _daily_ns(issue):
    """How long `issue` lasted on each UTC day it touches."""
    a, b = issue["start_ns"], issue["end_ns"]
    return {day: min(b, (day + 1) * DAY) - max(a, day * DAY) for day in range(a // DAY, (b - 1) // DAY + 1)}


def _brief(issue, invalid_ns, gap_ns):
    """Whether a feed's book soon recovered, and was seldom invalid that day.

    Strategies hold while a book is empty or crossed, so a brief one costs only
    that time. A long one, or many, means the feed is unsound.
    """
    return issue["end_ns"] - issue["start_ns"] < gap_ns and all(invalid_ns[day] < gap_ns for day in _daily_ns(issue))


def _classify(spec, results):
    peer_only = []
    for name, result in results.items():
        policy = _policy(spec, name)
        asset = spec["feeds"][name].get("asset")
        invalid_ns = Counter()
        for issue in result["issues"]:
            if issue["kind"] == "invalid_book":
                invalid_ns.update(_daily_ns(issue))
        for issue in result["issues"]:
            a, b = issue["start_ns"], issue["end_ns"]
            spans = [s for s in result["spans"] or [] if s["start_ns"] < b and a < s["end_ns"]]
            issue.update(
                instrument=name,
                start=_utc(a),
                end=_utc(b),
                source=sorted({s["source"] for s in spans}) or ["replay"],
                severity="failure",
                decision="reject",
            )
            if issue["kind"] == "depleted_book" and b - a < policy["gap_ns"]:
                # Trades outran the recorded depth. A working feed restores
                # the side soon after, so a longer gap means it stalled.
                issue.update(severity="warning", decision="review")
            if issue["kind"] == "invalid_book" and _brief(issue, invalid_ns, policy["gap_ns"]):
                issue.update(severity="warning", decision="review")
            if issue["kind"] != "unchanged_bbo":
                continue
            peers = {}
            for other, data in results.items():
                if not asset or spec["feeds"][other].get("asset") != asset or name.split(".")[0] == other.split(".")[0]:
                    continue
                times = data["moves"]
                peers[other] = bisect_left(times, b) - bisect_left(times, a)
            issue["peer_moves"] = peers
            # Compare against this feed outside the run, never a fixed return.
            outside = spec["end_ns"] - spec["start_ns"] - (b - a)
            active = result["changes"] >= 20 and result["changes"] * (b - a) >= 20 * outside
            issue["normally_active"] = active
            stalled = issue["clock_changes"] <= 1
            if issue["trades"] >= policy["trades"] or (active and stalled):
                continue
            issue.update(severity="warning", decision="review")
            if active or stalled:
                peer_only.append((issue, policy["peer_moves"]))
    # Discard evidence from independently failing feeds. Reconsider their
    # replacements on the next pass, regardless of local download progress.
    unreliable = {issue["instrument"] for issue in _failures(results)}
    for issue, minimum in peer_only:
        if any(n >= minimum and peer not in unreliable for peer, n in issue["peer_moves"].items()):
            issue.update(severity="failure", decision="reject")
    for data in results.values():
        del data["moves"]
    return results


def _overlap(x, y):
    return x["start_ns"] < y["end_ns"] and y["start_ns"] < x["end_ns"]


def _failures(results):
    return [x for r in results.values() for x in r["issues"] if x["severity"] == "failure"]


def _links(files, sources):
    # Direct Tardis replay looks under <root>/tardis, alongside native partitions.
    links = {}
    for key, file in files.items():
        source, relative = key.split("/", 1)
        if sources.get(file["instrument"]) == source:
            links[Path("primary") / relative] = file["path"]
    return links


def _mount(view, files, sources):
    (view / "primary").mkdir()
    for path, target in _links(files, sources).items():
        (view / path).parent.mkdir(parents=True, exist_ok=True)
        (view / path).symlink_to(target)


def _coverage(spec, files, name, source):
    start, end = spec["start_ns"], spec["end_ns"]
    intervals = []
    for key, file in files.items():
        if file["instrument"] != name or not key.startswith(source + "/"):
            continue
        window = parse_avro_window(key)
        if window:
            a, b = window
            a, b = max(start, a), min(end, b if b is not None else end)
            if a < b:
                intervals.append((a, b))
    return uncovered_intervals(intervals, start, end, allow_jitter=source == "primary")


def _observe(spec, name, source, files, output, binary, hashes):
    """Cache raw evidence, never decisions that depend on other feeds."""
    candidate = {k: v for k, v in files.items() if v["instrument"] == name and k.startswith(source + "/")}
    policy = spec | {"feeds": {name: spec["feeds"][name]}, "source": source}
    cache = output / "observations" / (_key(policy, {}) + ".json")
    cache.parent.mkdir(exist_ok=True)
    if cache.exists():
        record = json.loads(cache.read_text())
        if record["files"] == candidate and record["key"] == _key(policy, record["sha256"]):
            hashes.update(record["sha256"])
            return record["data"]

    digests = {k: _hash(v["path"]) for k, v in candidate.items()}
    hashes.update(digests)
    with tempfile.TemporaryDirectory(dir=output) as tmp:
        _mount(Path(tmp), candidate, {name: source})
        data = _scan(spec, name, Path(tmp), binary)
    # Repeat failed reads on the next inspection. Execution errors propagate.
    if not any(issue["kind"] == "reader_error" for issue in data["issues"]):
        _write(cache, dict(files=candidate, sha256=digests, key=_key(policy, digests), data=data))
    return data


def _select(spec, files, output, binary, hashes, fetched=None):
    """Replay each candidate at most once. Restoring a peer can reveal another freeze."""
    sources = dict.fromkeys(spec["feeds"], "primary")
    observations = {}
    before = {}
    requests = {}
    pending = list(sources)
    while pending:
        for name in pending:
            source = sources[name]
            data = _observe(spec, name, source, files, output, binary, hashes)
            if source == "primary":
                for a, b in _coverage(spec, files, name, source):
                    data["issues"].append(dict(kind="segment_gap", start_ns=a, end_ns=b))
            if source == "fallback":
                for span in data["spans"] or []:
                    span.update(source="tardis_fallback", colo="trds")
            # Keep long multi-day move histories compact across peer passes.
            data["moves"] = array("Q", data["moves"])
            observations[name] = data

        final = _classify(
            spec, {name: data | {"issues": deepcopy(data["issues"])} for name, data in observations.items()}
        )
        pending = []
        requests.clear()
        for name, result in final.items():
            if sources[name] == "fallback" or not spec["feeds"][name].get("fallback"):
                continue
            failures = [x for x in result["issues"] if x["severity"] == "failure"]
            if not failures:
                continue
            gaps = _coverage(spec, files, name, "fallback")
            # Archive staging checks the catalog even for a full local
            # alternate. Offline callers rely on their own local inputs.
            if gaps or (fetched is not None and name not in fetched):
                requests[name] = dict(
                    instrument=name,
                    colo="trds",
                    start_ns=spec["start_ns"],
                    end_ns=spec["end_ns"],
                    reason=failures[0]["kind"],
                    missing=[dict(start_ns=a, end_ns=b) for a, b in gaps],
                )
                for failure in failures:
                    failure["decision"] = "needs_fallback"
                continue
            before[name] = result
            sources[name] = "fallback"
            pending.append(name)
    _check_repairs(before, final)
    return sources, before, final, list(requests.values())


def _check_repairs(initial, final):
    """A shared freeze remains unresolved even if the alternate only warned."""
    for name, primary in initial.items():
        alternate = final[name]
        failures = [issue for issue in primary["issues"] if issue["severity"] == "failure"]
        for issue in alternate["issues"]:
            if issue["kind"] == "unchanged_bbo" and any(
                old["kind"] == "unchanged_bbo" and _overlap(old, issue) for old in failures
            ):
                issue.update(severity="failure", decision="reject", possible_venue_halt=True)
        if not any(issue["severity"] == "failure" for issue in alternate["issues"]):
            for old in failures:
                old["decision"] = "replaced"


def _write(path, data):
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as f:
        json.dump(data, f, indent=2)
    os.replace(f.name, path)


def stage(spec: dict, output: Path | str, *, binary="market_data_quality") -> dict:
    """Validate one immutable dataset. Use a dedicated output directory per writer."""
    return _stage(spec, output, binary=binary, fetched=None)


def _stage(spec, output, *, binary, fetched):
    output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    approval = output / "approved.json"
    if approval.exists():
        try:
            verify(spec, output)
            return json.loads(approval.read_text())["report"] | {"cached": True}
        except (ValueError, OSError):
            approval.unlink()
    files = _inventory(spec)
    hashes = {}
    key_before = _key(spec, {})
    sources, initial, final, requests = _select(spec, files, output, binary, hashes, fetched)
    if files != _inventory(spec) or key_before != _key(spec, {}):
        raise ValueError("archive changed during validation")
    failures = _failures(final)
    status = "approved"
    if failures:
        status = "rejected" if any(x["decision"] == "reject" for x in failures) else "needs_fallback"
    report = dict(
        status=status, approved=status == "approved", requests=requests, cached=False, feeds=final, sources=sources
    )
    if initial:
        report["before_repair"] = initial
    _write(output / "report.json", report)
    if report["approved"]:
        view = Path(tempfile.mkdtemp(dir=output, prefix="view-"))
        _mount(view, files, sources)
        _write(
            approval,
            dict(
                key=_key(spec, hashes),
                version=VERSION,
                spec=spec,
                files=files,
                sha256=hashes,
                view=str(view),
                report=report,
            ),
        )
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("spec", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", default="market_data_quality")
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args(argv)
    spec = json.loads(args.spec.read_text())
    if args.verify:
        print(json.dumps(verify(spec, args.output)))
        return 0
    report = stage(spec, args.output, binary=args.binary)
    for phase in ("before_repair", "feeds"):
        for name, data in report.get(phase, {}).items():
            for span in data["spans"] or []:
                print(f"{phase} {name} {span['source']} [{_utc(span['start_ns'])}, {_utc(span['end_ns'])})")
            for issue in data["issues"]:
                fields = (
                    "bbo",
                    "packets",
                    "trades",
                    "book_updates",
                    "clock_changes",
                    "snapshots",
                    "peer_moves",
                    "normally_active",
                    "possible_venue_halt",
                    "venue_ns",
                    "error",
                )
                evidence = " ".join(f"{k}={issue[k]}" for k in fields if k in issue)
                print(
                    f"  {name} {','.join(issue['source'])} [{issue['start']}, {issue['end']}) "
                    f"{issue['severity']} {issue['kind']} {issue['decision']} {evidence}"
                )
    for request in report["requests"]:
        print(f"fetch trds {request['instrument']} [{_utc(request['start_ns'])}, {_utc(request['end_ns'])})")
    print(report["status"], args.output / "report.json")
    return int(args.strict and not report["approved"])


if __name__ == "__main__":
    raise SystemExit(main())
