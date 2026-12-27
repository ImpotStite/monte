"""Status of the hourly funding job, retained across daily reconciliations."""

from __future__ import annotations

import json
from pathlib import Path
import time

HOUR = 3_600_000_000_000
DAY = 24 * HOUR
# Exchanges never fill some gaps. Report a day until it is this old, so a
# permanent gap does not hide a new failure.
RECENT = 7 * DAY
STATUS = Path("/var/lib/monte-funding-sync/status.json")


def update_status(path: Path, reports: list[dict], failed: bool, now: int) -> dict:
    previous = json.loads(path.read_text()) if path.exists() else {}
    old = previous.get("gaps", {})
    # A failed market may have emitted no report. Retain its history until
    # the next successful collection of the full registry.
    gaps = old.copy() if failed else {}
    unavailable = []
    for report in reports:
        name = report["instrument"]
        prior = old.get(name, {})
        pending = {d: since for d, since in prior.items() if int(d) < report["checked_from"]}
        for day in report["withheld"]:
            pending[str(day)] = prior.get(str(day), now)
        if pending:
            gaps[name] = pending
        else:
            gaps.pop(name, None)
        if not report["snapshot"]:
            unavailable.append(name)
    through = min((report["through"] for report in reports), default=now)
    status = dict(updated_ns=through, failed=failed, unavailable=unavailable, gaps=gaps)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(status, sort_keys=True))
    tmp.replace(path)
    return status


def issues(status: dict, now: int) -> list[str]:
    errors = []
    if status["failed"]:
        errors.append("funding collection or upload failed")
    if now - status["updated_ns"] >= 2 * HOUR:
        errors.append("funding sync is at least two hours behind")
    for name in status["unavailable"]:
        errors.append(f"{name} funding overdue or incomplete today")
    for name, gaps in status["gaps"].items():
        persistent = sorted(
            day for day, since in gaps.items() if now - since >= DAY and now - int(day) < RECENT
        )
        if persistent:
            errors.append(f"{name} persistent funding gaps on UTC days starting at {persistent}")
    return errors


def older_gaps(status: dict, now: int) -> str | None:
    """Summarize the withheld days that no longer fail the check."""
    counts = [sum(now - int(day) >= RECENT for day in gaps) for gaps in status["gaps"].values()]
    if not any(counts):
        return None
    markets = sum(count > 0 for count in counts)
    return f"{sum(counts)} older funding days remain withheld across {markets} markets"


def check() -> None:
    if not STATUS.exists():
        raise SystemExit("no funding sync report")
    errors = issues(json.loads(STATUS.read_text()), time.time_ns())
    if errors:
        raise SystemExit("\n".join(errors))
