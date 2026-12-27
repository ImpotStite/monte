"""Compare a signal sampling output against its checked-in fixture.

Normal test runs never mutate checked-in fixtures: a mismatch fails with the
first differing line and leaves the working tree untouched so a second run
cannot falsely pass against a rewritten file. Set
`REGENERATE_SIGNAL_FIXTURES=1` when intentionally updating fixtures, then
review every changed row with `git diff tests/fixtures` before committing.
"""
from __future__ import annotations

import os
from pathlib import Path
import unittest

REPO = Path(__file__).resolve().parent.parent


def regenerating() -> bool:
    """Return whether signal sampling fixtures should be rewritten in place."""
    return os.environ.get("REGENERATE_SIGNAL_FIXTURES") == "1"


def trades_lead(*instruments: str) -> dict[str, dict[str, bool]]:
    """Feed settings for recordings older than the BBO streams, when trades led the book."""
    return {instrument: {"trades_lead_the_book": True} for instrument in instruments}


def assert_matches_fixture(
    test: unittest.TestCase,
    produced: str,
    fixture: Path,
    *,
    min_rows: int | None = None,
) -> None:
    """Compare `produced` against `fixture`, rewriting only when requested.

    The failure names the first differing line rather than diffing the whole
    CSV, which `unittest` can take many minutes to do for a large fixture.
    """
    if min_rows is not None:
        data_rows = max(0, len(produced.splitlines()) - 1)
        test.assertGreaterEqual(
            data_rows,
            min_rows,
            f"{fixture.name} has {data_rows} data rows; expected at least {min_rows}",
        )
    previous = fixture.read_text() if fixture.exists() else None
    if produced == previous:
        return
    try:
        name = fixture.resolve().relative_to(REPO)
    except ValueError:
        name = fixture
    if regenerating():
        fixture.parent.mkdir(parents=True, exist_ok=True)
        fixture.write_text(produced)
        return
    if previous is None:
        test.fail(
            f"{name} does not exist. Re-run with REGENERATE_SIGNAL_FIXTURES=1 to write it, "
            "then review and commit it."
        )
    old_lines, new_lines = previous.splitlines(), produced.splitlines()
    line = next(
        (number for number, (old, new) in enumerate(zip(old_lines, new_lines), 1) if old != new),
        min(len(old_lines), len(new_lines)) + 1,
    )
    test.fail(
        f"{name} changed ({len(old_lines)} -> {len(new_lines)} lines, "
        f"first difference at line {line}). If this change is intended, re-run with "
        f"REGENERATE_SIGNAL_FIXTURES=1 and inspect `git diff {name}` before committing."
    )
