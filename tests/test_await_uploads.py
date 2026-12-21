from __future__ import annotations

import contextlib
from datetime import date
import io
import subprocess
import unittest

from monte.market_data.await_uploads import await_uploads, count_not_uploaded

URL = "postgresql://user:secret@db.example.com:5432/segments?sslmode=require"


class FakePsql:
    """Answers each count query with the next scripted count."""

    def __init__(self, counts: list[int]) -> None:
        self.counts = list(counts)
        self.calls: list[tuple[list[str], dict[str, str]]] = []

    def __call__(self, argv: list[str], *, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
        self.calls.append((argv, env))
        return subprocess.CompletedProcess(argv, 0, stdout=f"{self.counts.pop(0)}\n", stderr="")


class AwaitUploadsTests(unittest.TestCase):
    def test_counts_the_days_segments_left_to_upload_without_the_url_in_argv(self) -> None:
        psql = FakePsql([3])

        count = count_not_uploaded(database_url=URL, colo="tok", day=date(2026, 11, 22), runner=psql)

        self.assertEqual(count, 3)
        argv, env = psql.calls[0]
        query = argv[-1]
        self.assertIn('FROM "market_data_segments"', query)
        # A colo waits only for its own uploads.
        self.assertIn("WHERE colo = 'tok' AND date = '2026-11-22'", query)
        self.assertIn("status IN ('closed_local', 'upload_pending', 'uploading')", query)
        self.assertNotIn("secret", " ".join(argv))
        self.assertEqual(env["PGPASSWORD"], "secret")
        self.assertEqual(env["PGHOST"], "db.example.com")

    def test_polling_stops_on_completion_or_after_the_last_attempt_without_sleeping(self) -> None:
        for counts, attempts, expected in [([5, 2, 0], 5, 0), ([4, 4, 1], 3, 1)]:
            with self.subTest(counts=counts, attempts=attempts):
                sleeps: list[float] = []
                with contextlib.redirect_stderr(io.StringIO()):
                    remaining = await_uploads(
                        database_url=URL,
                        colo="fal",
                        day=date(2026, 11, 22),
                        attempts=attempts,
                        interval_seconds=60,
                        runner=FakePsql(counts),
                        sleep=sleeps.append,
                    )

                self.assertEqual(remaining, expected)
                self.assertEqual(sleeps, [60, 60])


if __name__ == "__main__":
    unittest.main()
