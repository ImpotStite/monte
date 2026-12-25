from __future__ import annotations

from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from monte._subprocess import (
    join_remote_commands,
    join_remote_commands_in_dir,
    run_checked,
    run_labelled,
    scp_from_argv,
    scp_to_argv,
    with_cleanup,
)


class SubprocessHelpersTest(unittest.TestCase):
    def test_scp_argv_supports_compress_and_recursive_flags(self) -> None:
        self.assertEqual(
            scp_to_argv(
                "/tmp/src",
                "host",
                "/dst",
                ssh_args=("-i", "k"),
                ssh_port=2222,
                compress=False,
                recursive=True,
            ),
            ["scp", "-i", "k", "-P", "2222", "-r", "/tmp/src", "host:/dst"],
        )
        self.assertEqual(
            scp_from_argv(
                "host",
                "/src",
                Path("/tmp/dst"),
                compress=True,
                recursive=True,
            ),
            ["scp", "-C", "-r", "host:/src", "/tmp/dst"],
        )

    def test_join_remote_commands_in_dir_quotes_directory(self) -> None:
        self.assertEqual(
            join_remote_commands(["echo a", "echo b"]),
            "(echo a) && (echo b)",
        )
        self.assertEqual(
            join_remote_commands_in_dir("/srv/my repo", ["ls"]),
            "cd '/srv/my repo' && (ls)",
        )

    def test_with_cleanup_preserves_status(self) -> None:
        self.assertEqual(
            with_cleanup("do_work", "rm -rf /tmp/stage"),
            "(do_work); status=$?; rm -rf /tmp/stage; exit $status",
        )

    def test_run_checked_shows_why_a_command_failed(self) -> None:
        with self.assertRaises(subprocess.CalledProcessError) as failed:
            run_checked(["sh", "-c", "echo host is at another commit >&2; exit 3"])
        self.assertEqual(failed.exception.returncode, 3)
        self.assertTrue(str(failed.exception).endswith("status 3.\nhost is at another commit"))

    def test_run_labelled_passes_env_and_cwd_and_reports_errors(self) -> None:
        with TemporaryDirectory() as tmp:
            result = run_labelled(
                [sys.executable, "-c", "import os; print(os.environ['MONTE_TEST_VAR'], os.getcwd())"],
                label="env check",
                env={"MONTE_TEST_VAR": "ok"},
                cwd=tmp,
            )
            self.assertEqual(result.stdout.strip(), f"ok {Path(tmp).resolve()}")

            with self.assertRaisesRegex(RuntimeError, "failing cmd failed\nreturncode: 3"):
                run_labelled(
                    [sys.executable, "-c", "import sys; sys.exit(3)"],
                    label="failing cmd",
                )


if __name__ == "__main__":
    unittest.main()
