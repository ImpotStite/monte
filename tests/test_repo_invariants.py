"""Unit tests for scripts/check_repo_invariants.py."""
from __future__ import annotations

import importlib.util
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "check_repo_invariants.py"
_SPEC = importlib.util.spec_from_file_location("check_repo_invariants", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
inv = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(inv)


class RepoInvariantsTests(unittest.TestCase):
    def test_current_repo_passes(self) -> None:
        self.assertEqual(inv.run_all(inv.REPO), [])

    def test_catches_unexpected_market_data_config_file(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = root / "crates/market_data/config"
            cfg.mkdir(parents=True)
            (cfg / "instrument-metadata.json").write_text("{}")
            (cfg / "extra.json").write_text("{}")
            errors = inv.check_market_data_config_dir(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("extra.json", errors[0])

    def test_catches_debug_struct_with_secret_field(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "crates/demo/src"
            src.mkdir(parents=True)
            (src / "lib.rs").write_text(
                "#[derive(Clone, Debug)]\npub struct BadConfig {\n    pub private_key: String,\n}\n"
            )
            errors = inv.check_debug_secret_structs(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("private_key", errors[0])

    def test_catches_markout_using_midpoint_or_missing_exclude_own_orders(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            src = root / "src/monte"
            src.mkdir(parents=True)
            (src / "demo.py").write_text(
                "def compute_markout():\n"
                "    a = Midpoint('BINANCE.BTCUSDT')\n"
                "    b = Microprice('BINANCE.BTCUSDT')\n"
                "    c = Microprice('BINANCE.BTCUSDT', exclude_own_orders=True)\n"
                "    return a, b, c\n"
            )
            errors = inv.check_markout_microprice(root)
            self.assertEqual(len(errors), 2)
            self.assertTrue(any("Midpoint" in e for e in errors))
            self.assertTrue(any("exclude_own_orders=True" in e for e in errors))

    def test_catches_binaries_that_do_not_set_up_logging(self) -> None:
        init = "fn main() {\n    monte_core::logging::init();\n}\n"
        sources = {
            "src/main.rs": init,
            "src/bin/venue.rs": init.replace("monte_core::logging::init()", "let _flush = monte_core::logging::init_for_venue(venue)"),
            "src/bin/wrapper.rs": "fn main() {\n    demo::run_cli(args)\n}\n",
            "src/bin/disabled.rs": "fn main() {\n    // demo::run_cli(args)\n}\n",
            "src/bin/silent.rs": "fn main() {\n    // monte_core::logging::init();\n}\n",
            "src/bin/nested/main.rs": "fn main() {}\n",
            "src/lib.rs": "pub fn run_cli() {}\n",
        }
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, text in sources.items():
                path = root / "crates/demo" / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text)
            errors = inv.check_binaries_init_logging(root)
        self.assertEqual(
            [error.split(":")[0] for error in errors],
            [
                f"crates/demo/src/{name}"
                for name in ("bin/disabled.rs", "bin/nested/main.rs", "bin/silent.rs", "lib.rs")
            ],
        )

    def _recorder_table_errors(self, *rows: str) -> list[str]:
        """Errors for a table of `rows` when the code has two live recorders."""
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, text in {
                inv.RECORDER_SHAPES: (
                    "NATIVE_ID_RECORDERS: dict[str, dict[str, type]] = {\n"
                    '    "a_recorder": {"symbol": str},\n'
                    '    "b_recorder": {"chain_id": int, "pool_address": str},\n'
                    '    "kuru_recorder": {"market_address": str},\n'
                    "}\n"
                ),
                inv.RECORDER_TABLE: "\n".join(
                    ["# Setup", "", inv.RECORDER_TABLE_HEADER, "| --- | --- | --- | --- |", *rows]
                    + ["", "| Other | `c_recorder` | table | No |"]
                ),
            }.items():
                path = root / name
                path.parent.mkdir(parents=True)
                path.write_text(text)
            return inv.check_recorder_table(root)

    def test_recorder_table(self) -> None:
        a = "| [A](a.md) | `a_recorder` | `symbol` | Yes |"
        b = "| [B](b.md) | `b_recorder` | `chain_id`, `pool_address` | No |"
        cases = {
            "complete, without the retired recorder": ([a, b], None),
            "missing recorder": ([a], "no row for `b_recorder`"),
            "missing field": ([a, b.replace("`chain_id`, ", "")], "requires chain_id, pool_address"),
            "unknown recorder": ([a, b, a.replace("a_rec", "z_rec")], "`z_recorder`, which is not in"),
            "repeated recorder": ([a, a, b], "`a_recorder` more than once"),
            "unclear hot reload": ([a, b.replace("No", "Maybe")], "must be Yes or No"),
        }
        for name, (rows, expected) in cases.items():
            with self.subTest(name):
                errors = self._recorder_table_errors(*rows)
                self.assertEqual(len(errors), 0 if expected is None else 1, errors)
                if expected is not None:
                    self.assertIn(expected, errors[0])


if __name__ == "__main__":
    unittest.main()
