#!/usr/bin/env python3
"""Enforce repository-wide architectural and hygiene invariants.

Checks mechanical rules from AGENTS.md and docs/checklists/ so they are
enforced programmatically in CI instead of relying on memory or prompts:
  1. `crates/market_data/config/` contains only approved metadata files.
  2. `RENAMED_VENUES` matches exactly between Rust (`crates/core/src/lib.rs`)
     and Python (`src/monte/market_data/venue_names.py`).
  3. No `#[derive(Debug)]` struct in Rust has an unredacted secret/private-key
     field (`private_key`, `api_secret`, `secret_key`, `signing_key`,
     `passphrase`).
  4. Markout helpers in Python do not construct `Midpoint` or `Microprice`
     without `exclude_own_orders=True`.
  5. The recorder table in `docs/operations/recorder-setup/README.md` lists
     every recorder in `NATIVE_ID_RECORDERS`
     (`src/monte/deployment/recorded_instruments.py`) with its required fields.
  6. Every Rust binary sets up logging with `monte_core::logging::init`, itself
     or through the library `run_cli` it calls. Without that, `tracing` lines
     are silently dropped.
"""
from __future__ import annotations

import ast
from pathlib import Path
import re
import sys

REPO = Path(__file__).resolve().parent.parent

ALLOWED_MARKET_DATA_CONFIG_FILES = {
    "instrument-metadata.json",
}

RECORDER_SHAPES = "src/monte/deployment/recorded_instruments.py"
RECORDER_TABLE = "docs/operations/recorder-setup/README.md"
RECORDER_TABLE_HEADER = "| Venue | Binary | Required fields | Hot-reloads |"
# Recorders that no longer run, so the table of recorders to set up omits them.
RETIRED_RECORDERS = {"kuru_recorder"}

SECRET_FIELD_RE = re.compile(
    r"\b(?:pub\s+)?(?:\([^)]*\)\s+)?(private_key|api_secret|secret_key|signing_key|passphrase)\s*:"
)

LOGGING_INIT_RE = re.compile(
    r"^\s*(?:let (?!_ )\w+ = )?monte_core::logging::init(?:_for_venue)?\(", re.MULTILINE
)
# A call to a library's `run_cli`, not one in a `//` comment.
RUN_CLI_RE = re.compile(r"^(?:(?!//).)*::run_cli\(", re.MULTILINE)


def check_market_data_config_dir(repo: Path) -> list[str]:
    config_dir = repo / "crates/market_data/config"
    if not config_dir.is_dir():
        return ["crates/market_data/config directory is missing"]
    actual = {p.name for p in config_dir.iterdir() if not p.name.startswith(".")}
    unexpected = sorted(actual - ALLOWED_MARKET_DATA_CONFIG_FILES)
    if unexpected:
        return [
            f"crates/market_data/config contains unexpected file(s): {', '.join(unexpected)} "
            f"(allowed: {', '.join(sorted(ALLOWED_MARKET_DATA_CONFIG_FILES))})"
        ]
    return []


def parse_rust_renamed_venues(text: str) -> dict[str, str]:
    match = re.search(
        r"pub const RENAMED_VENUES:\s*&\[\(&str,\s*&str\)\]\s*=\s*&\[(.*?)\];",
        text,
        re.DOTALL,
    )
    if not match:
        raise ValueError("RENAMED_VENUES not found in crates/core/src/lib.rs")
    pairs = re.findall(r'\(\s*"([^"]+)"\s*,\s*"([^"]+)"\s*\)', match.group(1))
    return dict(pairs)


def parse_python_renamed_venues(text: str) -> dict[str, str]:
    tree = ast.parse(text)
    for node in tree.body:
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            if node.target.id == "RENAMED_VENUES" and node.value is not None:
                return ast.literal_eval(node.value)
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "RENAMED_VENUES":
                    return ast.literal_eval(node.value)
    raise ValueError("RENAMED_VENUES not found in src/monte/market_data/venue_names.py")


def check_renamed_venues_parity(repo: Path) -> list[str]:
    rust_map = parse_rust_renamed_venues((repo / "crates/core/src/lib.rs").read_text())
    py_map = parse_python_renamed_venues(
        (repo / "src/monte/market_data/venue_names.py").read_text()
    )
    if rust_map != py_map:
        return [
            f"RENAMED_VENUES mismatch between Rust ({rust_map}) and Python ({py_map})"
        ]
    return []


def is_test_mod_start(lines: list[str], idx: int) -> bool:
    """Return True when line `idx` is a `#[cfg(test)]` attribute on a `mod` item."""
    if lines[idx].strip() != "#[cfg(test)]":
        return False
    j = idx + 1
    while j < len(lines):
        stripped = lines[j].strip()
        if not stripped or stripped.startswith(("//", "#[")):
            j += 1
            continue
        return bool(re.match(r"^(?:pub(?:\([^)]*\))?\s+)?mod\s+", stripped))
    return False


def check_debug_secret_structs(repo: Path) -> list[str]:
    errors: list[str] = []
    derive_debug_re = re.compile(r"#\[derive\([^)]*\bDebug\b[^)]*\)\]")
    struct_re = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?struct\s+([A-Za-z0-9_]+)\s*\{")
    for rs_path in sorted((repo / "crates").rglob("*.rs")):
        rel = rs_path.relative_to(repo).as_posix()
        if "/tests/" in rel or rel.endswith("_tests.rs") or rel.endswith("/tests.rs"):
            continue
        lines = rs_path.read_text().splitlines()
        has_debug = False
        i = 0
        while i < len(lines):
            if is_test_mod_start(lines, i):
                break
            line = lines[i]
            if derive_debug_re.search(line):
                has_debug = True
                i += 1
                continue
            m = struct_re.match(line)
            if m and has_debug:
                struct_name = m.group(1)
                depth = line.count("{") - line.count("}")
                j = i + 1
                while j < len(lines) and depth > 0:
                    field_match = SECRET_FIELD_RE.search(lines[j])
                    if field_match and "redacted" not in lines[j].lower():
                        errors.append(
                            f"{rel}:{j + 1}: struct `{struct_name}` derives `Debug` and has "
                            f"secret field `{field_match.group(1)}` (implement redacted Debug manually)"
                        )
                    depth += lines[j].count("{") - lines[j].count("}")
                    j += 1
                has_debug = False
                i = j
                continue
            if line.strip() and not line.strip().startswith(("#[", "//")):
                has_debug = False
            i += 1
    return errors


def check_markout_microprice(repo: Path) -> list[str]:
    errors: list[str] = []
    for root_dir in ("src", "scripts"):
        base = repo / root_dir
        if not base.is_dir():
            continue
        for py_path in sorted(base.rglob("*.py")):
            rel = py_path.relative_to(repo).as_posix()
            tree = ast.parse(py_path.read_text(), filename=rel)
            file_is_markout = "markout" in py_path.stem.lower()
            for node in ast.walk(tree):
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    in_markout = file_is_markout or "markout" in node.name.lower()
                    if not in_markout:
                        continue
                    for call in ast.walk(node):
                        if not isinstance(call, ast.Call):
                            continue
                        func_name = (
                            call.func.id
                            if isinstance(call.func, ast.Name)
                            else call.func.attr
                            if isinstance(call.func, ast.Attribute)
                            else ""
                        )
                        if func_name == "Midpoint":
                            errors.append(
                                f"{rel}:{call.lineno}: markout code uses `Midpoint`; "
                                "use `Microprice(..., exclude_own_orders=True)` per AGENTS.md"
                            )
                        elif func_name == "Microprice":
                            kw = next(
                                (k for k in call.keywords if k.arg == "exclude_own_orders"),
                                None,
                            )
                            is_true = (
                                kw is not None
                                and isinstance(kw.value, ast.Constant)
                                and kw.value.value is True
                            )
                            if not is_true:
                                errors.append(
                                    f"{rel}:{call.lineno}: markout `Microprice` must pass "
                                    "`exclude_own_orders=True` per AGENTS.md"
                                )
    return errors


def parse_recorder_fields(text: str) -> dict[str, list[str]]:
    """Each recorder's required entry fields, from `NATIVE_ID_RECORDERS`."""
    for node in ast.parse(text).body:
        if (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id == "NATIVE_ID_RECORDERS"
            and isinstance(node.value, ast.Dict)
        ):
            return {
                ast.literal_eval(binary): [ast.literal_eval(key) for key in fields.keys]
                for binary, fields in zip(node.value.keys, node.value.values)
            }
    raise ValueError(f"NATIVE_ID_RECORDERS not found in {RECORDER_SHAPES}")


def parse_recorder_table(text: str) -> list[tuple[str, list[str], str]]:
    """The recorder table's rows: binary, required fields, and hot-reloads."""
    lines = text.splitlines()
    if RECORDER_TABLE_HEADER not in lines:
        raise ValueError(f"recorder table not found in {RECORDER_TABLE}")
    rows = []
    for line in lines[lines.index(RECORDER_TABLE_HEADER) + 2 :]:
        if not line.startswith("|"):
            break
        _, binary, fields, hot_reloads = (cell.strip() for cell in line.strip("|").split("|"))
        rows.append((binary.strip("`"), re.findall(r"`([^`]+)`", fields), hot_reloads))
    return rows


def check_recorder_table(repo: Path) -> list[str]:
    expected = parse_recorder_fields((repo / RECORDER_SHAPES).read_text())
    rows = parse_recorder_table((repo / RECORDER_TABLE).read_text())
    listed = [binary for binary, _, _ in rows]
    errors = [
        f"{RECORDER_TABLE}: recorder table has no row for `{binary}`"
        for binary in sorted(set(expected) - RETIRED_RECORDERS - set(listed))
    ]
    for binary in sorted({binary for binary in listed if listed.count(binary) > 1}):
        errors.append(f"{RECORDER_TABLE}: recorder table lists `{binary}` more than once")
    for binary, fields, hot_reloads in rows:
        if binary not in expected:
            errors.append(
                f"{RECORDER_TABLE}: recorder table lists `{binary}`, "
                f"which is not in NATIVE_ID_RECORDERS ({RECORDER_SHAPES})"
            )
        elif sorted(fields) != sorted(expected[binary]):
            errors.append(
                f"{RECORDER_TABLE}: `{binary}` requires {', '.join(expected[binary])}, "
                f"but the recorder table lists {', '.join(fields) or 'none'}"
            )
        if hot_reloads not in ("Yes", "No"):
            errors.append(f"{RECORDER_TABLE}: Hot-reloads for `{binary}` must be Yes or No")
    return errors


def rust_binaries(repo: Path) -> list[Path]:
    patterns = ("src/main.rs", "src/bin/*.rs", "src/bin/*/main.rs")
    return sorted(p for pattern in patterns for p in repo.glob(f"crates/*/{pattern}"))


def check_binaries_init_logging(repo: Path) -> list[str]:
    binaries = rust_binaries(repo)
    errors = [] if binaries else ["found no Rust binaries under crates/"]
    for path in binaries:
        text = path.read_text(encoding="utf-8")
        if not LOGGING_INIT_RE.search(text) and not RUN_CLI_RE.search(text):
            errors.append(
                f"{path.relative_to(repo)}: call `monte_core::logging::init()` first in `main`, "
                "or its `tracing` lines are dropped"
            )
    for path in sorted(repo.glob("crates/*/src/**/*.rs")):
        text = path.read_text(encoding="utf-8")
        if "pub fn run_cli(" in text and not LOGGING_INIT_RE.search(text):
            errors.append(
                f"{path.relative_to(repo)}: `run_cli` must call `monte_core::logging::init()`"
            )
    return errors


def run_all(repo: Path = REPO) -> list[str]:
    errors: list[str] = []
    errors.extend(check_market_data_config_dir(repo))
    errors.extend(check_renamed_venues_parity(repo))
    errors.extend(check_debug_secret_structs(repo))
    errors.extend(check_markout_microprice(repo))
    errors.extend(check_recorder_table(repo))
    errors.extend(check_binaries_init_logging(repo))
    return errors


def main() -> int:
    errors = run_all(REPO)
    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    print("All repository invariants passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
