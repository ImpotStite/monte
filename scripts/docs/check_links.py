#!/usr/bin/env python3
"""Verify internal Markdown file links and heading anchors across docs/ and README.md.

Exits nonzero if any internal link points to a missing path or an anchor that
does not match a heading in the target Markdown file.
"""

from __future__ import annotations

from pathlib import Path
import re
import sys

REPO_ROOT = Path(__file__).resolve().parents[2]
DOCS_ROOT = REPO_ROOT / "docs"
LINK_RE = re.compile(r"\[([^\]]*)\]\(([^)]+)\)")
HEADING_RE = re.compile(r"^#{1,6}\s+(.*)$")


def slugify(heading: str) -> str:
    """Match GitHub's heading IDs, which `apps/docs/.vitepress/config.mts` also uses."""
    text = re.sub(r"`([^`]*)`", r"\1", heading)
    text = re.sub(r"\[([^\]]+)\]\([^\)]+\)", r"\1", text)
    text = text.lower().strip()
    text = re.sub(r"[^\w\s-]", "", text)
    text = re.sub(r"\s", "-", text)
    return text


def collect_headings(md_path: Path) -> set[str]:
    """Return the set of valid heading slugs in a Markdown file."""
    slugs: set[str] = set()
    counts: dict[str, int] = {}
    in_code_block = False
    for line in md_path.read_text(encoding="utf-8").splitlines():
        if line.strip().startswith("```"):
            in_code_block = not in_code_block
            continue
        if in_code_block:
            continue
        match = HEADING_RE.match(line)
        if not match:
            continue
        slug = slugify(match.group(1))
        if slug in counts:
            counts[slug] += 1
            slugs.add(f"{slug}-{counts[slug]}")
        else:
            counts[slug] = 0
            slugs.add(slug)
    return slugs


def check_docs() -> list[str]:
    md_files = sorted(DOCS_ROOT.rglob("*.md"))
    root_readme = REPO_ROOT / "README.md"
    if root_readme.exists():
        md_files.append(root_readme)

    headings_by_file: dict[Path, set[str]] = {
        path.resolve(): collect_headings(path) for path in md_files
    }

    errors: list[str] = []
    for md_path in md_files:
        in_code_block = False
        for lineno, line in enumerate(
            md_path.read_text(encoding="utf-8").splitlines(), start=1
        ):
            if line.strip().startswith("```"):
                in_code_block = not in_code_block
                continue
            if in_code_block:
                continue
            for match in LINK_RE.finditer(line):
                raw_target = match.group(2).strip()
                if not raw_target or raw_target.startswith(
                    ("http://", "https://", "mailto:", "file://", "/")
                ):
                    continue
                if "#" in raw_target:
                    path_part, anchor = raw_target.split("#", 1)
                else:
                    path_part, anchor = raw_target, None

                if not path_part:
                    dest = md_path.resolve()
                else:
                    dest = (md_path.parent / path_part).resolve()

                if not dest.exists():
                    rel = md_path.relative_to(REPO_ROOT)
                    errors.append(f"{rel}:{lineno}: broken link -> {raw_target}")
                    continue

                target_md = dest / "README.md" if dest.is_dir() else dest
                if anchor and target_md.is_file() and target_md.suffix == ".md":
                    resolved_md = target_md.resolve()
                    if resolved_md not in headings_by_file:
                        headings_by_file[resolved_md] = collect_headings(resolved_md)
                    if anchor not in headings_by_file[resolved_md]:
                        rel = md_path.relative_to(REPO_ROOT)
                        errors.append(
                            f"{rel}:{lineno}: broken anchor #{anchor} -> {raw_target}"
                        )
    return errors


def main() -> int:
    errors = check_docs()
    if errors:
        print(f"Found {len(errors)} broken documentation link(s):", file=sys.stderr)
        for err in errors:
            print(f"  {err}", file=sys.stderr)
        return 1
    print("All internal documentation links and anchors are valid.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
