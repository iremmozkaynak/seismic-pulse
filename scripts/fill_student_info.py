#!/usr/bin/env python3
"""Fill the student name/number placeholders in the report and presentation.

Usage (from the repository root):

    python scripts/fill_student_info.py \
        --student "Name Surname|12345678901" \
        --student "Name Surname|12345678902" \
        --student "Name Surname|12345678903" \
        --student "Name Surname|12345678904"

Run with --check to only print remaining placeholders.
Placeholders are in reports/report.md and reports/presentation.md; after running,
re-render the PDFs or keep the Markdown report (both are accepted by the spec).
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOCS = [ROOT / "reports" / "report.md", ROOT / "reports" / "presentation.md"]
README = ROOT / "README.md"
TOKEN_RE = re.compile(r"\{\{[A-Z0-9_]+\}\}")


def check() -> int:
    remaining = 0
    for path in DOCS:
        text = path.read_text(encoding="utf-8")
        tokens = sorted(set(TOKEN_RE.findall(text)))
        print(f"{path.relative_to(ROOT)}: {len(tokens)} placeholder(s) {tokens}")
        remaining += len(tokens)
    return 1 if remaining else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--student", action="append", default=[], metavar="NAME|NUMBER")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)
    if args.check:
        return check()
    if len(args.student) != 4:
        parser.error("pass exactly four --student 'Name Surname|Number' arguments (or --check)")
    for path in DOCS:
        text = path.read_text(encoding="utf-8")
        for i, item in enumerate(args.student, start=1):
            if "|" not in item:
                parser.error(f"--student {i} must be 'Name Surname|Number'")
            name, number = (part.strip() for part in item.split("|", 1))
            if not name or not number:
                parser.error(f"--student {i} has an empty name or number")
            text = text.replace(f"{{{{NAME_{i}}}}}", name).replace(
                f"{{{{NUMBER_{i}}}}}", number
            )
        left = TOKEN_RE.findall(text)
        if left:
            print(f"warning: {path} still has placeholders: {sorted(set(left))}", file=sys.stderr)
        path.write_text(text, encoding="utf-8")
        print(f"updated {path.relative_to(ROOT)}")
    if README.exists():
        readme = README.read_text(encoding="utf-8")
        old = (
            "Student names/numbers are kept as placeholders in the report and presentation and must\n"
            "be filled in before submission (`{{NAME_1}}`, `{{NUMBER_1}}`, …)."
        )
        new = (
            "Student names and numbers are filled in the report and presentation with\n"
            "`scripts/fill_student_info.py`."
        )
        if old in readme:
            README.write_text(readme.replace(old, new), encoding="utf-8")
            print("updated README.md")
    return check()


if __name__ == "__main__":
    raise SystemExit(main())
