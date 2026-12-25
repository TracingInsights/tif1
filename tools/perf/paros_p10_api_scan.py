"""Paros P10: list the public names of tif1 that no performance round has mentioned.

What it does: it reads the public functions and methods of the main modules with `ast` (it does
not import tif1), counts how often each name appears in the round notes (`.agents/perf-*/*.md`)
and the perf tools (`tools/perf`), and how often in the docs, the examples and the README. It
prints the names with at most one mention in the notes and at least one in the docs:
`<mentions in notes> <mentions in docs> <name> <module[:class]>`.

How to run (repo root, a few seconds to a minute, no dependency):

    python3 tools/perf/paros_p10_api_scan.py [--max-notes 1] [--min-docs 1]

Pitfalls: it matches whole words, so a common name (`get`, `load`, `laps`) counts as measured
even if only another class's method was timed, and a name that this script's own survey
(`paros_p10_survey.py`) calls counts as measured from now on. Read the list as a start, not as
proof.
"""

import argparse
import ast
import re
from pathlib import Path

MODULES = (
    "core.py",
    "models.py",
    "models_polars.py",
    "models_shared.py",
    "events.py",
    "event_frames.py",
    "event_polars.py",
    "utils.py",
    "plotting.py",
    "mvapi/api.py",
    "mvapi/data.py",
    "jupyter.py",
    "fastf1_compat.py",
    "cache.py",
    "config.py",
    "legacy.py",
    "assets.py",
    "cli.py",
    "ergast/interface.py",
    "ergast/standings.py",
    "ergast/legacy.py",
    "logger.py",
    "retry.py",
    "cdn.py",
    "charts/__init__.py",
)


def public_names(root: Path) -> dict[str, set[str]]:
    names: dict[str, set[str]] = {}
    for module in MODULES:
        path = root / "src" / "tif1" / module
        if not path.exists():
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if not node.name.startswith("_"):
                    names.setdefault(node.name, set()).add(module)
            elif isinstance(node, ast.ClassDef) and not node.name.startswith("_"):
                for item in node.body:
                    if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                        if not item.name.startswith("_"):
                            names.setdefault(item.name, set()).add(f"{module}:{node.name}")
    return names


def words(paths: list[Path]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for path in paths:
        try:
            text = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        for word in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", text):
            counts[word] = counts.get(word, 0) + 1
    return counts


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-notes", type=int, default=1)
    parser.add_argument("--min-docs", type=int, default=1)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    me = Path(__file__).resolve()
    notes = words(
        [
            *root.glob(".agents/perf-*/*.md"),
            *(p for p in root.glob("tools/perf/**/*.py") if p.resolve() != me),
        ]
    )
    docs = words([*root.glob("docs/**/*.mdx"), *root.glob("examples/*.py"), root / "README.md"])
    rows = []
    for name, where in public_names(root).items():
        n, d = notes.get(name, 0), docs.get(name, 0)
        if n <= args.max_notes and d >= args.min_docs:
            rows.append((n, d, name, ";".join(sorted(where))))
    for n, d, name, where in sorted(rows):
        print(n, d, name, where)


if __name__ == "__main__":
    main()
