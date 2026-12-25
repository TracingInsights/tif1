"""Paros P7: write a season's ``formats.v1.json`` from a checkout of its data repository.

The index tells tif1 which sessions have the new files (``tif1.published_formats``). A session
(a folder ``{gp}/{session}`` with a ``drivers.json``) is listed with

- ``session.v1`` when it holds ``session.v1.bin``;
- ``tel.v3`` when every lap file ``{driver}/{lap}_tel.json[.gz]`` of the session has its columnar file
  ``{driver}/tel.v3.{first}.bin``, and the session has at least one lap file.

A session with neither is left out. Run it in the data pipeline after the encoders, and commit the
index in the same push as the files, or after them: a reader that sees a session in the index asks
for its files at once.

    PYTHONPATH=src python tools/data/build_formats_index.py --repo-dir ~/data/2025
    PYTHONPATH=src python tools/data/build_formats_index.py --repo-dir ~/data/2025 --check

``--check`` writes nothing and exits 1 when the index on disk does not list what the folder holds
(``built_at`` is not compared). ``--git`` lists the files of git's index instead of the disk, for a
sparse checkout: ``git add`` the new files first. ``--out`` names another file (default
``{repo-dir}/formats.v1.json``).

Pitfalls: it reads folder listings only, never a file body, so a damaged file is listed; run the
encoders with ``--verify``. Files are never removed from the index by tif1's readers: a session that
was listed stays "published" in every cache that saw it, so do not delete published files.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

from tif1.core_utils.constants import columnar_chunk_first_lap, columnar_file_path
from tif1.core_utils.session_bundle import BUNDLE_FILE
from tif1.published_formats import (
    COLUMNAR_TELEMETRY,
    INDEX_FILE,
    SESSION_BUNDLE,
    decode_index,
    encode_index,
)

LAP_SUFFIX = "_tel.json"


def listed_files(repo_dir: Path, *, git: bool = False) -> list[str]:
    """The files of the checkout, relative to it: on disk, or in git's index (``--git``)."""
    if git:
        command = ["git", "-C", str(repo_dir), "ls-files", "-z"]
        done = subprocess.run(command, check=True, capture_output=True)
        return done.stdout.decode("utf-8").split("\0")
    patterns = ("*/*/*", "*/*/*/*")
    return [
        path.relative_to(repo_dir).as_posix()
        for pattern in patterns
        for path in repo_dir.glob(pattern)
    ]


def session_formats(files: set[str]) -> list[str]:
    """The formats that a session holds completely (``files``: paths below its folder)."""
    formats = [SESSION_BUNDLE] if BUNDLE_FILE in files else []
    wanted = set()
    for path in files:
        driver, _, name = path.partition("/")
        number = name.removesuffix(".gz").removesuffix(LAP_SUFFIX)
        if name.removesuffix(".gz").endswith(LAP_SUFFIX) and number.isdigit():
            wanted.add(columnar_file_path(driver, columnar_chunk_first_lap(int(number))))
    if wanted and wanted <= files:
        formats.append(COLUMNAR_TELEMETRY)
    return formats


def build(repo_dir: Path, *, git: bool = False) -> dict[str, list[str]]:
    """``{"{gp}/{session}": formats}`` of every session folder of the checkout."""
    folders: dict[str, set[str]] = {}
    for path in listed_files(repo_dir, git=git):
        parts = path.split("/", 2)
        if len(parts) == 3:
            folders.setdefault(f"{parts[0]}/{parts[1]}", set()).add(parts[2])
    sessions = {}
    for name, files in sorted(folders.items()):
        formats = session_formats(files) if "drivers.json" in files else []
        if formats:
            sessions[name] = formats
    return sessions


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo-dir", required=True, type=Path)
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--git", action="store_true", help="list git's index, not the disk")
    args = parser.parse_args()
    out = args.out or args.repo_dir / INDEX_FILE
    sessions = build(args.repo_dir, git=args.git)
    counts = {
        name: sum(name in formats for formats in sessions.values())
        for name in (SESSION_BUNDLE, COLUMNAR_TELEMETRY)
    }
    if args.check:
        try:
            current = decode_index(out.read_bytes())
        except (OSError, ValueError) as e:
            print(f"{out}: {e}")
            return 1
        wanted = {name: frozenset(formats) for name, formats in sessions.items()}
        differing = sorted(n for n in {*wanted, *current} if wanted.get(n) != current.get(n))
        print(f"{out}: {len(sessions)} sessions {counts}, {len(differing)} differ {differing[:5]}")
        return 1 if differing else 0
    body = encode_index(sessions)
    out.write_bytes(body)
    print(f"{out}: {len(sessions)} sessions {counts}, {len(body)} bytes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
