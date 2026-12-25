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
(``built_at`` is not compared). ``--out`` names another file (default
``{repo-dir}/formats.v1.json``).

Pitfalls: it reads folder listings only, never a file body, so a damaged file is listed; run the
encoders with ``--verify``. Files are never removed from the index by tif1's readers: a session that
was listed stays "published" in every cache that saw it, so do not delete published files.
"""

from __future__ import annotations

import argparse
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


def session_formats(folder: Path) -> list[str]:
    """The formats that the session folder ``folder`` holds completely."""
    formats = [SESSION_BUNDLE] if (folder / BUNDLE_FILE).is_file() else []
    laps = 0
    complete = True
    for driver in sorted(p for p in folder.iterdir() if p.is_dir()):
        names = {p.name for p in driver.iterdir()}
        for lap_file in {name.removesuffix(".gz") for name in names}:
            number = lap_file.removesuffix(LAP_SUFFIX)
            if lap_file.endswith(LAP_SUFFIX) and number.isdigit():
                laps += 1
                first = columnar_chunk_first_lap(int(number))
                if columnar_file_path(driver.name, first).rsplit("/", 1)[-1] not in names:
                    complete = False
    if laps and complete:
        formats.append(COLUMNAR_TELEMETRY)
    return formats


def build(repo_dir: Path) -> dict[str, list[str]]:
    """``{"{gp}/{session}": formats}`` of every session folder of the checkout."""
    sessions: dict[str, list[str]] = {}
    for drivers in sorted(repo_dir.glob("*/*/drivers.json")):
        folder = drivers.parent
        formats = session_formats(folder)
        if formats:
            sessions[f"{folder.parent.name}/{folder.name}"] = formats
    return sessions


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo-dir", required=True, type=Path)
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    out = args.out or args.repo_dir / INDEX_FILE
    sessions = build(args.repo_dir)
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
