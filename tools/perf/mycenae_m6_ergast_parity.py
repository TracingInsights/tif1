"""Digest every pandas/polars Ergast frame a tree builds, or compare two digests.

Frames come from the Ergast fixtures of the unit suite (1950, 2024-2026 Stats files and
Jolpica pages, every category, cast and uncast), from synthetic edge cases (missing cells,
rows without a block, empty lists, broken values) and from the cached 2024/2025 queries of
TIF1_CACHE_DIR. A digest holds the class, the columns and their dtype, the index, the dtypes
and every cell with its Python type; an exception counts as an answer.

    PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
        python tools/perf/mycenae_m6_ergast_parity.py --out a.json
    python tools/perf/mycenae_m6_ergast_parity.py --compare a.json b.json
"""

import argparse
import copy
import json
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

FIXTURES = Path(__file__).resolve().parents[2] / "tests/fixtures/ergast"


def _digest(frame: Any) -> Any:
    if not hasattr(frame, "dtypes"):
        return repr(frame)
    if type(frame).__module__.startswith("polars") or hasattr(frame, "to_dicts"):
        return [
            type(frame).__name__,
            {n: str(t) for n, t in frame.schema.items()},
            [f"{type(v).__name__}:{v!r}" for row in frame.rows() for v in row],
        ]
    cells = {
        f"{i}|{name}": [f"{type(v).__name__}:{v!r}" for v in frame.iloc[:, i].tolist()]
        for i, name in enumerate(frame.columns)
    }
    return [
        type(frame).__name__,
        str(frame.columns.dtype),
        repr(frame.index),
        [str(t) for t in frame.dtypes],
        [type(frame.iloc[:, i].array).__name__ for i in range(frame.shape[1])],
        cells,
    ]


def _answer(build: Callable[[], Any]) -> Any:
    try:
        result = build()
    except Exception as exc:  # an exception is an answer too
        return f"{type(exc).__name__}: {exc}"
    if hasattr(result, "content"):
        return [_digest(result.description), [_digest(c) for c in result.content]]
    return _digest(result)


def _tables(structure: Any) -> Iterator[tuple[str, list, dict]]:
    """``(name, rows, category)`` of every table in the fixtures."""
    leaves = {
        "Results": structure.RaceResults,
        "QualifyingResults": structure.QualifyingResults,
        "SprintResults": structure.SprintResults,
        "Laps": structure.Laps,
        "PitStops": structure.PitStops,
        "DriverStandings": structure.DriverStandings,
        "ConstructorStandings": structure.ConstructorStandings,
    }
    simple = {
        "Seasons": structure.Seasons,
        "Drivers": structure.Drivers,
        "Constructors": structure.Constructors,
        "Circuits": structure.Circuits,
        "Status": structure.Status,
        "Races": structure.Races_Schedule,
        "StandingsLists": structure.StandingsLists_Driver,
    }
    for path in sorted(FIXTURES.rglob("*.json")):
        payload = json.loads(path.read_text(encoding="utf-8"))
        name = path.relative_to(FIXTURES).as_posix()
        for table in payload.get("MRData", payload).values():
            if not isinstance(table, dict):
                continue
            for key, category in simple.items():
                rows = table.get(key)
                if not isinstance(rows, list):
                    continue
                yield f"{name}:{key}", rows, category
                for index, row in enumerate(rows):
                    for leaf, leaf_category in leaves.items():
                        if leaf in row:
                            yield f"{name}:{index}:{leaf}", row[leaf], leaf_category


def _variants(rows: list) -> Iterator[tuple[str, list]]:
    """The rows as they are, then damaged the way real payloads (or none) are."""
    yield "plain", rows
    yield "one", rows[:1]
    yield "empty", []
    for label, keep in (("odd_missing", 0), ("even_missing", 1)):
        damaged = copy.deepcopy(rows)
        for index, row in enumerate(damaged):
            if index % 2 == keep and isinstance(row, dict):
                for key in list(row)[::2]:
                    del row[key]
        yield label, damaged
    for label, value in (("none", None), ("blank", ""), ("number", 7), ("list", ["1"])):
        damaged = copy.deepcopy(rows)
        for index, row in enumerate(damaged):
            if index % 3 == 1 and isinstance(row, dict):
                for key in list(row):
                    row[key] = value
        yield f"scalar_{label}", damaged
        damaged = copy.deepcopy(rows)
        for index, row in enumerate(damaged):
            for nested in row.values() if isinstance(row, dict) else ():
                items = nested if isinstance(nested, list) else [nested]
                for item in items:
                    if isinstance(item, dict) and index % 2:
                        for key in list(item)[index % 3 :: 3]:
                            item[key] = value
        yield f"nested_{label}", damaged
    damaged = copy.deepcopy(rows)
    for index, row in enumerate(damaged):
        for nested in row.values() if isinstance(row, dict) else ():
            for item in nested if isinstance(nested, list) else [nested]:
                if isinstance(item, dict):
                    for key in list(item)[index % 3 :: 3]:
                        del item[key]
    yield "nested_missing", damaged


_QUERIES: tuple[tuple[str, dict], ...] = (
    ("get_race_results", {"season": 2024}),
    ("get_race_results", {"season": 2024, "round": 5}),
    ("get_race_results", {"season": 2024, "driver": "alonso"}),
    ("get_race_results", {"season": 2024, "limit": 33, "offset": 12}),
    ("get_race_schedule", {"season": 2024}),
    ("get_race_schedule", {"season": 2025}),
    ("get_circuits", {"season": 2024}),
    ("get_constructor_info", {"season": 2024}),
    ("get_driver_standings", {"season": 2024}),
    ("get_lap_times", {"season": 2024, "round": 5}),
    ("get_lap_times", {"season": 2024, "round": 5, "driver": "alonso"}),
    ("get_pit_stops", {"season": 2024, "round": 5}),
    ("get_race_results", {"season": 2025, "round": 4}),
    ("get_qualifying_results", {"season": 2025, "round": 4}),
    ("get_sprint_results", {"season": 2025, "round": 2}),
)


def digest() -> dict[str, Any]:
    """Every answer of the tree on PYTHONPATH."""
    from tif1.ergast import Ergast, structure
    from tif1.ergast.interface import ErgastResultFrame

    out: dict[str, Any] = {}
    for name, rows, category in _tables(structure):
        for variant, data in _variants(rows):
            for cast in (True, False):
                before = json.dumps(data)
                out[f"{name}|{variant}|{cast}"] = _answer(
                    lambda d=data, c=category, a=cast: ErgastResultFrame(
                        response=d, category=c, auto_cast=a
                    )
                )
                if json.dumps(data) != before:
                    out[f"{name}|{variant}|{cast}|mutated"] = True
    for lib in ("pandas", "polars"):
        for cast in (True, False):
            ergast = Ergast(result_type=lib, auto_cast=cast)
            for method, kwargs in _QUERIES:
                out[f"{lib}|{cast}|{method}|{kwargs}"] = _answer(
                    lambda e=ergast, m=method, k=kwargs: getattr(e, m)(**k)
                )
    return out


def main() -> int:
    """Write a digest or compare two; exit 1 when an answer differs."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--out")
    parser.add_argument("--compare", nargs=2)
    args = parser.parse_args()
    if args.compare:
        a, b = (json.loads(Path(p).read_text(encoding="utf-8")) for p in args.compare)
        different = [k for k in sorted({*a, *b}) if a.get(k) != b.get(k)]
        errors = sum(isinstance(v, str) for v in a.values())
        print(f"{len(a)} / {len(b)} answers ({errors} exceptions), {len(different)} differ")
        for key in different[:40]:
            print("  ", key, "\n     ", str(a.get(key))[:300], "\n     ", str(b.get(key))[:300])
        return int(bool(different))
    Path(args.out).write_text(json.dumps(digest()), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
