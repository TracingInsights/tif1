"""Mycenae M5: every polars answer of ``tif1.ergast`` over seven decades, as digests.

Runs a fixed list of ``Ergast(result_type="polars")`` and standings queries on
the tree in PYTHONPATH and writes, per frame, its class, schema, chunk count,
paging headers and a SHA-1 of its values. ``--compare`` diffs two such files.

Prime a cache once online (about 250 Stats files and 3 Jolpica requests), then
run both trees offline on it, each in its own process:

    export TIF1_CACHE_DIR=<private empty dir>
    PYTHONPATH=<control>/src python tools/perf/mycenae_m5_ergast_parity.py --out /dev/null
    export TIF1_OFFLINE_MODE=true
    PYTHONPATH=<control>/src python tools/perf/mycenae_m5_ergast_parity.py --out a.json
    PYTHONPATH=<tree>/src python tools/perf/mycenae_m5_ergast_parity.py --out b.json
    python tools/perf/mycenae_m5_ergast_parity.py --compare a.json b.json

The Jolpica fallback is off except for the three queries only Jolpica answers.
A query that raises is recorded by its exception, so the error paths are
compared too. Pitfall: ``fallbacks`` lists the frames the candidate still built
with pandas; it is informative and not part of the comparison.
"""

import argparse
import hashlib
import json
import sys
from pathlib import Path
from typing import Any

WHOLE_SEASONS = (1950, 1996, 2012, 2024, 2026)
ONE_ROUND = (1955, 1958, 1975, 1991, 2003, 2010, 2019, 2021, 2025)


#: The only queries allowed to reach Jolpica (one request each).
_JOLPICA_QUERIES = {"get_seasons", "get_driver_info", "get_finishing_status"}


def _digest(frame: Any) -> dict:
    import polars as pl

    values = repr([(name, frame[name].to_list()) for name in frame.columns])
    return {
        "class": type(frame).__name__,
        "polars": isinstance(frame, pl.DataFrame),
        "shape": list(frame.shape),
        "schema": {name: str(dtype) for name, dtype in frame.schema.items()},
        "nulls": [frame[name].null_count() for name in frame.columns],
        "chunks": frame.n_chunks(),
        "sha1": hashlib.sha1(values.encode()).hexdigest(),
    }


def _queries() -> list[tuple[str, dict]]:
    queries: list[tuple[str, dict]] = []
    season_wide = (
        "get_race_results",
        "get_qualifying_results",
        "get_sprint_results",
        "get_race_schedule",
        "get_circuits",
        "get_constructor_info",
        "get_driver_standings",
        "get_constructor_standings",
    )
    per_round = (*season_wide, "get_lap_times", "get_pit_stops")
    for year in WHOLE_SEASONS:
        queries += [(name, {"season": year}) for name in season_wide]
    for year in (*WHOLE_SEASONS, *ONE_ROUND):
        queries += [(name, {"season": year, "round": 2}) for name in per_round]
    queries += [(name, {"season": 2024, "round": 2, "auto_cast": False}) for name in per_round]
    queries += [(name, {"season": 1950, "round": 2, "auto_cast": False}) for name in per_round]
    queries += [
        ("get_race_results", {"season": 2024, "limit": 30, "offset": 15}),
        ("get_race_schedule", {"season": 2024, "limit": 5}),
        ("get_race_results", {"season": 2024, "driver": "hamilton"}),
        ("get_lap_times", {"season": 2024, "round": 2, "lap_number": 3}),
        ("get_seasons", {"limit": 5}),
        ("get_driver_info", {"season": 2024, "limit": 30}),
        ("get_finishing_status", {"season": 2024}),
    ]
    return queries


def _run() -> dict:
    import tif1
    from tif1.ergast import Ergast

    fallbacks: list[str] = []
    current = [""]
    try:
        from tif1.ergast import polars_frames
    except ImportError:
        pass
    else:
        native = polars_frames.native_frame

        def _spy(columns: dict) -> Any:
            frame = native(columns)
            if frame is None:
                fallbacks.append(current[0])
            return frame

        polars_frames.native_frame = _spy

    out: dict[str, Any] = {}

    def record(key: str, call: Any) -> None:
        current[0] = key
        try:
            answer = call()
        except Exception as exc:  # an error is an answer to compare
            out[key] = {"error": f"{type(exc).__name__}: {exc}"}
            return
        if hasattr(answer, "content"):
            out[f"{key} description"] = _digest(answer.description)
            for index, frame in enumerate(answer.content):
                out[f"{key} content[{index}]"] = _digest(frame)
        else:
            out[key] = _digest(answer)
        if hasattr(answer, "source"):
            out[f"{key} meta"] = {
                "class": type(answer).__name__,
                "source": answer.source,
                "total": answer.total_results,
                "complete": answer.is_complete,
            }

    config = tif1.get_config()
    ergast = Ergast(result_type="polars")
    for name, kwargs in _queries():
        config.set("ergast_fallback", name in _JOLPICA_QUERIES)
        record(f"{name}({kwargs})", lambda n=name, k=kwargs: getattr(ergast, n)(**k))
    config.set("ergast_fallback", False)
    for year in (*WHOLE_SEASONS, *ONE_ROUND):
        for name in ("get_driver_standings", "get_constructor_standings"):
            for args in ((year,), (year, 2)):
                record(
                    f"tif1.{name}{args}",
                    lambda n=name, a=args: getattr(tif1, n)(*a, lib="polars"),
                )
    return {"answers": out, "fallbacks": fallbacks}


def main() -> int:
    """Write the digests of this tree, or compare two files."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--out")
    parser.add_argument("--compare", nargs=2)
    args = parser.parse_args()
    if args.compare:
        a, b = (json.loads(Path(p).read_text(encoding="utf-8"))["answers"] for p in args.compare)
        differ = [key for key in sorted(a.keys() | b.keys()) if a.get(key) != b.get(key)]
        for key in differ[:20]:
            print(key, "\n  a:", a.get(key), "\n  b:", b.get(key))
        print(f"{len(a)} answers, {len(differ)} differ")
        return 1 if differ else 0
    result = _run()
    answers = result["answers"]
    errors = [key for key, value in answers.items() if "error" in value]
    Path(args.out).write_text(json.dumps(result, indent=0) + "\n", encoding="utf-8")
    print(f"{len(answers)} answers, {len(errors)} errors, {len(result['fallbacks'])} fallbacks")
    print("errors:", *(f"{key} {answers[key]['error'][:80]}" for key in errors[:40]), sep="\n  ")
    print("fallbacks:", *result["fallbacks"][:20], sep="\n  ")
    print("pandas imported:", "pandas" in sys.modules)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
