"""Does the second backend's load of a session cost more in one release than in another?

Two installed releases (their interpreters) load the same session, taking turns.
Cases per release and round, each on a new cache directory filled over the network:

* ``after``  one process: pandas downloads and reads all laps, then polars reads them at once;
* ``pause``  the same with ``--pause`` seconds between the two, so that the background
  cache writers of the pandas load have finished;
* ``fresh``  pandas in one process, polars in a new process on that cache (its first read);
* ``again``  polars in one more new process (reads what ``fresh`` stored).

Wall and process CPU seconds of the polars part are printed, with medians at the end.

    python tools/perf/second_backend_ab.py old=/v12/bin/python new=/v13/bin/python \
        --session 2019 Monaco Race --rounds 3 --cases after,pause,fresh
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import statistics
import subprocess
import tempfile

CHILD = """
import json, sys, time
import tif1
year, gp, name, libs, pause = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], float(sys.argv[5])
out = {}
for i, lib in enumerate(libs.split(",")):
    if i and pause:
        time.sleep(pause)
    t, c = time.perf_counter(), time.process_time()
    session = tif1.get_session(year, gp, name, lib=lib)
    session.load()
    loaded = time.perf_counter() - t
    frames = session.fetch_all_laps_telemetry()
    out[lib] = {"load": loaded, "wall": time.perf_counter() - t, "cpu": time.process_time() - c,
                "rows": sum(map(len, frames.values()))}
print("RESULT " + json.dumps(out))
"""


def run(python: str, cache: str, session: list[str], libs: str, pause: float) -> dict:
    env = {**os.environ, "HOME": cache, "TIF1_CACHE_DIR": f"{cache}/c"}
    env.pop("TIF1_OFFLINE_MODE", None)
    env.pop("PYTHONPATH", None)
    done = subprocess.run(
        [python, "-W", "ignore", "-c", CHILD, *session, libs, str(pause)],
        env=env,
        cwd=cache,
        capture_output=True,
        text=True,
        check=False,
    )
    for line in done.stdout.splitlines():
        if line.startswith("RESULT "):
            return json.loads(line[7:])
    raise SystemExit(done.stderr[-2000:])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("releases", nargs="+", metavar="NAME=PYTHON")
    parser.add_argument("--session", nargs=3, default=["2019", "Monaco", "Race"])
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--cases", default="after,pause,fresh")
    parser.add_argument("--pause", type=float, default=12.0)
    args = parser.parse_args()
    releases = [item.split("=", 1) for item in args.releases]
    seen: dict[tuple[str, str], list[dict]] = {}

    def note(case: str, name: str, result: dict) -> None:
        seen.setdefault((case, name), []).append(result)
        shown = " ".join(f"{key}={value:.2f}" for key, value in result.items() if key != "rows")
        print(f"{case:6} {name:5} {shown} rows={result['rows']}", flush=True)

    for number in range(args.rounds):
        order = releases if number % 2 == 0 else releases[::-1]
        for case in args.cases.split(","):
            for name, python in order:
                cache = tempfile.mkdtemp(prefix="second_backend_")
                try:
                    if case == "fresh":
                        run(python, cache, args.session, "pandas", 0)
                        note("fresh", name, run(python, cache, args.session, "polars", 0)["polars"])
                        note("again", name, run(python, cache, args.session, "polars", 0)["polars"])
                    else:
                        pause = args.pause if case == "pause" else 0.0
                        result = run(python, cache, args.session, "pandas,polars", pause)
                        note(case, name, result["polars"])
                finally:
                    shutil.rmtree(cache, ignore_errors=True)
    print("medians")
    for (case, name), results in seen.items():
        wall = [item["wall"] for item in results]
        cpu = statistics.median(item["cpu"] for item in results)
        print(
            f"{case:6} {name:5} wall {statistics.median(wall):.2f} s "
            f"(min {min(wall):.2f}, max {max(wall):.2f}) cpu {cpu:.2f} s n={len(wall)}"
        )


if __name__ == "__main__":
    main()
