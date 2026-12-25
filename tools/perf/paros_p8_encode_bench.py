"""Time the data-pipeline encoders of one or more trees and compare the files they write (Paros P8).

It runs ``tools/data/encode_driver_telemetry.py`` (or ``encode_session_bundle.py`` with
``--tool bundle``) of each tree in a fresh process, with ``PYTHONPATH`` set to that tree's ``src``,
pinned to the first N cores with ``taskset``. The runs of the trees are interleaved. For each run it
records the wall time, the CPU time of the process and its workers, the peak memory of the whole
process tree (proportional set size, sampled every 50 ms) and one SHA-256 over the files written. Trees whose
digests are equal wrote byte-identical files.

Run it from a tree root, on the sandbox::

    $PY tools/perf/paros_p8_encode_bench.py --tree control=$R/control --tree cand=$C \\
        --tree cand4=$C::--jobs::4 --cores 2,4 --reps 3 --out $C/out/bench.json -- \\
        --cache $R/cache/warm --year 2025 --gp "Bahrain Grand Prix" --session Race

- ``--tree NAME=PATH`` names a tree. ``::ARG`` parts after the path are extra arguments for that
  tree's encoder only (``cand4=$C::--jobs::4``).
- The arguments after ``--`` go to every encoder (the source). Do not pass ``--out-dir``: the tool
  gives each run its own folder under ``--work`` and deletes it after hashing.
- ``--verify`` adds the encoder's ``--verify``.
- ``--dump-json-dir DIR`` writes the lap payloads of the ``--cache`` session as
  ``DIR/{year}/{gp}/{session}/{driver}/{lap}_tel.json.gz``, the layout of a data repository, and
  exits. Use it to try ``--json-dir`` and ``--repo-dir``.
- ``--digest DIR`` (repeatable) prints the digest, the count and the size of the ``*.bin`` files under
  a folder and exits: compare a session folder of a ``--repo-dir`` run with a run of the bench.

Pitfalls: the memory figure needs ``/proc`` (Linux). The CPU time covers the workers only after the
encoder has waited for them, which a process pool does. ``taskset`` must be installed. The first run
of a tree pays the page cache of the source: use ``--reps 2`` or more and read the median.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import shutil
import sqlite3
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path
from urllib.parse import quote, unquote

TOOLS = {
    "telemetry": "tools/data/encode_driver_telemetry.py",
    "bundle": "tools/data/encode_session_bundle.py",
}


def _children(pid: int) -> list[int]:
    out: list[int] = []
    try:
        for task in Path(f"/proc/{pid}/task").iterdir():
            children = (task / "children").read_text(encoding="ascii")
            out += [int(part) for part in children.split()]
    except OSError:
        pass
    return out


def _pss_kb(pid: int) -> int:
    try:
        with open(f"/proc/{pid}/smaps_rollup", encoding="ascii") as handle:
            for line in handle:
                if line.startswith("Pss:"):
                    return int(line.split()[1])
    except OSError:
        pass
    return 0


def _tree_pss_kb(pid: int) -> int:
    total, todo = 0, [pid]
    while todo:
        current = todo.pop()
        total += _pss_kb(current)
        todo += _children(current)
    return total


def _digest(folder: Path, pattern: str = "*") -> tuple[str, int, int]:
    sha = hashlib.sha256()
    count = size = 0
    for path in sorted(folder.rglob(pattern)):
        if path.is_file():
            body = path.read_bytes()
            sha.update(path.relative_to(folder).as_posix().encode() + b"\0")
            sha.update(len(body).to_bytes(8, "little") + body)
            count += 1
            size += len(body)
    return sha.hexdigest()[:16], count, size


def run_once(tree: Path, tool: str, extra: list[str], cores: int, out_dir: Path) -> dict:
    """One encoder run: wall, CPU, peak memory, digest of the files."""
    shutil.rmtree(out_dir, ignore_errors=True)
    env = dict(os.environ, PYTHONPATH=str(tree / "src"))
    command = ["taskset", "-c", f"0-{cores - 1}", sys.executable, str(tree / TOOLS[tool])]
    command += [*extra, "--out-dir", str(out_dir)]
    peak = [0]
    done = threading.Event()
    start = time.perf_counter()
    process = subprocess.Popen(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    def sample() -> None:
        while not done.wait(0.05):
            peak[0] = max(peak[0], _tree_pss_kb(process.pid))

    sampler = threading.Thread(target=sample, daemon=True)
    sampler.start()
    assert process.stdout is not None
    output = process.stdout.read().decode(errors="replace")
    _pid, status, usage = os.wait4(process.pid, 0)
    wall = time.perf_counter() - start
    done.set()
    sampler.join()
    digest, files, size = _digest(out_dir) if out_dir.exists() else ("-", 0, 0)
    shutil.rmtree(out_dir, ignore_errors=True)
    return {
        "wall_s": round(wall, 3),
        "cpu_s": round(usage.ru_utime + usage.ru_stime, 3),
        "peak_pss_mb": round(peak[0] / 1024, 1),
        "max_rss_one_process_mb": round(usage.ru_maxrss / 1024, 1),
        "exit": os.waitstatus_to_exitcode(status),
        "digest": digest,
        "files": files,
        "bytes": size,
        "last_line": output.strip().splitlines()[-1] if output.strip() else "",
    }


def dump_json_dir(cache_dir: Path, year: int, gp: str, session: str, target: Path) -> None:
    """The session's lap payloads of a tif1 cache as a data-repository folder (gzipped JSON)."""
    from tif1.cache import _decode_sqlite_value

    conn = sqlite3.connect(f"file:{(cache_dir / 'cache.sqlite').as_posix()}?mode=ro", uri=True)
    rows = conn.execute(
        "SELECT driver, lap, data FROM telemetry_cache WHERE year = ? AND gp = ? AND session = ?",
        (year, quote(unquote(gp)), session),
    )
    count = 0
    folder = target / str(year) / unquote(gp) / session
    for driver, lap, data in rows:
        raw = _decode_sqlite_value(data)
        body = raw if isinstance(raw, bytes) else raw.encode("utf-8")
        (folder / driver).mkdir(parents=True, exist_ok=True)
        (folder / driver / f"{int(lap)}_tel.json.gz").write_bytes(gzip.compress(body, 6))
        count += 1
    conn.close()
    print(f"{folder.as_posix()}: {count} lap files")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--tree", action="append", default=[], help="NAME=PATH[::ARG...]")
    parser.add_argument("--tool", choices=sorted(TOOLS), default="telemetry")
    parser.add_argument("--cores", default="4", help="comma list of core counts (taskset)")
    parser.add_argument("--reps", type=int, default=2)
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--work", type=Path, default=Path("out/p8_bench"))
    parser.add_argument("--out", type=Path, help="write the runs as JSON")
    parser.add_argument("--dump-json-dir", type=Path)
    parser.add_argument("--digest", action="append", default=[], type=Path)
    parser.add_argument("--cache", type=Path, help="with --dump-json-dir")
    parser.add_argument("--year", type=int)
    parser.add_argument("--gp")
    parser.add_argument("--session")
    parser.add_argument("rest", nargs="*", help="after --: arguments for every encoder")
    args = parser.parse_args()

    if args.digest:
        for folder in args.digest:
            digest, count, size = _digest(folder, "*.bin")
            print(f"{digest} files={count} bytes={size} {folder.as_posix()}")
        return 0
    if args.dump_json_dir is not None:
        if not (args.cache and args.year and args.gp and args.session):
            parser.error("--dump-json-dir needs --cache, --year, --gp and --session")
        dump_json_dir(args.cache, args.year, args.gp, args.session, args.dump_json_dir)
        return 0

    trees: list[tuple[str, Path, list[str]]] = []
    for spec in args.tree:
        name, _, rest = spec.partition("=")
        path, *extra = rest.split("::")
        trees.append((name, Path(path).resolve(), extra))
    if not trees:
        parser.error("no --tree")
    shared = list(args.rest) + (["--verify"] if args.verify else [])
    runs: list[dict] = []
    for cores in [int(part) for part in args.cores.split(",")]:
        for rep in range(args.reps):
            for name, path, extra in trees:
                result = run_once(path, args.tool, shared + extra, cores, args.work / name)
                result.update(tree=name, cores=cores, rep=rep, verify=args.verify)
                runs.append(result)
                print(
                    f"{name:<10} cores={cores} rep={rep} wall={result['wall_s']:7.2f}s "
                    f"cpu={result['cpu_s']:7.2f}s peak={result['peak_pss_mb']:7.1f}MB "
                    f"files={result['files']} bytes={result['bytes']} {result['digest']} "
                    f"exit={result['exit']} | {result['last_line'][:110]}",
                    flush=True,
                )
    print("\nmedians (wall s, cpu s, peak MB):")
    for cores in sorted({run["cores"] for run in runs}):
        for name, _path, _extra in trees:
            mine = [run for run in runs if run["tree"] == name and run["cores"] == cores]
            digests = sorted({run["digest"] for run in mine})
            print(
                f"  {name:<10} cores={cores} "
                f"wall={statistics.median(run['wall_s'] for run in mine):7.2f} "
                f"cpu={statistics.median(run['cpu_s'] for run in mine):7.2f} "
                f"peak={statistics.median(run['peak_pss_mb'] for run in mine):7.1f} "
                f"digest={','.join(digests)}"
            )
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(runs, indent=1), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
