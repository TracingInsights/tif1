"""Mycenae M17: several tif1 processes on one cache directory.

Never starts more than four processes at once. Offline, both arms interleaved.

Scenarios (``--scenarios``):

- ``readers``: 1 and 4 fresh warm readers started together on ``--warm-cache``
  (a warm load writes nothing). With ``--copies`` the four readers also run on
  a cache copy each: the most a change to the shared cache could save.
- ``held``: process A stores one payload and stays open for ``--hold``
  seconds, as a notebook does; process B then stores one payload. Prints how
  long B's write and close took, whether B saw A's row and whether B's payload
  was stored.
- ``dropped``: ``held`` with ``TIF1_SQLITE_TIMEOUT=1``, shorter than the hold.
  B stores a second payload after A closed (``stored_later``).
- ``killed``: A stores three payloads, idles one second and is killed. Prints
  how many rows survived.
- ``beside``: a writer stores telemetry payloads without a pause while three
  readers load the session from the same (scratch) cache (``busy``) or from
  another copy (``apart``: the CPU and disk load without the shared cache).
- ``first_open``: four processes create one empty cache at once, five times.
  Prints how many ended up without SQLite.
- ``two_writers``: two processes store 1128 telemetry payloads each, at once.
- ``burst``: one process alone stores 1128 telemetry payloads and closes: the
  price a change to the commits puts on a single process.
- ``stall``: one process stores 20 payloads of ~3 MB, then reads the cache for
  1.5 s: the longest read shows what a commit in the background blocks.

Usage (through tools/perf/heavy.py)::

    python tools/perf/mycenae_m17_contention.py --control-src $R/control/src \
        --candidate-src $R/M17/src --warm-cache $R/cache/warm --scratch $R/cache/M17 \
        --scenarios held --pairs 8
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

GP, SESSION = "Bahrain%20Grand%20Prix", "Race"

READER = """
import sys, time
t0 = time.perf_counter()
import tif1, tif1.cache as cm
lib, workload = sys.argv[1], sys.argv[2]
s = tif1.get_session(2025, "Bahrain Grand Prix", "Race", lib=lib)
n = len(s.laps)
t1 = time.perf_counter()
if workload == "all_tel":
    s.fetch_all_laps_telemetry()
t2 = time.perf_counter()
c = cm.get_cache()
ok = c.conn is not None
c.close()
t3 = time.perf_counter()
del c
import json
print(json.dumps({"laps": (t1-t0)*1e3, "tel": (t2-t1)*1e3, "close": (t3-t2)*1e3, "ok": ok, "n": n}))
"""

HOLDER = """
import sys, time
from pathlib import Path
from tif1.cache import Cache
c = Cache(Path(sys.argv[1]))
for i in range(int(sys.argv[3])):
    c.set(f"m17/holder{i}", {"a": i})
print("ready", flush=True)
time.sleep(float(sys.argv[2]))
c.close()
"""

WRITER = """
import sys, time, json
from pathlib import Path
from tif1.cache import Cache
c = Cache(Path(sys.argv[1]))
saw = c.get("m17/holder0") is not None
t0 = time.perf_counter()
c.set("m17/writer", {"b": 1})
t1 = time.perf_counter()
late = len(sys.argv) > 2
if late:
    c.has_json_entry("m17/other")  # a read while A still holds the lock
    time.sleep(float(sys.argv[2]))
    c.set("m17/late", {"b": 2})
t2 = time.perf_counter()
c.close()
t3 = time.perf_counter()
c = Cache(Path(sys.argv[1]))
rec = {"set": (t1-t0)*1e3, "close": (t3-t2)*1e3, "saw_holder": saw,
       "stored": c.get("m17/writer") is not None}
if late:
    rec["stored_later"] = c.get("m17/late") is not None
print(json.dumps(rec))
"""

OPENER = """
import sys, time, json
from pathlib import Path
from tif1.cache import Cache
while time.time() < float(sys.argv[2]):
    pass
t0 = time.perf_counter()
c = Cache(Path(sys.argv[1]))
t1 = time.perf_counter()
print(json.dumps({"open": (t1-t0)*1e3, "ok": c.conn is not None}))
"""

BURST = """
import sys, time, json, random
from pathlib import Path
from tif1.cache import Cache
c = Cache(Path(sys.argv[1]))
seconds, count = float(sys.argv[2]), int(sys.argv[3])
rnd = random.Random(1)
tel = {"tel": {k: [rnd.random() * 300 for _ in range(350)] for k in ("speed", "x", "y", "z", "rpm")}}
if seconds:
    print("ready", flush=True)
t0 = time.perf_counter()
i = 0
while (time.perf_counter() - t0 < seconds) if seconds else (i < count):
    c.set_telemetry(2025, sys.argv[4], "Race", f"D{i % 20}", i // 20, tel)
    i += 1
t1 = time.perf_counter()
c.close()
t2 = time.perf_counter()
print(json.dumps({"write": (t1-t0)*1e3, "close": (t2-t1)*1e3, "rows": i}))
"""


STALL = """
import base64, json, os, sys, time
from pathlib import Path
from tif1.cache import Cache
c = Cache(Path(sys.argv[1]))
blobs = [json.dumps({"a": base64.b64encode(os.urandom(2_250_000)).decode()}).encode() for _ in range(20)]
t0 = time.perf_counter()
for i, blob in enumerate(blobs):
    c.set_raw(f"m17/{i}", blob)
t1 = time.perf_counter()
longest = 0.0
while time.perf_counter() - t1 < 1.5:
    r0 = time.perf_counter()
    c.has_json_entry("m17/other")
    longest = max(longest, time.perf_counter() - r0)
    time.sleep(0.001)
t2 = time.perf_counter()
c.close()
print(json.dumps({"write": (t1-t0)*1e3, "longest_read": longest*1e3, "close": (time.perf_counter()-t2)*1e3}))
"""


def _env(src: str, cache: str) -> dict[str, str]:
    return dict(os.environ, PYTHONPATH=src, TIF1_CACHE_DIR=cache, TIF1_OFFLINE_MODE="true")


def _start(code: str, src: str, cache: str, *args: str) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-c", code, *args],
        env=_env(src, cache),
        stdout=subprocess.PIPE,
        text=True,
    )


def _finish(proc: subprocess.Popen) -> dict:
    out, _ = proc.communicate(timeout=120)
    if proc.returncode != 0:
        raise RuntimeError(f"child failed with {proc.returncode}")
    return json.loads(out.strip().splitlines()[-1])


def _fresh(scratch: Path) -> str:
    shutil.rmtree(scratch / "small", ignore_errors=True)
    (scratch / "small").mkdir(parents=True)
    return str(scratch / "small")


def readers(src: str, args: argparse.Namespace) -> dict:
    out: dict = {}
    layouts = {"one": [args.warm_cache], "four": [args.warm_cache] * 4}
    if args.copies:
        copies = [str(Path(args.scratch) / f"copy{i}") for i in range(4)]
        for copy in copies:
            if not Path(copy).exists():
                Path(copy).mkdir(parents=True)
                shutil.copy(Path(args.warm_cache) / "cache.sqlite", copy)
        layouts["four_copies"] = copies
    for label in random.sample(list(layouts), len(layouts)):
        caches = layouts[label]
        t0 = time.perf_counter()
        procs = [_start(READER, src, c, args.lib, args.workload) for c in caches]
        recs = [_finish(p) for p in procs]
        out[f"{label}.wall"] = (time.perf_counter() - t0) * 1e3
        for key in ("laps", "tel", "close"):
            out[f"{label}.{key}"] = statistics.median(r[key] for r in recs)
        out[f"{label}.uncached"] = sum(not r["ok"] for r in recs)
    return out


def held(src: str, args: argparse.Namespace, *late: str) -> dict:
    cache = _fresh(Path(args.scratch))
    subprocess.run(
        [sys.executable, "-c", HOLDER, cache, "0", "0"],
        env=_env(src, cache),
        check=True,
        stdout=subprocess.DEVNULL,
    )
    holder = _start(HOLDER, src, cache, cache, str(args.hold), "1")
    assert holder.stdout is not None
    holder.stdout.readline()
    rec = _finish(_start(WRITER, src, cache, cache, *late))
    holder.communicate(timeout=120)
    return {k: float(v) for k, v in rec.items()}


def dropped(src: str, args: argparse.Namespace) -> dict:
    os.environ["TIF1_SQLITE_TIMEOUT"] = "1"
    try:
        return held(src, args, str(args.hold))
    finally:
        del os.environ["TIF1_SQLITE_TIMEOUT"]


def killed(src: str, args: argparse.Namespace) -> dict:
    import sqlite3

    cache = _fresh(Path(args.scratch))
    holder = _start(HOLDER, src, cache, cache, "60", "3")
    assert holder.stdout is not None
    holder.stdout.readline()
    time.sleep(1.0)
    holder.kill()
    holder.communicate()
    conn = sqlite3.connect(Path(cache) / "cache.sqlite")
    count = conn.execute("SELECT count(*) FROM cache").fetchone()[0]
    check = conn.execute("PRAGMA integrity_check").fetchone()[0]
    conn.close()
    return {"rows_kept": float(count), "intact": float(check == "ok")}


def beside(src: str, args: argparse.Namespace) -> dict:
    dirs = [Path(args.scratch) / name for name in ("beside", "apart")]
    for path in dirs:
        shutil.rmtree(path, ignore_errors=True)
        path.mkdir(parents=True)
        shutil.copy(Path(args.warm_cache) / "cache.sqlite", path)
    out: dict = {}
    for label, target in (("busy", dirs[0]), ("apart", dirs[1])):
        writer = _start(BURST, src, str(target), str(target), "3", "0", "M17")
        assert writer.stdout is not None
        writer.stdout.readline()
        recs = [
            _finish(p)
            for p in [_start(READER, src, str(dirs[0]), args.lib, args.workload) for _ in "123"]
        ]
        wal = target / "cache.sqlite-wal"
        out[f"{label}.wal_mb"] = wal.stat().st_size / 1e6 if wal.exists() else 0.0
        out[f"{label}.writer_rows"] = _finish(writer)["rows"]
        for key in ("laps", "tel", "close"):
            out[f"{label}.{key}"] = statistics.median(r[key] for r in recs)
        out[f"{label}.uncached"] = sum(not r["ok"] for r in recs)
    for path in dirs:
        shutil.rmtree(path)
    return out


def first_open(src: str, args: argparse.Namespace) -> dict:
    slowest, uncached = 0.0, 0
    for _ in range(5):
        cache = _fresh(Path(args.scratch))
        start = str(time.time() + 1.0)
        recs = [_finish(p) for p in [_start(OPENER, src, cache, cache, start) for _ in "1234"]]
        slowest = max(slowest, *(r["open"] for r in recs))
        uncached += sum(not r["ok"] for r in recs)
    return {"open_max": slowest, "uncached_of_20": float(uncached)}


def two_writers(src: str, args: argparse.Namespace) -> dict:
    import sqlite3

    cache = _fresh(Path(args.scratch))
    procs = [_start(BURST, src, cache, cache, "0", "1128", name) for name in ("M17a", "M17b")]
    total = max(sum(r[k] for k in ("write", "close")) for r in [_finish(p) for p in procs])
    conn = sqlite3.connect(Path(cache) / "cache.sqlite")
    rows = conn.execute("SELECT count(*) FROM telemetry_cache").fetchone()[0]
    intact = conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    conn.close()
    return {"slowest_total": total, "rows_of_2256": float(rows), "intact": float(intact)}


def stall(src: str, args: argparse.Namespace) -> dict:
    cache = _fresh(Path(args.scratch))
    return _finish(_start(STALL, src, cache, cache))


def burst(src: str, args: argparse.Namespace) -> dict:
    cache = _fresh(Path(args.scratch))
    rec = _finish(_start(BURST, src, cache, cache, "0", "1128", "M17"))
    return {"write": rec["write"], "close": rec["close"], "total": rec["write"] + rec["close"]}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--control-src", required=True)
    parser.add_argument("--candidate-src")
    parser.add_argument("--warm-cache", required=True)
    parser.add_argument("--scratch", required=True)
    parser.add_argument("--scenarios", default="held")
    parser.add_argument("--pairs", type=int, default=3)
    parser.add_argument("--lib", default="polars", choices=["pandas", "polars"])
    parser.add_argument("--workload", default="laps", choices=["laps", "all_tel"])
    parser.add_argument("--hold", type=float, default=4.0)
    parser.add_argument("--copies", action="store_true")
    parser.add_argument("--out")
    args = parser.parse_args()
    arms = {"control": args.control_src}
    if args.candidate_src:
        arms["candidate"] = args.candidate_src
    summary: dict = {}
    for name in args.scenarios.split(","):
        recs: dict[str, list[dict]] = {arm: [] for arm in arms}
        for i in range(args.pairs):
            for arm in list(arms) if i % 2 == 0 else list(arms)[::-1]:
                recs[arm].append(globals()[name](arms[arm], args))
        summary[name] = {}
        for key in recs["control"][0]:
            row = {arm: [round(r[key], 2) for r in recs[arm]] for arm in arms}
            line = "  ".join(
                f"{arm} {statistics.median(v):9.2f} (min {min(v):.2f} max {max(v):.2f})"
                for arm, v in row.items()
            )
            if "candidate" in row:
                wins = sum(b < a for a, b in zip(row["control"], row["candidate"], strict=True))
                line += f"  lower {wins}/{args.pairs}"
            summary[name][key] = row
            print(f"[{name}] {key:18s} {line}", flush=True)
    if args.out:
        Path(args.out).write_text(json.dumps(summary, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
