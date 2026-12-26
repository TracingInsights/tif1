"""Decode time of the race's lap JSON per arm, the arms interleaved lap by lap.

    $R/venv5/bin/python tools/perf/blood/json/bench.py $R/cache/warm --rounds 8 rust rust-flat rust-flat#2 blood

`name#2` runs an arm a second time (A/A). Every payload is read once before its arms run, all arms
write into the same buffers, and the order of the arms is shuffled for every lap. An arm never runs
right after its twin: the branch predictor still knows the lap then, worth 4 to 5%. A round
is every `--step`-th lap once per arm. `--threads 4` gives each thread its own buffers and a quarter of
the laps, and runs one arm at a time. `pyo3` is the installed `tif1_native.decode_telemetry`, which
also builds the numpy arrays. `--only ints|short|long|strings` keeps the channels of one kind (long: 12
or more characters per float), to see where an arm loses. Printed per arm: best and median round, MB/s, share of the best Rust arm
of the same CPU level (the names with and without `-v3`), rounds won against it.
"""

import argparse
import itertools
import random
import re
import statistics
import threading
import time

from arms import DICT, NUMERIC, Arm, Buffers
from laps import race_payloads

parser = argparse.ArgumentParser()
parser.add_argument("cache")
parser.add_argument("arms", nargs="+")
parser.add_argument("--rounds", type=int, default=8)
parser.add_argument("--step", type=int, default=1)
parser.add_argument("--threads", type=int, default=1)
parser.add_argument("--only", choices=("ints", "short", "long", "strings"))
args = parser.parse_args()


def only(body: bytes, kind: str) -> bytes:
    kept = []
    for key, array in re.findall(rb'("\w+"):(\[[^\]]*\])', body):
        width = len(array) / (array.count(b",") + 1)
        floats = "long" if width >= 12 else "short"
        found = "strings" if b'"' in array else floats if b"." in array else "ints"
        if found == kind:
            kept.append(key + b":" + array)
    return b'{"tel":{' + b",".join(kept) + b"}}"


laps = [body for _, body in race_payloads(args.cache)][:: args.step]
if args.only:
    laps = [only(body, args.only) for body in laps]
size = max(map(len, laps))
total = sum(map(len, laps))
clock = time.perf_counter


def caller(name: str):
    if name == "pyo3":
        import tif1_native

        numeric, names = NUMERIC.decode().split("\n"), DICT.decode().split("\n")
        return lambda body, _buffers: tif1_native.decode_telemetry(body, numeric, names)
    return Arm(name).call


calls = {name: caller(name) for name in args.arms}
names = list(calls)
spent: dict[str, list[float]] = {name: [] for name in names}


rng = random.Random(3)


def shuffled() -> list[str]:
    while True:
        order = rng.sample(names, len(names))
        plain = [name.split("#")[0] for name in order]
        if all(a != b for a, b in itertools.pairwise(plain)):
            return order


def one_thread(shared: Buffers) -> dict[str, float]:
    sums = dict.fromkeys(names, 0.0)
    for body in laps:
        body.count(b"\0")
        for name in shuffled():
            start = clock()
            calls[name](body, shared)
            sums[name] += clock() - start
    return sums


def many_threads(name: str, own: list[Buffers]) -> float:
    gate = threading.Barrier(len(own) + 1)

    def work(k: int) -> None:
        gate.wait()
        for body in laps[k :: len(own)]:
            calls[name](body, own[k])

    threads = [threading.Thread(target=work, args=(k,)) for k in range(len(own))]
    for thread in threads:
        thread.start()
    gate.wait()
    start = clock()
    for thread in threads:
        thread.join()
    return clock() - start


buffers = [Buffers(size) for _ in range(args.threads)]
cpu, wall = time.process_time(), clock()
for turn in range(-1, args.rounds):
    if args.threads == 1:
        result = one_thread(buffers[0])
    else:
        result = {name: many_threads(name, buffers) for name in shuffled()}
    if turn >= 0:  # the first round warms up
        for name, seconds in result.items():
            spent[name].append(seconds)
cpu, wall = time.process_time() - cpu, clock() - wall

print(
    f"{len(laps)} laps, {total / 1e6:.1f} MB, {args.rounds} rounds, {args.threads} thread(s), cpu/wall {cpu / wall:.2f}"
)
print(f"{'arm':16}{'best ms':>9}{'median':>9}{'MB/s':>7}{'of rust':>9}{'won':>6}")
for name in names:
    level = [
        n
        for n in names
        if n.startswith("rust") and ("v3" in n) == ("v3" in name) and "#" not in n and n != name
    ]
    base = min(level or [name], key=lambda n: statistics.median(spent[n]))
    mid = statistics.median(spent[name])
    won = sum(a < b for a, b in zip(spent[name], spent[base], strict=True))
    print(
        f"{name:16}{1e3 * min(spent[name]):9.1f}{1e3 * mid:9.1f}{total / mid / 1e6:7.0f}"
        f"{mid / statistics.median(spent[base]):9.3f}{won:4}/{args.rounds} against {base}"
    )
    print("    rounds " + " ".join(f"{1e3 * s:.1f}" for s in spent[name]))
