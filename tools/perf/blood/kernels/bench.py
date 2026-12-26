"""The `tel.v3` prediction kernels in Blood and in Rust: equal bits, bad inputs, time.

    PY=$R/venv5/bin/python; B=tools/perf/blood/kernels/bench.py       # on the sandbox, in the tree's root
    $PY $B encode                       # once: tel.v3 files of the race from the warm cache, $C/out/files
    $PY $B bits  rust rust-v3 blood blood-v3      # every recorded call of every driver
    $PY $B fuzz  rust rust-v3 blood blood-v3      # truncated, empty, damaged and odd inputs
    $PY $B leaks blood-v3 rust-v3                 # memory after calls, threads and traps
    $PY $B time  rust rust-v3 rust-v3-again blood blood-v3 [--rounds 8] [--drivers 4] [--threads 4]
    $PY $B passes rust-v3 rust-v3-again blood-v3 blood-v3-again

An arm is `$C/out/<arm>.so` (`build.sh`). `rust-v3:m` takes the functions `m_*` of the library where it has them
(`kernels.blood` written back in Rust), `rust-v3:t` and `blood-v3:t` the tuned ones, `t_*`. The inputs are real: the arguments that tif1's column-by-column
decoder passes to `tif1_native.tel_*` while it decodes every file of the 2025 Bahrain race, recorded in
memory at each start. The reference of `bits` is what tif1_native itself answered. An in-place kernel gets
a new copy of its column, with the rows that it must write poisoned.

`time` runs all arms on each call before it goes to the next call, in a random order, on the same buffers. It keeps the best of `--reps` per call and round and sums over the calls, so a total is the time
of all calls of the drivers. `passes` lets each arm go over all calls alone, which is what a decoder does.
`--threads 4` measures the wall time of four threads that share the calls.

Pitfalls: `ARM-again` is the same library once more (A/A); have one for Rust and one for Blood. An order that
only turns gave the same Blood code 5% apart, since each arm always followed the same one. An export returns 1 for success, since a Blood trap returns 0. `points` holds only 0 and 1 (a Rust
`bool` may hold nothing else). The decoder in one call (`tel_decode_file`) shares the date part of the
spline between x, y and z; the recorded path builds it for each channel, so `spline` weighs more here.
"""

import argparse
import ctypes
import os
import pickle
import random
import shutil
import sys
import threading
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np

OUT = Path(os.environ.get("C", ".")) / "out"
FILES = OUT / "files"
KERNELS = ("apply", "interp", "integ", "ahead", "accx", "lateral", "spline")
IN_PLACE = {"apply", "interp", "integ", "ahead"}
F, I, U, B = np.float64, np.int64, np.uint64, np.uint8  # noqa: E741
TYPES = {
    "apply": (F, U),
    "interp": (F, F, I, I, I, U),
    "integ": (F, I, I, F, U),
    "ahead": (F, I, I, F, F, U),
    "accx": (F, F, I),
    "lateral": (F, F, F, F, I),
    "spline": (F, F, B, I, I),
}


class Arm:
    """One shared library."""

    def __init__(self, name: str) -> None:
        self.name = name
        library, _, prefix = name.removesuffix("-again").partition(":")
        # A file of its own for each arm: the same path would be the same code at the same address.
        own = OUT / "arms" / f"{name.replace(':', '_')}-{os.getpid()}.so"
        own.parent.mkdir(exist_ok=True)
        shutil.copy(OUT / f"{library}.so", own)
        self.lib = ctypes.CDLL(str(own))
        own.unlink()
        self.fn = {kernel: getattr(self.lib, f"k_{kernel}") for kernel in (*KERNELS, "nop")}
        if prefix:
            tuned = {k: getattr(self.lib, f"{prefix}_{k}", None) for k in KERNELS}
            if not any(tuned.values()):
                raise SystemExit(f"{library}.so has no {prefix}_* function")
            self.fn |= {k: fn for k, fn in tuned.items() if fn}
        self.trap = getattr(self.lib, "blood_last_trap_code", None)

    def run(self, kernel: str, arrays: list) -> tuple[int, int]:
        """The return code and the trap code of one call."""
        code = self.fn[kernel](*pointers(arrays))
        return code, self.trap() if self.trap else 0


def pointers(arrays: list) -> list:
    flat: list = []
    for array in arrays:
        flat += [ctypes.c_void_p(array.ctypes.data), ctypes.c_size_t(len(array))]
    return flat


# -- real inputs --------------------------------------------------------------------------------------


def encode_one(job: tuple[str, str]) -> str:
    import paros_p5_encode as enc

    from tif1.core_utils import columnar_telemetry as ct

    cache, driver = job
    laps = enc._decoded(enc._driver_laps(cache, "Race", driver))
    files = ct.encode_driver_files(laps)
    target = FILES / f"{driver}.pkl"
    target.with_suffix(".tmp").write_bytes(pickle.dumps((len(laps), files)))
    target.with_suffix(".tmp").rename(target)
    return f"{driver}: {len(laps)} laps, {len(files)} files, {sum(map(len, files.values()))} bytes"


def encode(procs: int, count: int) -> None:
    import paros_p5_encode as enc

    FILES.mkdir(parents=True, exist_ok=True)
    cache = os.environ["TIF1_CACHE_DIR"]
    drivers = [d for d in enc._drivers(cache, "Race") if not (FILES / f"{d}.pkl").exists()][
        : count or None
    ]
    with ProcessPoolExecutor(procs) as pool:
        for line in pool.map(encode_one, [(cache, d) for d in drivers]):
            print(line, flush=True)
    print(len(list(FILES.glob("*.pkl"))), "drivers encoded")


def record(driver: str) -> list[tuple[str, list, np.ndarray]]:
    """`(kernel, arguments before the call, answer of tif1_native)` of every call for the driver."""
    from tif1.core_utils import columnar_telemetry as ct
    from tif1.core_utils import json_utils

    calls: list = []
    saved = {n: getattr(json_utils, n) for n in dir(json_utils) if n.startswith("NATIVE_TEL_")}

    def wrap(kernel: str):
        real = saved[f"NATIVE_TEL_{kernel.upper()}"]

        def call(*args):
            before = [np.array(a, dtype=t) for a, t in zip(args, TYPES[kernel], strict=True)]
            result = real(*args)
            answer = np.array(args[0] if kernel in IN_PLACE else result, dtype=F)
            calls.append((kernel, before, answer))
            return result

        return call

    _, files = pickle.loads((FILES / f"{driver}.pkl").read_bytes())
    try:
        json_utils.NATIVE_TEL_DECODE_FILE = None
        for kernel in KERNELS:
            setattr(json_utils, f"NATIVE_TEL_{kernel.upper()}", wrap(kernel))
        for name in sorted(files):
            ct.decode_driver_file(files[name])
    finally:
        for name, value in saved.items():
            setattr(json_utils, name, value)
    return calls


def drivers_encoded() -> list[str]:
    return sorted(p.stem for p in FILES.glob("*.pkl"))


# -- equal bits ---------------------------------------------------------------------------------------


def prepared(kernel: str, args: list, size: int, poison: bool) -> tuple[list, np.ndarray]:
    """The arrays of a call and the array that receives its answer."""
    if kernel not in IN_PLACE:
        out = np.full(size, -7.25)
        return [*args, out], out
    out = args[0].copy()
    if poison and kernel != "apply":
        out[args[1 + (kernel == "interp")]] = -7.25
    return [out, *args[1:]], out


def bits(arms: list[Arm]) -> int:
    total = {k: [0, 0] for k in KERNELS}
    wrong = {arm.name: 0 for arm in arms}
    for driver in drivers_encoded():
        for kernel, args, answer in record(driver):
            total[kernel][0] += 1
            total[kernel][1] += (
                len(answer) if kernel in ("accx", "lateral", "spline") else len(args[-1])
            )
            for arm in arms:
                arrays, out = prepared(kernel, args, len(answer), poison=True)
                code, trap = arm.run(kernel, arrays)
                if code != 1 or trap or out.tobytes() != answer.tobytes():
                    wrong[arm.name] += 1
                    if wrong[arm.name] <= 5:
                        bad = np.flatnonzero(out.view(I) != answer.view(I))
                        print(
                            f"{arm.name} {driver} {kernel}: code {code} trap {trap}, {len(bad)} wrong {bad[:5]}"
                        )
    print("calls and values per kernel:", {k: tuple(v) for k, v in total.items()})
    print("calls that differ from tif1_native:", wrong)
    return sum(wrong.values())


# -- bad inputs ---------------------------------------------------------------------------------------

ODD = np.array(
    [0.0, -0.0, 1.0, -1.0, np.nan, np.inf, -np.inf, 5e-324, 1e308, -1e308, 1e-300, np.pi, -np.pi]
)


def odd_case(rng: np.random.Generator) -> tuple[str, list, int]:
    """One small input: mostly well formed, often damaged."""
    kernel = KERNELS[rng.integers(len(KERNELS))]
    sizes = rng.choice([0, 1, 2, 3, 4, 5, 9, 17, 40], size=rng.integers(0, 5)).astype(I)
    n = int(sizes.sum())

    def column(kind: str = "smooth") -> np.ndarray:
        if kind == "dates":
            made = np.cumsum(rng.integers(1, 9, n)).astype(F)
        else:
            made = np.cumsum(rng.normal(size=n)) * 10.0 ** rng.integers(-3, 4)
        style = rng.integers(6)
        if n and style == 0:
            at = rng.integers(0, n, rng.integers(1, 4))
            made[at] = rng.choice(ODD, len(at))
        elif n and style == 1:
            at = rng.integers(0, n)
            bits_ = made.view(U)
            bits_[at] ^= U(1) << U(rng.integers(64))
        elif n and style == 2 and rng.random() < 0.3:
            made[:] = rng.choice(ODD, n)
        return made

    count = int(rng.integers(0, 2 * n + 1)) if n else int(rng.integers(0, 2))

    def index() -> np.ndarray:
        made = rng.integers(0, max(n, 1), count).astype(I)
        if count and rng.random() < 0.1:
            made[rng.integers(count)] = rng.choice(
                [-1, n, n + 1, np.iinfo(I).min, np.iinfo(I).max, 2**32]
            )
        return made

    def distances(size: int) -> np.ndarray:
        small = rng.integers(0, 6, size).astype(U) * (rng.random(size) < 0.5)
        if size and rng.random() < 0.3:
            small[rng.integers(size)] = rng.choice(
                np.array([1, 2**63, 2**64 - 1, 2**63 - 1, 2**62], dtype=U)
            )
        return small.astype(U)

    laps = sizes.copy()
    if len(laps) and rng.random() < 0.15:
        laps[rng.integers(len(laps))] += rng.choice([-1, 1, -100, 2**40, 2**62])
    if kernel == "apply":
        args = [column(), distances(n)]
    elif kernel == "interp":
        args = [column(), column("dates"), index(), index(), index(), distances(count)]
    elif kernel == "integ":
        args = [column(), index(), index(), rng.normal(size=count), distances(count)]
    elif kernel == "ahead":
        args = [column(), index(), index(), rng.normal(size=count), column(), distances(count)]
    elif kernel == "accx":
        args = [column(), column("dates"), laps]
    elif kernel == "lateral":
        args = [column(), column(), column(), column(), laps]
    else:
        flags = rng.random(n) < rng.choice([0.0, 0.1, 0.5, 0.9, 1.0])
        targets = np.flatnonzero(rng.random(n) < 0.6).astype(I)
        if len(targets) and rng.random() < 0.15:
            targets[rng.integers(len(targets))] = rng.choice([-1, 0, n, n + 5, 2**62])
        dates = column("dates")
        if n > 2 and rng.random() < 0.1:
            dates[rng.integers(1, n)] = dates[0]
        args = [dates, column(), flags.astype(B), targets, laps]
    if rng.random() < 0.08:  # truncated
        at = rng.integers(len(args))
        args[at] = args[at][: rng.integers(0, len(args[at]) + 1)].copy()
    size = 0 if kernel in IN_PLACE else len(args[3] if kernel == "spline" else args[0])
    return kernel, args, size


def fuzz(arms: list[Arm], cases: int, seed: int) -> int:
    rng = np.random.default_rng(seed)
    wrong, codes = 0, {}
    first = arms[0]
    for case in range(cases):
        kernel, args, size = odd_case(rng)
        want = None
        for arm in arms:
            arrays, out = prepared(kernel, args, size, poison=False)
            code, trap = arm.run(kernel, arrays)
            if code == 0 and arm.trap:
                code = -99  # a trap in Blood is a panic in Rust
            elif trap:
                code = -1000 - trap
            got = (code, out.tobytes())
            if arm is first:
                want = got
                codes[code] = codes.get(code, 0) + 1
            elif got != want:
                wrong += 1
                if wrong <= 10:
                    print(
                        f"case {case} {kernel}: {arm.name} {code} trap {trap}, {first.name} {want[0]}, bytes equal {got[1] == want[1]}"
                    )
    print(
        f"{cases} inputs, answers of {first.name} {dict(sorted(codes.items()))}, differences {wrong}"
    )
    return wrong


# -- time ---------------------------------------------------------------------------------------------


def clock_floor(arm: Arm) -> None:
    """Is the clock right? A chain of additions cannot go below about 3 cycles per row."""
    n = 1_000_000
    values, rows = np.zeros(n + 1), np.arange(1, n + 1)
    arrays = [values, rows, rows - 1, np.full(n, 1e-3), np.zeros(n, U)]
    args = pointers(arrays)
    spent = []
    for clock in (time.perf_counter, time.process_time):
        begin = clock()
        for _ in range(10):
            arm.fn["integ"](*args)
        spent.append((clock() - begin) / 10 / n * 1e9)
    copy = np.empty(n + 1)
    begin = time.perf_counter()
    for _ in range(50):
        np.copyto(copy, values)
    rate = 50 * 16 * n / (time.perf_counter() - begin) / 1e9
    print(
        f"clock: integ chain {spent[0]:.2f} ns per row (process time {spent[1]:.2f}), copy of 8 MB {rate:.0f} GB/s"
    )


def load_calls(count: int) -> list:
    drivers = drivers_encoded()
    picked = drivers[:: max(1, len(drivers) // count)][:count] if count else drivers
    calls = []
    for driver in picked:
        for kernel, args, answer in record(driver):
            arrays, out = prepared(kernel, args, len(answer), poison=False)
            calls.append(
                (kernel, arrays, args[0] if kernel in IN_PLACE else None, out, pointers(arrays))
            )
    size = sum(sum(a.nbytes for a in c[1]) for c in calls)
    print(f"{len(picked)} drivers, {len(calls)} calls, {size / 1e6:.0f} MB of arrays")
    return calls


def table(names: list[str], seconds: dict, rounds: int) -> None:
    """`seconds[name][kernel]` is a list with one total per round."""
    level = {n: "-v3" in n for n in names}
    rust = [n for n in names if n.startswith("rust") and not n.endswith("-again")]
    for row in ("total", *KERNELS):
        got = {
            n: np.array([sum(seconds[n][k][r] for k in KERNELS) for r in range(rounds)])
            if row == "total"
            else np.array(seconds[n][row])
            for n in names
        }
        line = []
        for n in names:
            best_rust = min(
                (m for m in rust if level[m] == level[n]), key=lambda m: np.median(got[m])
            )
            won = int((got[n] < got[best_rust]).sum())
            share = np.median(got[n]) / np.median(got[best_rust])
            line.append(
                f"{n} {1e3 * got[n].min():.3f}/{1e3 * np.median(got[n]):.3f} ms {100 * share:.1f}% {won}/{rounds}"
            )
        print(f"{row:8} " + " | ".join(line))


def timing(arms: list[Arm], rounds: int, reps: int, count: int) -> None:
    clock_floor(arms[0])
    calls = load_calls(count)
    seconds = {a.name: {k: [0.0] * rounds for k in KERNELS} for a in arms}
    clock = time.perf_counter_ns
    order = random.Random(1)
    begun = time.perf_counter()
    for arm in arms:
        x = pointers([np.zeros(4)])
        t0 = clock()
        for _ in range(20000):
            arm.fn["nop"](*x)
        print(f"empty call {arm.name}: {(clock() - t0) / 20000:.0f} ns")
    for r in range(rounds):
        for kernel, _, before, out, args in calls:
            best = [1 << 62] * len(arms)
            for _ in range(reps):
                for which in order.sample(range(len(arms)), len(arms)):
                    fn = arms[which].fn[kernel]
                    if before is not None:
                        np.copyto(out, before)
                    t0 = clock()
                    fn(*args)
                    spent = clock() - t0
                    best[which] = min(best[which], spent)
            for arm, spent in zip(arms, best, strict=True):
                seconds[arm.name][kernel][r] += spent / 1e9
    print(
        f"{rounds} rounds of best of {reps}: best/median ms of a round, share of the best Rust arm of the same CPU level, rounds won"
    )
    table([a.name for a in arms], seconds, rounds)
    print(f"timed for {time.perf_counter() - begun:.0f} s")


def passes(arms: list[Arm], rounds: int, count: int) -> None:
    """Each arm runs over all calls alone, as a decoder does; no input comes twice in a row."""
    calls = load_calls(count)
    seconds = {a.name: {k: [0.0] * rounds for k in KERNELS} for a in arms}
    clock = time.perf_counter_ns
    order = random.Random(2)
    for r in range(rounds):
        for arm in order.sample(arms, len(arms)):
            spent = dict.fromkeys(KERNELS, 0)
            for kernel, arrays, before, out, args in calls:
                for array in arrays:
                    array.view(B).max(initial=0)  # into the cache: a decoder has just made it
                if before is not None:
                    np.copyto(out, before)
                fn = arm.fn[kernel]
                t0 = clock()
                fn(*args)
                spent[kernel] += clock() - t0
            for kernel, value in spent.items():
                seconds[arm.name][kernel][r] = value / 1e9
    print(
        f"{rounds} rounds, one pass per arm: best/median ms, share of the best Rust arm of the same CPU level, rounds won"
    )
    table([a.name for a in arms], seconds, rounds)


def threaded(arms: list[Arm], rounds: int, threads: int, count: int) -> None:
    calls = load_calls(count)
    wall: dict = {a.name: [] for a in arms}

    def work(arm: Arm, mine: list, gate: threading.Barrier) -> None:
        gate.wait()
        for kernel, _, before, out, args in mine:
            if before is not None:
                np.copyto(out, before)
            arm.fn[kernel](*args)

    for r in range(rounds):
        for step in range(len(arms)):
            arm = arms[(r + step) % len(arms)]
            gate = threading.Barrier(threads + 1)
            pool = [
                threading.Thread(target=work, args=(arm, calls[t::threads], gate))
                for t in range(threads)
            ]
            [t.start() for t in pool]
            gate.wait()
            t0 = time.perf_counter()
            [t.join() for t in pool]
            wall[arm.name].append(time.perf_counter() - t0)
    base = min((n for n in wall if n.startswith("rust")), key=lambda n: np.median(wall[n]))
    print(
        f"{threads} threads, wall time of all calls (with the resets), best/median ms, share, rounds won"
    )
    for name, got in wall.items():
        won = sum(a < b for a, b in zip(got, wall[base], strict=True))
        print(
            f"{name:14} {1e3 * min(got):.1f}/{1e3 * np.median(got):.1f} "
            f"{100 * np.median(got) / np.median(wall[base]):.1f}% {won}/{rounds}"
        )


def resident() -> float:
    return int(Path("/proc/self/statm").read_text(encoding="utf-8").split()[1]) * 4096 / 1e6


def leaks(arms: list[Arm], threads: int = 400) -> None:
    """Memory after many calls on one thread, after many short threads, and after refused calls and traps."""
    picked = {}
    for kernel, args, answer in record(drivers_encoded()[0]):
        picked.setdefault(kernel, (args, len(answer)))

    def work(arm: Arm) -> None:
        for kernel, (args, size) in picked.items():
            arm.run(kernel, prepared(kernel, args, size, poison=False)[0])

    for arm in arms:
        work(arm)
        start = resident()
        for _ in range(threads):
            work(arm)
        same = resident()
        for _ in range(threads):
            thread = threading.Thread(target=work, args=(arm,))
            thread.start()
            thread.join()
        print(
            f"{arm.name}: {start:.1f} MB, {threads} rounds of calls {same:.1f} MB, {threads} threads {resident():.1f} MB"
        )
        if arm.trap:
            before = resident()
            values = np.zeros(1000)
            null = [ctypes.c_void_p(0), ctypes.c_size_t(5)]
            distances = pointers([np.zeros(1000, U)])
            codes = {arm.fn["apply"](*null, *distances)}
            trap = arm.trap()
            for _ in range(20000):
                codes.add(arm.fn["apply"](*null, *distances))
            same_memory = [*pointers([values]), *pointers([values.view(U)])]
            shared = arm.fn["apply"](*same_memory), arm.trap()
            good = arm.fn["apply"](*pointers([values]), *distances), arm.trap()
            print(
                f"  null slice: code {codes} trap {trap}, 20000 traps {before:.1f} -> {resident():.1f} MB; "
                f"in and out in one buffer {shared}; the next good call {good}"
            )


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("what", choices=("encode", "bits", "fuzz", "time", "passes", "leaks"))
    parser.add_argument("arms", nargs="*")
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--drivers", type=int, default=0, help="0: all")
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--procs", type=int, default=2)
    parser.add_argument("--cases", type=int, default=60000)
    parser.add_argument("--seed", type=int, default=1)
    args = parser.parse_args()
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    if args.what == "encode":
        encode(args.procs, args.drivers)
        return 0
    arms = [Arm(name) for name in args.arms]
    if args.what == "bits":
        return min(bits(arms), 1)
    if args.what == "fuzz":
        return min(fuzz(arms, args.cases, args.seed), 1)
    if args.what == "leaks":
        leaks(arms)
    elif args.what == "passes":
        passes(arms, args.rounds, args.drivers)
    elif args.threads > 1:
        threaded(arms, args.rounds, args.threads, args.drivers)
    else:
        timing(arms, args.rounds, args.reps, args.drivers)
    return 0


if __name__ == "__main__":
    sys.exit(main())
