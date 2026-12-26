"""Blood against Rust for the byte work of the `tel.v3` decoder, and for zstd.

    python bench.py check rows kernels zstd bad [--race DIR] [--libs DIR] [--rounds N] [--threads 4]

- `check`: every arm on every buffer of the race against the numpy decoder, and every zstd frame.
- `rows`: ms for the race, a `Vec` per step as `telfile.rs` does it; `kernels`: loop by loop, no `Vec`.
- `zstd`: ms and MB/s for the race, one call per file; `batch`: one call for all files (state reused).
- `bad`: broken plans and frames, each arm in a process of its own; decision and bytes compared.

Arms are the libraries of `build.sh` in `--libs`. Every arm gets the same buffers through `ctypes`. The arms
take turns file by file, the first one rotates; a round keeps the best of three calls per file.
"""

import argparse
import ctypes
import os
import pickle
import random
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
V, N = ctypes.c_void_p, ctypes.c_size_t


def ref(array):
    return array.ctypes.data, array.size


class Lib:
    def __init__(self, path):
        self.lib = ctypes.CDLL(str(path))
        self.trap = getattr(self.lib, "blood_last_trap_code", lambda: 0)
        self.runs, self.zstds = {}, {}
        for kind, names in (
            ("runs", ("run", "run_real", "run_once", "run_fill")),
            ("zstds", ("zstd", "zstd_fork", "zstd_port")),
        ):
            for name in names:
                fn = getattr(self.lib, f"planes_{name}", None)
                if fn is not None:
                    fn.argtypes, fn.restype = [V, N] * 5, ctypes.c_int64
                    getattr(self, kind)[name] = fn
        self.kernels = self.lib.planes_kernels
        self.kernels.argtypes, self.kernels.restype = [V, N] * 7, ctypes.c_int64

    def rows(self, f, out, plan=None, body=None, run="run"):
        fn = self.runs[run]
        plan = f.plan if plan is None else plan
        body = f.body if body is None else body
        return fn(*ref(body), *ref(plan), *ref(f.masks), *ref(f.vals), *ref(out))

    def frames(self, frames, sizes, copy=True):
        """Decodes the frames in one call: the sizes (or -1) and the output with its starts."""
        data = np.frombuffer(b"".join(frames), np.uint8)
        ends = np.cumsum([len(f) for f in frames], dtype=np.int64)
        starts = np.concatenate([[0], np.cumsum(sizes, dtype=np.int64)])
        out = np.zeros(int(starts[-1]) if copy else 0, np.uint8)
        got = np.zeros(len(frames), np.int64)
        return (*ref(data), *ref(ends), *ref(starts), *ref(out), *ref(got)), (
            data,
            ends,
            starts,
            out,
            got,
        )


def libraries(folder, wanted=None):
    found = {}
    for path in sorted(Path(folder).glob("lib*.so")):
        name = path.stem.removeprefix("lib").replace("-generic", "").replace("-x86-64-v3", "@")
        if "@" in name:
            name = name.replace("@", "") + "-v3"
        if name.startswith(("rust", "blood")) and (not wanted or name in wanted):
            found[name] = Lib(path)
    return found


def frame_of(f):
    return f.blob[16:]  # after the magic and the size


NOTHING = np.zeros(0, np.uint64)
SLACK = 64  # room past the content: structured-zstd needs 32 bytes of it for its fast copy
ZSTD_NAMES = {"zstd": "", "zstd_fork": "-structured", "zstd_port": "-libzstd-rs"}


def named(arm, suffix):
    """`rust-v3` and `-once` give `rust-once-v3`: the CPU level stays at the end."""
    return arm.replace("-v3", "") + suffix + ("-v3" if "-v3" in arm else "")


def check(files, libs):
    import zstandard

    params = [zstandard.get_frame_parameters(frame_of(f)) for f in files]
    print(
        "frames with a checksum:",
        sum(p.has_checksum for p in params),
        "with a content size:",
        sum(p.content_size == f.raw.size for p, f in zip(params, files, strict=True)),
    )
    for name, lib in libs.items():
        wrong = traps = 0
        for f in files:
            for run in lib.runs:
                out = np.full(f.words, 0xA5A5A5A5A5A5A5A5, np.uint64)
                code = lib.rows(f, out, run=run)
                traps += lib.trap() != 0
                wrong += code <= 0 or out.tobytes() != f.want.tobytes()
                wrong += lib.rows(f, NOTHING, run=run) != code
        bad = {}
        for decoder, fn in lib.zstds.items():
            args, (_, _, starts, out, got) = lib.frames(
                [frame_of(f) for f in files], [f.raw.size + SLACK for f in files]
            )
            fn(*args)
            bad[decoder] = sum(
                got[i] != f.raw.size
                or out[starts[i] : starts[i] + got[i]].tobytes() != f.raw.tobytes()
                for i, f in enumerate(files)
            )
        print(
            f"{name:22} {len(files)} files, {'/'.join(lib.runs)}: wrong {wrong}, traps {traps}; zstd frames wrong {bad}",
            flush=True,
        )


def race(calls, rounds, threads=1, reps=3):
    """`calls[arm]` = one call per file. Rounds of the summed best of `reps`, in ms."""
    arms, count = list(calls), len(next(iter(calls.values())))
    table = {arm: [] for arm in arms}
    clock = time.perf_counter
    for turn in range(rounds):
        total = dict.fromkeys(arms, 0.0)

        def work(mine, sums, turn=turn):
            for i in mine:
                order = [arms[(i + turn + k) % len(arms)] for k in range(len(arms))]
                for arm in order:
                    call, best = calls[arm][i], 1e9
                    for _ in range(reps):
                        start = clock()
                        call()
                        best = min(best, clock() - start)
                    sums[arm] += best

        parts = [dict.fromkeys(arms, 0.0) for _ in range(threads)]
        crew = [
            threading.Thread(target=work, args=(range(t, count, threads), parts[t]))
            for t in range(threads)
        ]
        [t.start() for t in crew]
        [t.join() for t in crew]
        for part in parts:
            for arm in arms:
                total[arm] += part[arm]
        for arm in arms:
            table[arm].append(1000 * total[arm])
    return table


def show(title, table, megabytes=None):
    """Best and median of the rounds; `share` and `won` are against the best Rust arm of the CPU level."""
    print(f"-- {title}")
    for arm, rounds in table.items():
        level = "-v3" if "-v3" in arm else ""
        rival = f"rust{level}"
        text = ""
        if rival in table and arm != rival:
            pairs = [a / b for a, b in zip(rounds, table[rival], strict=True)]
            text = f"  {statistics.median(pairs):.3f} of {rival}, 5% faster in {sum(p <= 0.95 for p in pairs)}/{len(pairs)}"
        rate = f"  {megabytes / min(rounds) * 1000:6.0f} MB/s" if megabytes else ""
        print(
            f"{arm:22} best {min(rounds):8.2f} ms  median {statistics.median(rounds):8.2f} ms{rate}{text}",
            flush=True,
        )


def with_twin(calls):
    """One arm twice: the A/A noise."""
    for arm in ("rust-v3", "rust"):
        if arm in calls:
            return {**calls, f"{arm}-again" if arm == "rust" else "rust-again-v3": calls[arm]}
    return calls


def bind(fn, *args):
    return lambda: fn(*args)


def rows(files, libs, args):
    calls = {
        named(n, run.removeprefix("run").replace("_", "-")): [
            bind(fn, *ref(f.body), *ref(f.plan), *ref(f.masks), *ref(f.vals), 0, 0) for f in files
        ]
        for n, lib in libs.items()
        for run, fn in lib.runs.items()
        if run != "run_real"
    }
    size = sum(f.body.size for f in files) / 1e6
    print(f"{len(files)} files, {sum(len(f.plan) for f in files) // 8} rows, bodies {size:.1f} MB")
    show(
        f"rows, {args.threads} threads (sum of the calls)",
        race(with_twin(calls), args.rounds, args.threads),
        size,
    )
    if args.threads == 1:
        for title, ops in (
            ("buffer + conversion", (1, 2, 3, 4)),
            ("buffer + unpack", (5,)),
            ("split_rows + scatter", (6, 7)),
        ):
            part = {}
            for n, lib in libs.items():
                part[n] = []
                for f in files:
                    f.parts = getattr(f, "parts", {})
                    plan = f.parts.setdefault(
                        ops, f.plan.reshape(-1, 8)[np.isin(f.plan[::8], ops)].ravel()
                    )
                    part[n].append(
                        bind(
                            lib.runs["run"],
                            *ref(f.body),
                            *ref(plan),
                            *ref(f.masks),
                            *ref(f.vals),
                            0,
                            0,
                        )
                    )
            show(title, race(part, 4))


def kernel_plans(f):
    """Plans of ops 20 to 29 for one file, the gathered bits they read and the split rows."""
    from race import WIDTHS

    table, bits, at, plans = f.plan.reshape(-1, 8), [], 0, {}
    for op, dtype, offset, count, order, n, _, _ in table[table[:, 0] <= 5].tolist():
        width = WIDTHS[dtype]
        plane = f.body[offset : offset + count * width].reshape(width, count).astype(np.uint64)
        value = np.zeros(count, np.uint64)
        for b in range(width):
            value |= plane[b] << np.uint64(8 * b)
        bits.append(value)
        where = f"{width} plane{'s' if width > 1 else ''}"
        plans.setdefault(f"gather {where}", []).append([20, dtype, offset, count, 0, 0, 0, 0])
        if width > 1:
            plans.setdefault(f"gather once {where}", []).append(
                [27, dtype, offset, count, 0, 0, 0, 0]
            )
        if order:
            plans.setdefault("gather + undelta", []).append(
                [21, dtype, offset, count, order, 0, 0, 0]
            )
        if op in (1, 2):
            plans.setdefault("to_i64" if op == 1 else "ints_to_f64", []).append(
                [21 + op, dtype, at, count, 0, 0, 0, 0]
            )
        if op == 5:
            plans.setdefault("unpack", []).append([24, dtype, at, count, 0, n, 0, 0])
        at += count
    for op, _, start, _, _, n, _, _ in table[table[:, 0] >= 6].tolist():
        plans.setdefault("split_rows", []).append([25, 0, start, 0, 0, n, 0, 0])
        plans.setdefault("split_rows over bytes", []).append([28, 0, start, 0, 0, n, 0, 0])
        if op == 6:
            plans.setdefault("scatter", []).append([26, 0, start, n, 0, n, 0, 0])
            plans.setdefault("scatter by index", []).append([29, 0, start, n, 0, n, 0, 0])
    return {k: np.array(v, np.int64).ravel() for k, v in plans.items()}, np.concatenate(
        bits
    ) if bits else NOTHING


def kernels(files, libs, args):
    made = [kernel_plans(f) for f in files]
    room = max(max(len(f.masks), f.body.size) for f in files) * 2 + 64
    titles = list(dict.fromkeys(t for plans, _ in made for t in plans))
    out, scratch = np.zeros(room, np.uint64), np.zeros(room, np.int64)
    for title in titles:
        calls, seen = {n: [] for n in libs}, {}
        for i, f in enumerate(files):
            plans, bits = made[i]
            if title not in plans:
                continue
            spare = scratch
            if title.startswith(
                "scatter"
            ):  # the rows that split_rows gives, in the order of the values
                spare = np.zeros(len(f.masks), np.int64)
                for row in plans[title].reshape(-1, 8):
                    mask = f.masks[row[2] : row[2] + row[3]].astype(bool)
                    spare[row[2] : row[2] + row[3]] = np.concatenate(
                        [np.flatnonzero(mask), np.flatnonzero(~mask)]
                    )
            for n, lib in libs.items():
                out[:] = 0
                call = bind(
                    lib.kernels,
                    *ref(f.body),
                    *ref(plans[title]),
                    *ref(bits),
                    *ref(f.masks),
                    *ref(f.vals),
                    *ref(spare),
                    *ref(out),
                )
                if call() <= 0:
                    raise SystemExit(f"{n} {title}: refused")
                if seen.setdefault(i, out.tobytes()) != out.tobytes():
                    raise SystemExit(f"{n} {title}: other output than the first arm")
                calls[n].append(call)
            seen.clear()
            f.keep = (*getattr(f, "keep", ()), spare, bits)
        show(title, race(calls, args.rounds))


def zstd(files, libs, args):
    import zstandard

    frames, sizes = [frame_of(f) for f in files], [f.raw.size for f in files]
    size = sum(sizes) / 1e6
    print(f"{len(files)} frames, {sum(map(len, frames)) / 1e6:.2f} MB to {size:.1f} MB")
    local = threading.local()

    def shipped(frame):  # `_zstd_decompress_mt` of tif1.cache: one decompressor per thread
        d = getattr(local, "d", None)
        if d is None:
            d = local.d = zstandard.ZstdDecompressor()
        return d.decompress(frame)

    calls, keep = {"libzstd (python)": [bind(shipped, frame) for frame in frames]}, []
    for n, lib in libs.items():
        for decoder, fn in lib.zstds.items():
            for copy in (True, False) if n.startswith("blood") else (True,):
                mine = calls[named(n, ZSTD_NAMES[decoder] + ("" if copy else "-nocopy"))] = []
                for frame, length in zip(frames, sizes, strict=True):
                    call, held = lib.frames([frame], [length + SLACK], copy)
                    keep.append(held)
                    mine.append(bind(fn, *call))
    show(
        f"zstd, one call per file, {args.threads} threads",
        race(with_twin(calls), args.rounds, args.threads),
        size,
    )
    if args.threads > 1:
        return
    batch = {
        "libzstd, all kept": [lambda: [shipped(frame) for frame in frames]],
        "libzstd, dropped": [lambda: [len(shipped(frame)) for frame in frames]],
    }
    for n, lib in libs.items():
        for decoder, fn in lib.zstds.items():
            for copy in (True, False) if n.startswith("blood") else (True,):
                call, held = lib.frames(frames, [s + SLACK for s in sizes], copy)
                keep.append(held)
                batch[named(n, ZSTD_NAMES[decoder] + ("" if copy else "-nocopy"))] = [
                    bind(fn, *call)
                ]
    show("zstd, one call for the race, state reused", race(batch, args.rounds, reps=2), size)


# -- bad input ---------------------------------------------------------------------------------------


def bad_cases(files):
    """(plans on a body) and (frames), the same in every process."""
    rng = random.Random(7)
    picked = files[:: max(1, len(files) // 24)]
    plans = []
    for i, f in enumerate(picked):
        table = f.plan.reshape(-1, 8)
        table = table[table[:, 0] <= 5]
        size = f.body.size
        for column, values in (
            (1, (-1, 8, 9, 2**40)),
            (2, (-1, size, size + 1, size - 1, 2**62, -(2**63))),
            (3, (-1, 0, size, size + 1, 2**61, 2**62, 2**63 - 1)),
            (4, (-1, 0, 1, 2, 3, 2**33)),
            (0, (1, 2, 3, 4, 5, 9)),
        ):
            for value in values:
                row = table[rng.randrange(len(table))].copy()
                row[column], row[6] = value, 0
                plans.append((i, row, f.body))
        for cut in (0, 1, 7, size // 2, size - 1):
            for _ in range(3):
                row = table[rng.randrange(len(table))].copy()
                row[6] = 0
                plans.append((i, row, f.body[:cut].copy()))
        flipped = f.body.copy()
        for _ in range(200):
            flipped[rng.randrange(size)] ^= 1 << rng.randrange(8)
        table = table.copy()
        table[:, 6] = 0
        plans += [(i, row, flipped) for row in table]
    return picked, plans


def bad_frames(files):
    """`(label, frame, room, the content before the damage)`."""
    import zstandard

    rng = random.Random(11)
    picked = sorted(files, key=lambda f: len(f.blob))[:: max(1, len(files) // 10)]
    cases = [("empty", b"", 64, b"")]
    for f in picked:
        raw = f.raw.tobytes()
        for kind, frame in (
            ("no checksum", frame_of(f)),
            ("checksum", zstandard.ZstdCompressor(level=19, write_checksum=True).compress(raw)),
        ):
            size, room = len(frame), len(raw)
            cuts = (1, 4, 5, 9, size // 3, size // 2, size - 5, size - 1)
            cases += [(f"{kind}: cut", frame[:cut], room, raw) for cut in cuts]
            for _ in range(40):
                broken = bytearray(frame)
                broken[rng.randrange(size)] ^= 1 << rng.randrange(8)
                cases.append((f"{kind}: one bit", bytes(broken), room, raw))
            for _ in range(12):
                broken = bytearray(frame)
                broken[rng.randrange(min(size, 200))] = rng.randrange(256)
                cases.append((f"{kind}: byte near the start", bytes(broken), room, raw))
            cases.append((f"{kind}: rest behind", frame + b"\0" * 7, room, raw))
            cases.append((f"{kind}: two frames", frame + frame, 2 * room, raw + raw))
            cases.append((f"{kind}: room too small", frame, room - 1, raw))
    cases += [
        ("noise", b"\x28\xb5\x2f\xfd" + rng.randbytes(rng.randrange(1, 400)), 1 << 17, b"")
        for _ in range(300)
    ]
    return cases


def bad_child(files, lib, kind):
    answers = []
    if kind == "plans":
        picked, plans = bad_cases(files)
        for i, row, body in plans:
            room = int(max(row[3], row[5])) if 0 <= row[3] <= files[0].body.size * 8 else 0
            out = np.zeros(room + 8, np.uint64)
            code = lib.rows(picked[i], out, plan=row, body=body)
            answers.append(("ok", out.tobytes()) if code > 0 else ("no", code, lib.trap()))
    else:
        for _, frame, room, _ in bad_frames(files):
            args, (_, _, _, out, got) = lib.frames([frame], [room])
            code, n = lib.zstds[kind](*args), int(got[0])
            # what tif1 does next: the size must be the one in the file head
            answers.append(
                ("ok", out[:n].tobytes())
                if code > 0 and n == room
                else ("no", n if code > 0 else "trap", lib.trap())
            )
    return answers


def bad(files, libs, args):
    import resource

    if args.child:
        name, kind = args.child.split(":")
        resource.setrlimit(resource.RLIMIT_AS, (4 << 30, 4 << 30))
        with open(args.answers, "wb") as out:
            pickle.dump(bad_child(files, libs[name], kind), out)
        return
    import zstandard

    for kind in ("plans", "frames"):
        answers = {}
        for name, how in [
            (n, h)
            for n, lib in libs.items()
            for h in (lib.zstds if kind == "frames" else ["plans"])
        ]:
            path = Path(args.libs) / f"bad-{name}-{how}.pkl"
            path.unlink(missing_ok=True)
            command = [
                sys.executable,
                __file__,
                "bad",
                "--race",
                args.race,
                "--libs",
                args.libs,
                "--child",
                f"{name}:{how}",
                "--answers",
                str(path),
            ]
            try:
                done = subprocess.run(
                    command, timeout=60, check=False, capture_output=True, text=True
                ).returncode
            except subprocess.TimeoutExpired:
                done = "timeout"
            if path.exists() and done == 0:
                answers[named(name, ZSTD_NAMES.get(how, ""))] = pickle.loads(path.read_bytes())
                path.unlink()
            else:
                print(f"{name} {how}: ended with {done}")
        if kind == "frames":
            cases = bad_frames(files)
            answers["libzstd (python)"] = reference = []
            for _, frame, room, _ in cases:
                try:
                    got = zstandard.ZstdDecompressor().decompress(frame, max_output_size=room)
                    reference.append(("ok", got) if len(got) == room else ("no", len(got), 0))
                except (zstandard.ZstdError, MemoryError):  # tif1 catches every exception here
                    reference.append(("no", -1, 0))
            labels = [c[0] for c in cases]
            for name, mine in answers.items():
                taken = [
                    (a[1] != c[3], c[0]) for a, c in zip(mine, cases, strict=True) if a[0] == "ok"
                ]
                broken = [label for changed, label in taken if changed]
                marked = sum(label.startswith("checksum") for label in broken)
                print(
                    f"frames {name:20} takes {len(taken)}, {len(broken)} of them with other content "
                    f"than before the damage, {marked} of these with a checksum"
                )
            base = "libzstd (python)"
        else:
            labels, base = ["plan"] * len(bad_cases(files)[1]), "rust"
        for name, mine in answers.items():
            differ, wrong = {}, 0
            for label, a, b in zip(labels, mine, answers[base], strict=True):
                if a[0] != b[0]:
                    key = f"{label} ({'takes' if a[0] == 'ok' else 'refuses'} what {base} does not)"
                    differ[key] = differ.get(key, 0) + 1
                elif a[0] == "ok" and a[1] != b[1]:
                    wrong += 1
            taken = sum(a[0] == "ok" for a in mine)
            traps = sum(a[0] == "no" and a[2] != 0 for a in mine)
            print(
                f"{kind} {name:20} {len(mine)} cases, {taken} taken, {traps} traps, other bytes {wrong}, other decision {differ or 0}",
                flush=True,
            )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("what", nargs="+", choices=("check", "rows", "kernels", "zstd", "bad"))
    parser.add_argument("--race", default=os.path.expandvars("$C/out/race"))
    parser.add_argument("--libs", default=os.path.expandvars("$C/out"))
    parser.add_argument("--arms", default="")
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--child")
    parser.add_argument("--answers")
    args = parser.parse_args()
    from race import load

    files, encodings = load(args.race, args.limit)
    libs = libraries(args.libs, args.arms.split(",") if args.arms else None)
    for what in args.what:  # one process: the files are decoded once
        start = time.perf_counter()
        if what == "check":
            print("columns by encoding:", encodings)
            check(files, libs)
        else:
            {"rows": rows, "kernels": kernels, "zstd": zstd, "bad": bad}[what](files, libs, args)
        if not args.child:
            print(f"({what}: {time.perf_counter() - start:.0f} s)", flush=True)


if __name__ == "__main__":
    main()
