"""LZ4 frame decode: Rust with liblz4, pure Rust (lz4_flex) and Blood on the rows of the warm cache.

What it does (each word is a mode, several can follow each other):

``check``  every arm on every LZ4 frame of the 40 pandas driver rows (``telemetry_frames_drv``) and of the
           40 polars rows (``telemetry_frames_pl_ipc``, one frame per Arrow buffer), and on the same
           contents compressed again with other block sizes, independent blocks and no content size.
           Compares every byte with python-lz4 and with the installed ``tif1_native``, and looks for
           bytes written past the content.
``fuzz``   damaged frames: cut, flipped, random blocks, a ``dst`` too small or too large. The answer
           (length or kind of refusal) and the bytes must be those of the Rust arm. ``--seconds``.
``time``   the race rows, arms interleaved call by call, reused buffers, one thread, ``--rounds``.
``ipc``    the same for the frames of the polars race rows.
``threads`` 4 Python threads, a quarter of the race rows each.
``fresh``  the race rows into new buffers, with pyarrow's codec (what tif1 runs) beside the arms.
``stats``  what the frames are made of.

How to run (sandbox, tree root, after ``build.sh rust blood``)::

    $R/venv5/bin/python tools/perf/blood/lz4/bench.py check fuzz --cache $R/cache/warm --libs $C/out/lz4

Pitfalls: a trap in Blood returns 0, which is also the length of an empty frame: the trap code is read
after every call. ``rust-again.so`` is a copy of ``rust.so`` (loading one path twice gives one library).
"""

from __future__ import annotations

import argparse
import ctypes
import random
import sqlite3
import statistics
import struct
import threading
import time
from pathlib import Path

import lz4.frame
import numpy as np

SYMBOLS = {
    "rust": "lz4r_frame_into",
    "port": "lz4r_frame_into",
    "flex": "lz4r_frame_into",
    "blood": "lz4b_frame_into",
}
SENTINEL = 0xA5
now = time.perf_counter_ns


class Arm:
    """One library; ``call`` takes addresses and lengths."""

    def __init__(self, name: str, path: Path, symbol: str) -> None:
        self.name = name
        lib = ctypes.CDLL(str(path))
        self.call = getattr(lib, symbol)
        size = ctypes.c_size_t
        self.call.argtypes = [ctypes.c_void_p, size, ctypes.c_void_p, size]
        self.call.restype = ctypes.c_int64
        self.trap = lib.blood_last_trap_code if symbol.startswith("lz4b") else None

    def decode(self, src: np.ndarray, dst: np.ndarray) -> tuple[int, int]:
        """The answer and the trap code."""
        code = self.call(src.ctypes.data, len(src), dst.ctypes.data, len(dst))
        return code, self.trap() if self.trap else 0


def load_arms(folder: Path, names: list[str] | None) -> list[Arm]:
    arms = []
    for path in sorted(folder.glob("*.so")):
        kind = path.stem.split("-")[0].split("_")[0]
        arms.append(Arm(path.stem, path, SYMBOLS[kind]))
        if path.stem in ("blood", "blood-v3"):
            arms.append(Arm(path.stem.replace("blood", "bloodpkg"), path, "lz4b_frame_pkg"))
    if names:
        by_name = {arm.name: arm for arm in arms}
        arms = [by_name[name] for name in names]
    return arms


def ipc_frames(blob: bytes) -> list[tuple[bytes, int]]:
    """``(frame, content length)`` of every compressed buffer of an Arrow IPC file."""
    from tif1 import cache as c

    found = []
    pos = c._IPC_FILE_HEADER_BYTES
    while True:
        marker, size = struct.unpack_from("<Ii", blob, pos)
        if marker != c._IPC_CONTINUATION or size == 0:
            return found
        meta = blob[pos + 8 : pos + 8 + size]
        message = c._fb_target(meta, 0)
        kind = meta[c._fb_field(meta, message, 1)]
        header = c._fb_target(meta, c._fb_field(meta, message, 2))
        length_at = c._fb_field(meta, message, 3)
        length = struct.unpack_from("<q", meta, length_at)[0] if length_at else 0
        start = pos + 8 + size
        if kind in (c._IPC_DICTIONARY, c._IPC_RECORD_BATCH) and length:
            if kind == c._IPC_DICTIONARY:
                header = c._fb_target(meta, c._fb_field(meta, header, 1))
            vector = c._fb_target(meta, c._fb_field(meta, header, 2))
            for entry in range(struct.unpack_from("<I", meta, vector)[0]):
                at, nbytes = struct.unpack_from("<qq", meta, vector + 4 + 16 * entry)
                if nbytes > 8:
                    buffer = blob[start + at : start + at + nbytes]
                    content = struct.unpack_from("<q", buffer, 0)[0]
                    if content >= 0:
                        found.append((buffer[8:], content))
        pos = start + length


def load_frames(cache: str) -> tuple[dict, dict]:
    """The frames per (session, driver): pandas rows (one each) and polars rows (many each)."""
    from tif1.core_utils import frame_narrow

    db = sqlite3.connect(f"file:{cache}/cache.sqlite?mode=ro&immutable=1", uri=True)
    drv, ipc = {}, {}
    for session, driver, blob in db.execute(
        "select session, driver, frame from telemetry_frames_drv"
    ):
        inner = frame_narrow.split_row(blob)[1] if blob[:4] == frame_narrow.NARROW_MAGIC else blob
        inner = bytes(inner)
        drv[session, driver] = [(inner, int.from_bytes(inner[6:14], "little"))]
    for session, driver, blob in db.execute(
        "select session, driver, frame from telemetry_frames_pl_ipc"
    ):
        ipc[session, driver] = ipc_frames(blob)
    return drv, ipc


def blocks(frame: bytes) -> list[tuple[bool, int]]:
    """``(stored, size)`` of every block of a frame without checksums."""
    pos = 6 + (8 if frame[4] & 8 else 0) + 1
    out = []
    while word := struct.unpack_from("<I", frame, pos)[0]:
        size = word & 0x7FFFFFFF
        out.append((bool(word >> 31), size))
        pos += 4 + size
    return out


def sequences(frame: bytes, every: int) -> list[tuple[int, int, int]]:
    """``(literals, match length, offset)`` in every ``every``-th block, when it is compressed."""
    pos = 6 + (8 if frame[4] & 8 else 0) + 1
    out = []
    index = -1
    while word := struct.unpack_from("<I", frame, pos)[0]:
        pos += 4
        end = pos + (word & 0x7FFFFFFF)
        index += 1
        if word >> 31 or index % every:
            pos = end
            continue
        while pos < end:
            token = frame[pos]
            pos += 1
            lit = token >> 4
            if lit == 15:
                while True:
                    lit += frame[pos]
                    pos += 1
                    if frame[pos - 1] != 255:
                        break
            pos += lit
            if pos >= end:
                break
            offset = frame[pos] | frame[pos + 1] << 8
            pos += 2
            match = (token & 15) + 4
            if match == 19:
                while True:
                    match += frame[pos]
                    pos += 1
                    if frame[pos - 1] != 255:
                        break
            out.append((lit, match, offset))
        pos = end
    return out


def stats(drv: dict, ipc: dict) -> None:
    for name, rows in (("drv", drv), ("ipc", ipc)):
        frames = [f for key, row in rows.items() for f in row if key[0] == "Race"]
        packed, content = sum(len(f) for f, _ in frames), sum(n for _, n in frames)
        parts = [b for f, _ in frames for b in blocks(f)]
        stored = sum(size for is_stored, size in parts if is_stored)
        heads = {f[4:6].hex() for f, _ in frames}
        print(
            f"stats {name}: race {len(frames)} frames, headers {heads}, {packed / 1e6:.1f} MB -> "
            f"{content / 1e6:.1f} MB, {len(parts)} blocks, stored {stored / content:.1%} of the output"
        )
        seq = np.array([s for f, _ in frames[::2] for s in sequences(f, 5)])
        lit, match, off = seq.T
        total = lit.sum() + match.sum()
        print(
            f"   {len(seq)} sequences sampled, {total / len(seq):.1f} bytes each; literals: median "
            f"{np.median(lit):.0f}, share >= 15 {np.mean(lit >= 15):.1%}, > 64 {np.mean(lit > 64):.1%}, "
            f"bytes in runs > 64 {lit[lit > 64].sum() / total:.1%}"
        )
        print(
            f"   matches: median {np.median(match):.0f}, share >= 19 {np.mean(match >= 19):.1%}, "
            f"> 273 {np.mean(match > 273):.1%}, bytes in > 273 {match[match > 273].sum() / total:.1%}; "
            f"offset < 8 {np.mean(off < 8):.1%}, 8-15 {np.mean((off > 7) & (off < 16)):.1%}, "
            f"16-31 {np.mean((off > 15) & (off < 32)):.1%}"
        )


def as_array(data: bytes) -> np.ndarray:
    return np.frombuffer(data, dtype=np.uint8)


def check(arms: list[Arm], drv: dict, ipc: dict) -> bool:
    import tif1_native

    good = True
    plans = {
        "drv": [f for row in drv.values() for f in row],
        "ipc": [f for r in ipc.values() for f in r],
    }
    contents = [lz4.frame.decompress(f) for f, _ in plans["drv"]]
    for size in (4, 5, 6, 7):
        for linked in (True, False):
            for sized in (True, False):
                name = f"again 2^{8 + 2 * size} {'linked' if linked else 'indep'}{'' if sized else ' unsized'}"
                keep = contents if size == 4 else contents[::5]
                plans[name] = [
                    (
                        lz4.frame.compress(
                            data, block_size=size, block_linked=linked, store_size=sized
                        ),
                        len(data),
                    )
                    for data in keep
                ]
    for name, frames in plans.items():
        wrong = {arm.name: 0 for arm in arms}
        total = 0
        for frame, size in frames:
            want = as_array(lz4.frame.decompress(frame))
            assert len(want) == size
            wheel = np.zeros(size, np.uint8)
            tif1_native.lz4_frame_decompress_into(frame, wheel)
            assert np.array_equal(wheel, want)
            src = as_array(frame)
            total += size
            for arm in arms:
                for slack in (0, 4096):
                    dst = np.full(size + slack, SENTINEL, np.uint8)
                    code, trap = arm.decode(src, dst)
                    if (
                        code != size
                        or trap
                        or not np.array_equal(dst[:size], want)
                        or (dst[size:] != SENTINEL).any()
                    ):
                        wrong[arm.name] += 1
        bad = {k: v for k, v in wrong.items() if v}
        good = good and not bad
        print(
            f"check {name}: {len(frames)} frames, {total / 1e6:.0f} MB, x2 buffer sizes, "
            f"{len(arms)} arms: {'all equal' if not bad else f'WRONG {bad}'}",
            flush=True,
        )
    return good


def damaged(rng: random.Random, pool: list[bytes]) -> tuple[bytes, int]:
    """A frame, damaged or made up, and the size of the buffer to give it."""
    kind = rng.random()
    linked = rng.random() < 0.6
    if kind < 0.45:
        # Made-up blocks: random sequences, near the rules for the end of a block.
        parts, content = [], 0
        if rng.random() < 0.7:
            head = bytes(rng.randrange(256) for _ in range(rng.choice((1, 7, 40, 300))))
            parts.append(struct.pack("<I", len(head) | 1 << 31) + head)
            content += len(head)
        for _ in range(rng.choice((1, 1, 2))):
            block = bytearray()
            for _ in range(rng.choice((0, 1, 1, 2, 5, 30))):
                lit = rng.choice((0, 0, 1, 5, 14, 15, 16, 40, 270, 700))
                match = rng.choice((4, 5, 12, 18, 19, 20, 50, 273, 274, 900))
                offset = rng.choice((0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 64, 300, 5000))
                block.append(min(lit, 15) << 4 | min(match - 4, 15))
                block += run(lit - 15) if lit >= 15 else b""
                block += bytes(rng.randrange(256) for _ in range(lit))
                block += struct.pack("<H", offset)
                block += run(match - 19) if match >= 19 else b""
                content += lit + match
            lit = rng.choice((0, 1, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 80, 300))
            block.append(min(lit, 15) << 4 | rng.choice((0, 0, 0, 3)))
            block += run(lit - 15) if lit >= 15 else b""
            block += bytes(rng.randrange(256) for _ in range(lit))
            content += lit
            parts.append(struct.pack("<I", len(block)) + block)
        sized = rng.random() < 0.5
        flg = 0x40 | (0 if linked else 0x20) | (8 if sized else 0)
        frame = b"\x04\x22\x4d\x18" + bytes((flg, 0x40))
        if sized:
            frame += struct.pack("<Q", max(0, content + rng.choice((0, 0, 0, 0, 1, -1, 7))))
        frame += b"\0" + b"".join(parts) + bytes(4)
        size = max(0, content + rng.choice((0, 0, 0, 0, 1, -1, -4, 5, 12, 64, 1000)))
    else:
        frame = rng.choice(pool)
        size = len(lz4.frame.decompress(frame))
        size = max(0, size + rng.choice((0, 0, 0, 0, 1, -1, -5, 100)))
    if kind > 0.3:
        frame = bytearray(frame)
        for _ in range(rng.choice((1, 1, 1, 2, 4))):
            how = rng.random()
            if how < 0.2:
                frame = frame[: rng.randrange(len(frame) + 1)] or bytearray(b"\x04")
            elif how < 0.9:
                at = (
                    rng.randrange(len(frame))
                    if rng.random() < 0.8
                    else rng.randrange(min(20, len(frame)))
                )
                frame[at] = rng.choice(
                    (0, 255, rng.randrange(256), frame[at] ^ 1 << rng.randrange(8))
                )
            else:
                at = rng.randrange(len(frame))
                frame[at:at] = bytes(rng.randrange(1, 9))
        frame = bytes(frame)
    return frame, size


def run(rest: int) -> bytes:
    """The bytes after a token whose length nibble is 15."""
    return b"\xff" * (rest // 255) + bytes((rest % 255,))


def fuzz(arms: list[Arm], drv: dict, ipc: dict, seconds: float, seed: int) -> bool:
    rng = random.Random(seed)
    base = next(arm for arm in arms if arm.name == "rust")
    others = [arm for arm in arms if arm is not base]
    pool = [f for row in ipc.values() for f, n in row if n < 3000][:400]
    sample = lz4.frame.decompress(next(iter(drv.values()))[0][0])
    for _ in range(300):
        size = rng.choice((0, 1, 5, 12, 13, 20, 64, 100, 200, 500, 2000))
        at = rng.randrange(len(sample) - size)
        pool.append(
            lz4.frame.compress(
                sample[at : at + size],
                store_size=rng.random() < 0.5,
                block_linked=rng.random() < 0.5,
            )
        )
    big = [row[0][0] for row in list(drv.values())[:3]]
    differ: dict[str, list] = {arm.name: [] for arm in others}
    kinds: dict[int, int] = {}
    traps = {arm.name: 0 for arm in others}
    # Accepted frames whose bytes past the content changed (inside ``dst``), and one of them.
    past = {arm.name: 0 for arm in arms}
    example = ""
    count = 0
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        count += 1
        if count % 400 == 0:  # a whole driver row with some damage
            frame = bytearray(rng.choice(big))
            size = int.from_bytes(frame[6:14], "little")
            for _ in range(rng.choice((1, 3))):
                frame[rng.randrange(15, len(frame))] = rng.randrange(256)
            if rng.random() < 0.3:
                del frame[rng.randrange(len(frame)) :]
            frame = bytes(frame)
        else:
            frame, size = damaged(rng, pool)
        src = as_array(frame)
        # Guard bytes on both sides show a write out of bounds.
        want = np.full(size + 128, SENTINEL, np.uint8)
        got = np.empty_like(want)
        code, _ = base.decode(src, want[64 : 64 + size])
        kinds[min(code, 0)] = kinds.get(min(code, 0), 0) + 1
        if code >= 0 and (want[64 + code :] != SENTINEL).any():
            past["rust"] += 1
            if not example or len(frame) * 2 < len(example):
                example = frame.hex()
        for arm in others:
            got[:] = SENTINEL
            answer, trap = arm.decode(src, got[64 : 64 + size])
            traps[arm.name] += bool(trap)
            keep = 64 + max(code, 0)
            same = (
                answer == code
                and not trap
                and np.array_equal(got[:keep], want[:keep])
                and (got[64 + size :] == SENTINEL).all()
            )
            past[arm.name] += same and code >= 0 and bool((got[keep:] != SENTINEL).any())
            if not same:
                differ[arm.name].append((code, answer, trap, size, frame[:80].hex(), len(frame)))
    print(f"fuzz: {count} inputs, Rust's answers (0 = accepted): {dict(sorted(kinds.items()))}")
    print(
        f"   accepted, but bytes past the content changed: rust {past['rust']}, e.g. {example[:400]}"
    )
    for name, cases in differ.items():
        print(f"   {name}: {len(cases)} differ, {traps[name]} traps, {past[name]} past the content")
        seen: dict = {}
        for case in cases:
            seen.setdefault((min(case[0], 0), min(case[1], 0), case[2]), case)
        for case in list(seen.values())[: 4 if name in ("blood", "port") else 0]:
            print(
                f"      rust {case[0]} arm {case[1]} trap {case[2]} dst {case[3]} frame {case[5]}: {case[4]}"
            )
    return not any(cases for name, cases in differ.items() if name in ("blood", "blood-v3"))


def report(name: str, arms: list[Arm], best: list[dict], median: list[dict], content: int) -> None:
    """Table of the rounds: best and median per round, rounds won against the best Rust arm."""
    rust = [
        a.name for a in arms if a.name.split("-")[0] in ("rust", "flex_safe", "flex_unsafe", "port")
    ]
    rust = [n for n in rust if n != "rust-again"]
    top = min(rust, key=lambda n: statistics.median(r[n] for r in best))
    print(f"{name}: {content / 1e6:.1f} MB of output, {len(best)} rounds, best Rust arm: {top}")
    for arm in arms:
        values = [r[arm.name] for r in best]
        mid = statistics.median(values)
        ref = statistics.median(r[top] for r in best)
        won = sum(r[arm.name] < 0.95 * r[top] for r in best)
        faster = sum(r[arm.name] < r[top] for r in best)
        print(
            f"   {arm.name:16} best {mid / 1e6:7.2f} ms  median {statistics.median(r[arm.name] for r in median) / 1e6:7.2f} ms"
            f"  {content / mid:5.2f} GB/s  {mid / ref:6.1%} of {top}  faster {faster}/{len(best)}, by 5% {won}/{len(best)}"
        )


def timed(name: str, arms: list[Arm], rows: list, rounds: int, reps: int) -> None:
    """``rows``: lists of frames; one timed unit is a row."""
    jobs = []
    for row in rows:
        room = np.zeros(max(n for _, n in row), np.uint8)
        calls = [(as_array(f), n) for f, n in row]
        jobs.append(([(s.ctypes.data, len(s), room.ctypes.data, n) for s, n in calls], calls, room))
    content = sum(n for row in rows for _, n in row)
    best, median = [], []
    for turn in range(rounds):
        spent = {arm.name: [[] for _ in jobs] for arm in arms}
        for index, (calls, _, _) in enumerate(jobs):
            for rep in range(reps):
                shift = (turn + rep + index) % len(arms)
                for arm in arms[shift:] + arms[:shift]:
                    call = arm.call
                    start = now()
                    for args in calls:
                        call(*args)
                    spent[arm.name][index].append(now() - start)
        best.append({n: sum(min(t) for t in v) for n, v in spent.items()})
        median.append({n: sum(statistics.median(t) for t in v) for n, v in spent.items()})
    report(name, arms, best, median, content)


def threads(arms: list[Arm], rows: list, rounds: int, workers: int = 4) -> None:
    jobs = [(as_array(row[0][0]), np.zeros(row[0][1], np.uint8)) for row in rows]
    content = sum(len(d) for _, d in jobs)
    best = []
    for turn in range(rounds):
        spent: dict[str, list[int]] = {arm.name: [] for arm in arms}
        for rep in range(4):
            shift = (turn + rep) % len(arms)
            for arm in arms[shift:] + arms[:shift]:
                gate = threading.Barrier(workers + 1)

                def work(part: list, arm: Arm = arm, gate: threading.Barrier = gate) -> None:
                    gate.wait()
                    for src, dst in part:
                        arm.call(src.ctypes.data, len(src), dst.ctypes.data, len(dst))

                pool = [
                    threading.Thread(target=work, args=(jobs[i::workers],)) for i in range(workers)
                ]
                [t.start() for t in pool]
                gate.wait()
                start = now()
                [t.join() for t in pool]
                spent[arm.name].append(now() - start)
        best.append({n: min(v) for n, v in spent.items()})
    report(f"threads x{workers} (wall)", arms, best, best, content)


def fresh(arms: list[Arm], rows: list, rounds: int) -> None:
    """New output buffers, as a load has them; pyarrow's codec on its system pool is what tif1 runs."""
    import pyarrow as pa

    codec, pool = pa.Codec("lz4"), pa.system_memory_pool()
    frames = [(row[0][0], as_array(row[0][0]), row[0][1]) for row in rows]
    names = ["pyarrow", *(arm.name for arm in arms)]
    by_name = {arm.name: arm for arm in arms}
    best: dict[str, list[int]] = {name: [] for name in names}
    for turn in range(rounds * 3):
        shift = turn % len(names)
        for name in names[shift:] + names[:shift]:
            total = 0
            for raw, src, size in frames:
                start = now()
                if name == "pyarrow":
                    out = codec.decompress(raw, decompressed_size=size, memory_pool=pool)
                else:
                    out = pa.allocate_buffer(size, memory_pool=pool)
                    by_name[name].call(src.ctypes.data, len(src), out.address, size)
                total += now() - start
                del out
            best[name].append(total)
    print(f"fresh buffers: the {len(frames)} race rows one after the other, {rounds * 3} passes")
    for name, values in best.items():
        print(
            f"   {name:16} best {min(values) / 1e6:7.2f} ms  median {statistics.median(values) / 1e6:7.2f} ms"
        )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("modes", nargs="+")
    parser.add_argument("--cache", required=True)
    parser.add_argument("--libs", type=Path, required=True)
    parser.add_argument("--arms", type=lambda s: s.split(","))
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--seconds", type=float, default=40)
    parser.add_argument("--seed", type=int, default=1)
    args = parser.parse_args()
    arms = load_arms(args.libs, args.arms)
    drv, ipc = load_frames(args.cache)
    race = [row for key, row in drv.items() if key[0] == "Race"]
    good = True
    for mode in args.modes:
        if mode == "stats":
            stats(drv, ipc)
        elif mode == "check":
            good = check(arms, drv, ipc) and good
        elif mode == "fuzz":
            good = fuzz(arms, drv, ipc, args.seconds, args.seed) and good
        elif mode == "time":
            timed("race rows (pandas tier)", arms, race, args.rounds, args.reps)
        elif mode == "ipc":
            rows = [row for key, row in ipc.items() if key[0] == "Race"]
            timed("race rows (polars tier)", arms, rows, args.rounds, args.reps)
        elif mode == "threads":
            threads(arms, race, args.rounds)
        elif mode == "fresh":
            fresh(arms, race, args.rounds)
        else:
            parser.error(f"unknown mode {mode}")
    return 0 if good else 1


if __name__ == "__main__":
    raise SystemExit(main())
