"""Two builds of `tif1_native` in one process: equal answers on real and broken input, and their times.

Run it before a release of `native/` (sandbox, tree root, tif1 importable)::

    (cd native && cargo build --release -j 3)
    PYTHONPATH=src $R/venv5/bin/python tools/perf/blood/planes/prep.py --cache $R/cache/warm --out $C/out/race
    PYTHONPATH=src $R/venv5/bin/python tools/perf/native_ab.py --new $C/target/release/libtif1_native.so \\
        --cache $R/cache/warm --files $C/out/race check time

`--old` is the installed module by default. `check` compares `decode_telemetry` on every lap JSON of the
2025 Bahrain race, on hand-written channels, number tokens and changed documents, and `tel_decode_file`
on every `tel.v3` file (`prep.py` writes them), also damaged. Both must give the same values bit for
bit, or both a `ValueError`. `time` runs every lap and every file through both, in random order,
`--rounds` times; `old again` is the same build a second time and shows the noise. `--session
Qualifying`, here and for `prep.py` with another `--out`, takes the other cached session.

Pitfalls: keep the new build off `PYTHONPATH`, or it is also the old one (the versions are printed). One thread only. `CARGO_TARGET_DIR` is `$C/target` on the sandbox. A build that crashes ends this process.
"""

from __future__ import annotations

import argparse
import importlib.machinery
import importlib.util
import pickle
import random
import statistics
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent / "blood" / "json"))

NUMERIC = ["speed", "rpm", "DistanceToDriverAhead", "a"]
DICT = ["DriverAhead", "d"]
ELEMENTS = [
    "0",
    "-0",
    "007",
    "7",
    "-3",
    "310",
    "0.0",
    "-0.0",
    "0.1",
    "1.5",
    "-12.25",
    "123456.789",
    "1234567.5",
    "12345678.5",
    "1.",
    ".5",
    "-.5",
    "1e5",
    "1.5E-3",
    "1.5e+3",
    "1.2.3",
    "1-2",
    "-",
    "9007199254740993",
    "9223372036854775807",
    "9223372036854775808",
    "123456789012345678",
    "1234567890123456789",
    "0.1234567890123456789",
    "1.99999999999999999999",
    "0.000000000000000000000000001",
    "0.0000000000000000000000000001",
    "9007199254740993.0",
    "4503599627370496.5",
    "4503599627370497.5",
    "null",
    '"None"',
    '"44"',
    '"\\u004eone"',
    '"a\\"b"',
    '"\\ud83d"',
    '""',
    "true",
    "[1]",
    "{}",
]


def load(path: str | None):
    if path is None:
        import tif1_native

        return tif1_native
    loader = importlib.machinery.ExtensionFileLoader("tif1_native", path)
    spec = importlib.util.spec_from_file_location("tif1_native", path, loader=loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


def plain(value):
    """The answer as something that compares bit for bit (types, dtypes, order of the keys)."""
    if isinstance(value, dict):
        return [(key, plain(item)) for key, item in value.items()]
    if isinstance(value, np.ndarray):
        return value.dtype.str, value.shape, value.tobytes()
    if isinstance(value, list | tuple):
        return type(value).__name__, [plain(item) for item in value]
    if isinstance(value, float):
        return "float", np.float64(value).tobytes()
    return type(value).__name__, value


def answer(call, *args):
    try:
        return plain(call(*args))
    except ValueError:
        return None


class Compare:
    def __init__(self, old, new, name: str):
        self.calls = [getattr(module, name) for module in (old, new)]
        self.taken = self.refused = 0

    def __call__(self, body: bytes, *args) -> None:
        old, new = (answer(call, body, *args) for call in self.calls)
        if old != new:
            raise SystemExit(f"different: {body[:300]!r} old {str(old)[:300]} new {str(new)[:300]}")
        self.taken += old is not None
        self.refused += old is None

    def done(self, what: str) -> None:
        print(f"{what}: {self.taken} equal, {self.refused} refused by both", flush=True)
        self.taken = self.refused = 0


def tokens(rng: random.Random, count: int) -> list[str]:
    out = []
    for i in range(count):
        kind = i % 5
        if kind == 0:
            out.append(repr(rng.uniform(-400, 400)))
        elif kind == 1:
            out.append(
                f"{rng.randrange(10 ** rng.randrange(1, 9))}.{rng.randrange(10**18):018d}"[
                    : rng.randrange(3, 28)
                ]
            )
        elif kind == 2:
            out.append(repr(rng.random() * 10.0 ** rng.randrange(-12, 12)))
        elif kind == 3:  # half way between two doubles, and close to it
            half = rng.randrange(1 << 52, 1 << 53) * 2 + 1
            scale = rng.randrange(30, 54)
            digits = f"{half * 5**scale:0{scale + 1}d}"
            out.append(f"{digits[:-scale]}.{digits[-scale:]}"[: rng.choice((17, 20, 21, 80))])
        else:
            out.append(str(rng.randrange(-(10 ** rng.randrange(1, 21)), 10**9)))
    return out


def check(old, new, laps, files) -> None:
    lap = Compare(old, new, "decode_telemetry")
    for _, body in laps:
        lap(body, NUMERIC, DICT)
    lap.done("laps of the session")
    rng = random.Random(5)
    for name in ("a", "d", "x"):
        for first in ELEMENTS:
            lap(f'{{"{name}":[{first}]}}'.encode(), NUMERIC, DICT)
            for second in ELEMENTS:
                for text in (
                    f"[{first},{second}]",
                    f"[ {first} , {second},1.5 ,\n2]",
                    f"[null,{first},{second}",
                ):
                    lap(f'{{"{name}":{text}}}'.encode(), NUMERIC, DICT)
    lap.done("hand-written channels")
    every = tokens(rng, 200_000)
    for start in range(0, len(every), 100):
        part = every[start : start + 100]
        lap(f'{{"a":[0.5,{",".join(part)}],"b":[{",".join(part)}]}}'.encode(), NUMERIC, DICT)
    lap.done("chunks of 100 number tokens")
    small = (
        b'{"tel":{"time":[0.0,0.04,1.25,12.345678901234567],"rpm":[1,2,null],"DriverAhead":["None","44",null,"44"],'
        b'"k":"a\\u00e9"},"n":-1.5}'
    )
    alphabet = b'0123456789.eE+-,:[]{}"\\ntrufalsNo \n\x00\xff\xc3\xa9'
    for end in range(len(small)):
        lap(small[:end], NUMERIC, DICT)
    for _ in range(100_000):
        body = bytearray(small)
        for _ in range(rng.randrange(1, 4)):
            at, move = rng.randrange(len(body)), rng.randrange(3)
            if move == 0:
                body[at] = rng.choice(alphabet)
            elif move == 1:
                body.insert(at, rng.choice(alphabet))
            else:
                del body[at]
        lap(bytes(body), NUMERIC, DICT)
    lap.done("changed documents")
    file = Compare(old, new, "tel_decode_file")
    for _, body in files:
        file(body, None)
    file.done("tel.v3 files")
    for _, body in rng.sample(files, 12):
        for _ in range(40):
            changed = bytearray(body)
            changed[rng.randrange(len(body))] ^= 1 << rng.randrange(8)
            file(bytes(changed), None)
            file(body[: rng.randrange(len(body))], None)
    file.done("damaged tel.v3 files")


def measure(old, new, laps, files, rounds: int) -> None:
    arms = {"old": old, **new, "old again": old}
    rng = random.Random(1)
    for what, name, items, args in (
        ("lap JSON", "decode_telemetry", laps, (NUMERIC, DICT)),
        ("tel.v3 files", "tel_decode_file", files, (None,)),
    ):
        totals = {arm: [] for arm in arms}
        for _ in range(rounds):
            spent = dict.fromkeys(arms, 0.0)
            for _, body in items:
                order = list(arms)
                rng.shuffle(order)
                for arm in order:
                    call = getattr(arms[arm], name)
                    start = time.perf_counter()
                    result = call(body, *args)
                    spent[arm] += time.perf_counter() - start
                    del result
            for arm, value in spent.items():
                totals[arm].append(1000 * value)
        base = statistics.median(totals["old"])
        for arm, values in totals.items():
            median = statistics.median(values)
            won = sum(v < o for v, o in zip(values, totals["old"], strict=True))
            print(
                f"{what}: {arm:10} median {median:7.1f} ms  best {min(values):7.1f}  {median / base:.3f} of old, faster in {won}/{rounds}"
            )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("modes", nargs="+", choices=("check", "time"))
    parser.add_argument("--old")
    parser.add_argument(
        "--new", required=True, action="append", help="[name=]path, may be repeated"
    )
    parser.add_argument("--cache", required=True)
    parser.add_argument("--files", required=True)
    parser.add_argument("--session", default="Race", help="of the 2025 Bahrain weekend")
    parser.add_argument("--rounds", type=int, default=10)
    args = parser.parse_args()
    from laps import race_payloads

    from tif1.core_utils.columnar_telemetry import _decompress

    old, new = load(args.old), {}
    for spec in args.new:
        name, _, path = spec.rpartition("=")
        new[name or "new"] = load(path)
    for name, module in {"old": old, **new}.items():
        print(name, module.__version__, module.__file__)
    laps = race_payloads(args.cache, args.session)
    files = [
        (name, bytes(_decompress(frame)))
        for part in sorted(Path(args.files).glob("*.pkl"))
        for name, frame in pickle.loads(part.read_bytes()).items()
    ]
    if "check" in args.modes:
        for module in new.values():
            check(old, module, laps, files)
    if "time" in args.modes:
        measure(old, new, laps, files, args.rounds)


if __name__ == "__main__":
    main()
