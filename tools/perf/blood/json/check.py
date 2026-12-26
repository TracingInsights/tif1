"""Do all arms give the same bits, and the same refusals, as the shipped Rust parser?

    $R/venv5/bin/python tools/perf/blood/json/check.py real|cases|numbers|fuzz|limits $R/cache/warm ARM...

`real` decodes every lap of the race with every arm and compares it with `lap_shipped`, and
`lap_shipped` with the installed `tif1_native.decode_telemetry`. `cases` runs hand-written inputs,
`numbers` a corpus of number tokens (also against Python's `float`), `fuzz` truncated and changed
documents. `limits` starts one process per arm: very deep objects, and output buffers that are too
small. Run each part in a process of its own: a panic in a Rust arm ends the process.
"""

import faulthandler
import random
import re
import struct
import subprocess
import sys
from pathlib import Path

import numpy as np
from arms import DICT, NUMERIC, Arm, Buffers, native_rows, rows
from laps import race_payloads

faulthandler.enable()
PART, CACHE, NAMES = sys.argv[1], sys.argv[2], sys.argv[3:]
REFERENCE = Arm("rust")
ARMS = [Arm(name) for name in NAMES]
problems = dict.fromkeys(NAMES, 0)
traps = dict.fromkeys(NAMES, 0)


def result(arm: Arm, body: bytes, buffers: Buffers) -> list[tuple] | None:
    count = arm.call(body, buffers)
    if count == 0:
        traps[arm.name] = traps.get(arm.name, 0) + 1
        print(f"TRAP {arm.last_trap()} in {arm.name}: {body[:120]!r}")
        return None
    return rows(count, buffers) if count > 0 else None


def compare(body: bytes, buffers: Buffers, note: object = "") -> list[tuple] | None:
    want = result(REFERENCE, body, buffers)
    for arm in ARMS:
        got = result(arm, body, buffers)
        if got != want:
            problems[arm.name] += 1
            if problems[arm.name] <= 12:
                kind = "refuses" if got is None else "accepts" if want is None else "differs in"
                print(f"{arm.name} {kind} {note} {body[:100]!r}")
                if got and want:
                    print(
                        "   ",
                        str([p for p in zip(want, got, strict=False) if p[0] != p[1]][:1])[:300],
                    )
    return want


def real() -> None:
    import tif1_native

    laps = race_payloads(CACHE)
    buffers = Buffers(max(len(body) for _, body in laps))
    numeric, names = NUMERIC.decode().split("\n"), DICT.decode().split("\n")
    native = values = 0
    for lap, body in laps:
        want = compare(body, buffers, lap)
        native += want == native_rows(tif1_native.decode_telemetry(body, numeric, names))
        values += sum(len(r[3]) // 8 for r in want or [] if r[0] in (1, 2))
    print(f"{len(laps)} laps, {values:,} numbers; lap_shipped equals tif1_native on {native}")


def cases() -> None:
    arrays = [
        "[]",
        "[",
        "]",
        "[1]",
        "[1,2,3]",
        "[-0,1.5]",
        "[1.5,-0]",
        "[-0]",
        "[-0.0]",
        "[0,1,2.5,3]",
        '[1,"None",3]',
        '["None",1]',
        "[null,1]",
        "[null,1.5]",
        "[1,null]",
        '["None"]',
        "[null]",
        '["None",null]',
        '[null,"None",null]',
        '["1"]',
        '["1",null,"None","1","22","1"]',
        '["None","1"]',
        '[null,"1"]',
        '[null,"None","a","b","a","None",null]',
        '[1,"a"]',
        '[1,null,"a"]',
        '["a",1]',
        '["None","a",1]',
        '["\\u004eone"]',
        '["\\u004eone",1]',
        '["\\u0041","A"]',
        '[null,"\\u0041","A","B"]',
        '["None","\\u00e9\\u20ac","x\\n"]',
        '["None","None","\\u0041b"]',
        '["a\\"b","a\\"b","\\\\","\\/","\\b\\f\\n\\r\\t"]',
        '["\\u+041"]',
        '["\\u-041"]',
        '["\\u004"]',
        '["\\ud83d"]',
        '["\\ud83d\\ude00"]',
        '["\\udfff"]',
        '["\\ud7ff"]',
        '["\\ue000"]',
        '["\\x"]',
        '["\\',
        "[1,]",
        "[,1]",
        "[1",
        "2]",
        "[1,,2]",
        "[1",
        "[1.",
        "]",
        "[1.,2]",
        "[-.5]",
        "[.5]",
        "[1.e5]",
        "[1e5,1E5,1e+5,1e-5]",
        "[1e]",
        "[1e+]",
        "[1-2]",
        "[-+5]",
        "[+5]",
        "[-]",
        "[--1]",
        "[1.2.3]",
        "[e5]",
        "[007]",
        "[0000000000000000000000001]",
        "[-000000000000000000000000012]",
        "[00.5]",
        "[9223372036854775807]",
        "[-9223372036854775808]",
        "[9223372036854775808]",
        "[-9223372036854775809]",
        "[1,9223372036854775808,2]",
        "[9007199254740993,1.5]",
        "[1.5,9007199254740993]",
        "[123456789012345678,1.0]",
        "[999999999999999999,-999999999999999999]",
        "[18446744073709551616]",
        "[true]",
        "[false]",
        "[[1]]",
        "[{}]",
        "[nul]",
        "[nulll]",
        "[NaN]",
        "[Infinity]",
        "[1e400,-1e400]",
        "[1e-400,-1e-400]",
        '["a"',
        '"b"]',
        '[""',
        ",",
        '""]',
        "[1",
        ",",
        "2",
        "]",
        "[1]]",
        '["\\u0000"]',
    ]
    arrays = [a for a in arrays if a]
    extra = [
        b'["a\x01b"]',
        b'["\xff"]',
        b'["\xc3\xa9","\xc3\xa9"]',
        b'["a","\xc3"]',
        b'["None","\xed\xa0\x80"]',
    ]
    extra += [b'["\xff",1]', b"[1\x00]", b"[1 ,\x0b2]"]
    many = [
        ("[" + ",".join(f'"{i % n}"' for i in range(3 * n)) + "]").encode()
        for n in (32, 33, 34, 500)
    ]
    buffers = Buffers(1 << 16)
    count = 0
    for array in (
        [a.encode() for a in arrays]
        + extra
        + many
        + [m.replace(b'"5"', b'"\\u0035"') for m in many]
    ):
        for key in (b"DriverAhead", b"dataKey", NUMERIC.split(b"\n")[0], b"\\u0044riverAhead", b""):
            short = b'{"%s":%s}' % (key, array)
            # The one-pass number parsers want 40 more bytes of source: pad the end.
            for body in (
                short,
                b'{"tel":{"%s":%s,"x":[1,2]},"y":3}' % (key, array),
                short + b" " * 64,
            ):
                compare(body, buffers)
                count += 1
    scalars = rb"""{} [] 1 "a" null {"a":1} {"a":-0} {"a":-0.0} {"a":1.5e3} {"a":true,"b":false,"c":null} {"a":tru}
    {"a":"x\u00e9"} {"a":{}} {"a":{"b":{"c":[1]}}} {"a":1,} {"a"} {"a":} {,} {"a":1}x {"a":1}{} {"a":99999999999999999999}
    {"a":1 {a:1} {"a":[1],"a":[2]} {"\u004eone":1} {"a":nul} {"a":-} { {" {"a {"a\ {"a\u00""".split()
    ws = [
        b"",
        b" ",
        b'  {"a" : [ 1 , 2 ] , "b" : 1 } \n',
        b'{"a":"\xff"}',
        b'{"\xff":1}',
        b'\xef\xbb\xbf{"a":1}',
    ]
    deep = [b'{"a":' * n + b"1" + b"}" * n for n in (2, 50, 1000)]
    for body in scalars + ws + deep:
        compare(body, buffers)
        count += 1
    print(f"{count} hand-written documents")


def tokens() -> list[str]:
    rng = random.Random(7)
    out = [
        "0.0",
        "-0.0",
        "0e5",
        "1e22",
        "1e23",
        "8.5e22",
        "5e-324",
        "2.4703282292062327e-324",
        "2.4703282292062328e-324",
        "4.9e-324",
        "1e-323",
        "2.2250738585072011e-308",
        "2.2250738585072014e-308",
        "1.7976931348623157e308",
        "1.7976931348623158e308",
        "1.7976931348623159e308",
        "1e309",
        "9007199254740993",
        "9007199254740993.0",
        "9007199254740992.5",
        "9007199254740994.5",
        "0.1",
        "0.30000000000000004",
        "1.00000000000000011102230246251565404236316680908203125",
        "1.00000000000000011102230246251565404236316680908203124",
        "1.00000000000000011102230246251565404236316680908203126",
        "7.2057594037927933e16",
        "9223372036854775807",
        "9223372036854775808",
        "18446744073709551615",
        "18446744073709551616",
        "0.000000000000000000000000000000000000000000000000000000000001",
        "1e99999999999999999999",
        "1e-99999999999999999999",
        "0e99999999999999999999",
        "12345678901234567890",
        "0.12345678901234567890",
        "6.631236846766476e-316",
    ]
    out += ["0." + "0" * n + "123456789" * k for n in (0, 5, 330) for k in (1, 3, 100)]
    out += [
        "1" * 800 + ".5",
        "9" * 400 + "e-100",
        "0" * 900 + "1.25",
        "1." + "0" * 800 + "1",
        "4" + "0" * 30,
    ]
    for _ in range(60_000):  # shortest repr of random doubles: any bits, telemetry-like, near ties
        value = struct.unpack("<d", rng.randbytes(8))[0]
        if np.isfinite(value):
            out.append(repr(value))
        out.append(repr(rng.uniform(-6000, 6000)))
        out.append(str(rng.randrange(-(10 ** rng.randrange(1, 21)), 10 ** rng.randrange(1, 21))))
    for _ in range(60_000):  # any number of digits at any place
        digits = "".join(rng.choices("0123456789", k=rng.randrange(1, 30)))
        dot = rng.randrange(len(digits) + 1)
        exp = rng.choice(["", "", f"e{rng.randrange(-330, 320)}", f"E+{rng.randrange(30)}"])
        out.append(
            rng.choice(["", "-"])
            + digits[:dot]
            + ("." if rng.random() < 0.8 else "")
            + digits[dot:]
            + exp
        )
    for _ in range(20_000):  # exact halfway points between two doubles, and one digit beside them
        bits = rng.randrange(1 << 52) | (rng.randrange(1023 - 40, 1023 + 80) << 52)
        low, high = struct.unpack("<2d", struct.pack("<2Q", bits, bits + 1))
        (n1, d1), (n2, d2) = low.as_integer_ratio(), high.as_integer_ratio()
        n, d = n1 * d2 + n2 * d1, 2 * d1 * d2
        shift = d.bit_length() - 1  # d is a power of two: n / 2**k == n * 5**k / 10**k
        text = str(n * 5**shift)
        out += [f"{text}e-{shift}", f"{text}1e-{shift + 1}", f"{int(text) - 1}e-{shift}"]
    return [t for t in out if t[0] not in ".+" and t not in ("-", "")]


def numbers() -> None:
    every = tokens()
    # First the tokens that RFC 8259 and `std.json.Pull` take, so that whole chunks of them compare.
    strict = re.compile(r"-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?").fullmatch
    every.sort(key=lambda t: strict(t) is None or not np.isfinite(float(t)))
    print(
        sum(strict(t) is not None and np.isfinite(float(t)) for t in every),
        "of the tokens are strict and finite",
    )
    chunk = 500
    buffers = Buffers(1 << 20)
    against_python = 0
    for start in range(0, len(every), chunk):
        part = every[start : start + chunk]
        good = []
        for token in part:
            try:
                good.append((token, float(token)))
            except ValueError:
                compare(f'{{"a":[1.5,{token}]}}'.encode(), buffers, "token")
        body = (
            '{"a":[0.5,'
            + ",".join(t for t, _ in good)
            + '],"b":['
            + ",".join(t for t, _ in good)
            + "]}"
        ).encode()
        want = compare(body, buffers)
        if want is None:
            print(
                "refused by the reference:",
                [t for t, _ in good if REFERENCE.call(f'{{"a":[1.5,{t}]}}'.encode(), buffers) < 0][
                    :5
                ],
            )
            continue
        python = np.array([0.5] + [v for _, v in good]).tobytes()
        against_python += len(good) if want[1][3] == python else 0
    print(
        f"{len(every)} number tokens; {against_python} in chunks where the reference equals float()"
    )


def fuzz() -> None:
    rng = random.Random(11)
    laps = race_payloads(CACHE)
    small = b'{"tel":{"time":[0.0,0.04,1.25],"rpm":[1,2,null],"DriverAhead":["None","44",null,"44"],"k":"a\\u00e9"},"n":-1.5}'
    buffers = Buffers(1 << 20)
    counts = [0, 0]

    def feed(body: bytes) -> None:
        counts[compare(body, buffers) is not None] += 1

    for end in range(len(small)):
        feed(small[:end])
    alphabet = b'0123456789.eE+-,:[]{}"\\ntrufalsNo \n\x00\xff\xc3\xa9'
    for _ in range(60_000):
        body = bytearray(small)
        for _ in range(rng.randrange(1, 4)):
            at = rng.randrange(len(body))
            move = rng.randrange(3)
            if move == 0:
                body[at] = rng.choice(alphabet)
            elif move == 1:
                body.insert(at, rng.choice(alphabet))
            else:
                del body[at]
        feed(bytes(body))
    for _, body in rng.sample(laps, 12):
        for _ in range(25):
            feed(body[: rng.randrange(len(body))])
            changed = bytearray(body)
            changed[rng.randrange(len(body))] ^= 1 << rng.randrange(8)
            feed(bytes(changed))
    print(f"fuzz: {counts[0]} refused, {counts[1]} accepted by the reference")


def limits() -> None:
    start = "import sys; from arms import *; import tif1_native; n = int(sys.argv[2]); "
    deep = start + (
        "body = b'{\"a\":' * n + b'1' + b'}' * n; name = sys.argv[1]; "
        "print(len(tif1_native.decode_telemetry(body)) if name == 'pyo3' else Arm(name).call(body, Buffers(len(body))))"
    )
    small = (
        start
        + "a = Arm(sys.argv[1]); print(a.call(b'{\"a\":[1,2,3,4]}', Buffers(-14)), 'trap', a.last_trap())"
    )
    for name in ["pyo3", "rust", *NAMES]:
        shown = []
        for code, count in [*((deep, 10**k) for k in (3, 4, 5, 6)), (small, 0)]:
            if name == "pyo3" and code is small:
                continue
            done = subprocess.run(
                [sys.executable, "-c", code, name, str(count)],
                capture_output=True,
                text=True,
                check=False,
            )
            shown.append(done.stdout.strip() if done.returncode == 0 else f"exit {done.returncode}")
        print(f"{name:16} depth 1e3, 1e4, 1e5, 1e6: {shown[:4]}; small buffers: {shown[4:]}")


source = (Path(__file__).parents[4] / "native/src/lib.rs").read_text(encoding="utf-8")
copied = (Path(__file__).parent / "rust/src/shipped.rs").read_text(encoding="utf-8")
copied = copied.split("// BEGIN COPY\n")[1].split("\n// END COPY")[0]
assert copied in source, "rust/src/shipped.rs is no longer a copy of native/src/lib.rs"
{"real": real, "cases": cases, "numbers": numbers, "fuzz": fuzz, "limits": limits}[PART]()
print("differences:", problems, "traps:", traps)
sys.exit(any(problems.values()))
