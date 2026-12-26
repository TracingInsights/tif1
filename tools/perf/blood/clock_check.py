"""Are timings around a Blood library believable? Three clocks, and numpy as the reference.

    python tools/perf/blood/clock_check.py libhello.so

Times the library call alone, the same work in numpy and a plain copy, on three clocks, before and
after the library is loaded. The work per call is printed as GB/s: far above memory speed means
that the clock or the harness is wrong.
"""

import ctypes
import sys
import time

import numpy as np

rng = np.random.default_rng(1)
a, b = rng.random(200_000), rng.random(200_000)
out = np.empty_like(a)
P = ctypes.POINTER(ctypes.c_double)
CLOCKS = (time.perf_counter, time.time, time.process_time)


def show(name, call, touched, reps=400):
    call()
    start = [clock() for clock in CLOCKS]
    for _ in range(reps):
        call()
    spent = [clock() - begin for clock, begin in zip(CLOCKS, start, strict=True)]
    rate = touched * reps / spent[0] / 1e9
    print(
        f"{name:22}" + " ".join(f"{1e6 * s / reps:8.1f} us" for s in spent) + f"  {rate:.0f} GB/s"
    )


def reference(when):
    show(f"numpy copy {when}", lambda: np.copyto(out, a), 16 * len(a))
    show(f"numpy a*b {when}", lambda: np.multiply(a, b, out=out), 24 * len(a))
    show(f"tobytes {when}", lambda: a.tobytes(), 16 * len(a))


reference("before")
lib = ctypes.CDLL(sys.argv[1])
fn = lib.hello_muladd
fn.argtypes = [P, ctypes.c_size_t, P, ctypes.c_size_t, ctypes.c_double, P, ctypes.c_size_t]
args = [(x.ctypes.data_as(P), len(x)) for x in (a, b, out)]
reference("loaded")


def call():
    fn(*args[0], *args[1], 0.1, *args[2])


show("blood a*b+c", call, 24 * len(a))
out[:] = 0
call()
print("written:", out.tobytes() == (a * b + 0.1).tobytes())
print("threads of the process:", len(__import__("os").listdir("/proc/self/task")))
