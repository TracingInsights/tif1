"""Gate of the Blood trial: call the `hello` shared library from Python.

    python tools/perf/blood/gate.py libhello.so

Checks `a * b + c` bit for bit against numpy (a fused multiply-add would differ), an
out-of-bounds read (it must trap, not crash) and calls from four Python threads.
"""

import ctypes
import sys
import threading
import time

import numpy as np

lib = ctypes.CDLL(sys.argv[1])
P = ctypes.POINTER(ctypes.c_double)
N = ctypes.c_size_t
lib.hello_muladd.argtypes = [P, N, P, N, ctypes.c_double, P, N]
lib.hello_at.argtypes = [P, N, ctypes.c_uint64]
lib.hello_at.restype = ctypes.c_double
trap = getattr(lib, "blood_last_trap_code", None)


def ptr(array):
    return array.ctypes.data_as(P), len(array)


rng = np.random.default_rng(1)
a, b = rng.random(200_000), rng.random(200_000)
want = a * b + 0.1


def work(result, index):
    out = np.empty_like(a)
    same = True
    for _ in range(50):
        lib.hello_muladd(*ptr(a), *ptr(b), 0.1, *ptr(out))
        same = same and out.tobytes() == want.tobytes()
    result[index] = same


for count in (1, 4):
    result = [None] * count
    start = time.perf_counter()
    threads = [threading.Thread(target=work, args=(result, i)) for i in range(count)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    print(f"{count} threads: bits equal {result}, {time.perf_counter() - start:.3f} s")
print("inside", lib.hello_at(*ptr(a), 3) == a[3], "trap", trap and trap())
print("outside", lib.hello_at(*ptr(a), 10**9), "trap", trap and trap())
print("after", lib.hello_at(*ptr(a), 3) == a[3], "trap", trap and trap())
