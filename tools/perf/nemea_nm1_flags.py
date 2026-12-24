"""Can a tif1 row buffer carry the huge-page flag of a freed numpy array? (Nemea NM1)

    PYTHONPATH=<tree>/src python tools/perf/nemea_nm1_flags.py
    NUMPY_MADVISE_HUGEPAGE=0 PYTHONPATH=<tree>/src python tools/perf/nemea_nm1_flags.py

numpy asks for huge pages for its arrays of 4 MB and more. Freed arrays go back to the C library with the flag, and the
next big buffer can get that memory. The first call prints ``hg: True``, the second ``hg: False``: tif1 asks for none.
"""

import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).parents[2] / "tests" / "unit"))
from test_nemea_nm1 import MB, _plain_row

from tif1 import cache

blob = _plain_row(40 * MB)[1]
codec = cache._pa_lz4_codec()
np.ones(31 * MB, dtype=np.uint8)  # freed at once: the C library now keeps blocks of this size
held = [np.ones(20 * MB, dtype=np.uint8) for _ in range(6)]
wall = bytearray(1000)
del held
buffer = cache._decompress_row(("VER", blob), codec)[1]
middle = np.frombuffer(buffer, dtype=np.uint8).ctypes.data + 20 * MB
inside = False
for line in Path("/proc/self/smaps").read_text(encoding="utf-8").splitlines():
    head = line.split(" ", 1)[0]
    if "-" in head and not head.endswith(":"):
        low, high = (int(part, 16) for part in head.split("-"))
        inside = low <= middle < high
    elif inside and line.startswith("VmFlags:"):
        print("hg:", "hg" in line.split())
