"""The arms of the lap JSON comparison: load them with ctypes, call them, read their output.

An arm is `name=library:symbol`; every symbol has the signature of `lap_shipped` in `rust/src/lib.rs`,
where the output rows are described.
"""

import ctypes
import os
import struct
from pathlib import Path

import numpy as np

from tif1.core_utils.json_utils import _NATIVE_DICT_KEYS, _NATIVE_NUMERIC_KEYS

OUT = Path(os.environ.get("C", ".")) / "out/json"
ARMS = {
    "rust": "rust-x86-64.so:lap_shipped",
    "rust-v3": "rust-x86-64-v3.so:lap_shipped",
    "rust-flat": "rust-x86-64.so:lap_flat",
    "rust-flat-v3": "rust-x86-64-v3.so:lap_flat",
    "rust-simd": "rust-x86-64.so:lap_simd",
    "rust-simd-v3": "rust-x86-64-v3.so:lap_simd",
    "rust-direct": "rust-x86-64.so:lap_direct",
    "rust-direct-v3": "rust-x86-64-v3.so:lap_direct",
    "blood-direct": "blood-direct-generic.so:lap_blood",
    "blood-direct-v3": "blood-direct-v3.so:lap_blood",
    "blood-own": "blood-own-generic.so:lap_blood",
    "blood-own-v3": "blood-own-v3.so:lap_blood",
    "blood": "blood-generic.so:lap_blood",
    "blood-v3": "blood-v3.so:lap_blood",
    "blood-v3-lto": "blood-v3-lto.so:lap_blood",
    "blood-v3-o3": "blood-v3-o3.so:lap_blood",
    "blood-pull": "blood-generic.so:lap_pull",
    "blood-pull-v3": "blood-v3.so:lap_pull",
}
NUMERIC = "\n".join(_NATIVE_NUMERIC_KEYS).encode()
DICT = "\n".join(_NATIVE_DICT_KEYS).encode()
DTYPES = (np.int64, np.float64, np.int32, np.int64, np.uint8, np.int64)


class Buffers:
    """Output buffers for payloads of up to `size` bytes, written once so that no page is new."""

    def __init__(self, size: int) -> None:
        half = size // 2 + 8
        lengths = (half, half, half, size + 16, 2 * size + 64, 2 * size + 64)
        self.arrays = [np.zeros(n, d) for n, d in zip(lengths, DTYPES, strict=True)]
        for array in self.arrays:
            array.fill(1)
        self.args = [x for a in self.arrays for x in (a.ctypes.data, len(a))]


class Arm:
    def __init__(self, name: str) -> None:
        library, symbol = ARMS[name.split("#", maxsplit=1)[0]].split(":")
        self.name = name
        self.lib = ctypes.CDLL(str(OUT / library))
        self.fn = getattr(self.lib, symbol)
        size, pointer = ctypes.c_size_t, ctypes.c_void_p
        self.fn.argtypes = [ctypes.c_char_p, size] * 3 + [pointer, size] * 6
        self.fn.restype = ctypes.c_int64
        self.trap = getattr(self.lib, "blood_last_trap_code", None)

    def call(
        self, body: bytes, buffers: Buffers, numeric: bytes = NUMERIC, names: bytes = DICT
    ) -> int:
        return self.fn(body, len(body), numeric, len(numeric), names, len(names), *buffers.args)

    def last_trap(self) -> int:
        return self.trap() if self.trap else 0


def rows(count: int, buffers: Buffers) -> list[tuple]:
    """The result in document order: kind, key, parent row and the exact content of the value."""
    ints, floats, codes, strs, text, table = buffers.arrays

    def string(i: int) -> bytes | None:
        at, length = int(strs[2 * i]), int(strs[2 * i + 1])
        return None if at < 0 else text[at : at + length].tobytes()

    out = []
    for kind, key_at, key_len, a, b, c, d, parent in table[: 8 * count].reshape(-1, 8).tolist():
        key = None if key_len < 0 else text[key_at : key_at + key_len].tobytes()
        if kind == 1:
            value = ints[a : a + b].tobytes()
        elif kind == 2:
            value = floats[a : a + b].tobytes()
        elif kind == 3:
            value = (codes[a : a + b].tobytes(), [string(i) for i in range(c, c + d)])
        elif kind == 4:
            value = [string(i) for i in range(c, c + d)]
        elif kind == 6:
            value = text[a : a + b].tobytes()
        else:
            value = a
        out.append((kind, key, parent, value))
    return out


def native_rows(tree: dict) -> list[tuple]:
    """The result of `tif1_native.decode_telemetry` (no factory) as `rows` gives it."""
    out: list[tuple] = [(0, None, -1, 0)]

    def walk(items: dict, parent: int) -> None:
        for name, value in items.items():
            key = name.encode()
            if isinstance(value, dict):
                out.append((0, key, parent, 0))
                walk(value, len(out) - 1)
            elif isinstance(value, np.ndarray):
                out.append((1 if value.dtype == np.int64 else 2, key, parent, value.tobytes()))
            elif isinstance(value, tuple):
                out.append((3, key, parent, (value[0].tobytes(), [c.encode() for c in value[1]])))
            elif isinstance(value, list):
                texts = [None if v is None else v.encode() for v in value]
                out.append((4, key, parent, texts) if value else (5, key, parent, 0))
            elif isinstance(value, bool):
                out.append((9, key, parent, int(value)))
            elif isinstance(value, str):
                out.append((6, key, parent, value.encode()))
            elif isinstance(value, float):
                out.append((8, key, parent, struct.unpack("<q", struct.pack("<d", value))[0]))
            else:
                out.append((10, key, parent, 0) if value is None else (7, key, parent, value))

    walk(tree, 0)
    return out
