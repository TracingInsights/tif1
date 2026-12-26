"""The real inputs: every buffer of every `tel.v3` file of the race, as plans, with the expected output.

`load(folder)` reads the pickles of `prep.py` and returns one `File` per file. A plan is rows of eight
i64, `op, dtype, offset, count, order, n, at, 0`, one per step that `native/src/telfile.rs` does for that
file (its JSON header and its predictions are left out). The expected words come from the tree's numpy
decoder (`_buffer`, `numpy.unpackbits`), not from an arm.

Ops: 1 buffer + to_i64, 2 buffer + ints_to_f64, 3 buffer (f64), 4 buffer (residuals), 5 buffer + unpack,
6 split_rows + two scatters, 7 split_rows.
"""

import json
import pickle
import struct
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np

DTYPES = ["|i1", "|u1", "<i2", "<u2", "<i4", "<u4", "<i8", "<u8", "<f8"]
WIDTHS = [1, 1, 2, 2, 4, 4, 8, 8, 8]


@dataclass
class File:
    name: str
    blob: bytes
    raw: np.ndarray  # the content of the zstd frame
    body: np.ndarray  # its buffers
    plan: list = field(default_factory=list)
    want: list = field(default_factory=list)
    masks: list = field(default_factory=list)
    vals: list = field(default_factory=list)
    used: set = field(default_factory=set)
    words: int = 0
    mask_at: int = 0


def _words(values):
    values = np.ascontiguousarray(values)
    if values.dtype == np.float64:
        return values.view(np.uint64)
    if values.dtype.kind == "i":
        return values.astype(np.int64).view(np.uint64)
    return values.astype(np.uint64)


class _Walk:
    """Follows a header as `decode` does and writes the rows."""

    def __init__(self, file, header, columns, ct):
        self.f, self.ct, self.columns = file, ct, columns
        self.view = memoryview(file.body)
        self.sizes = [lap["arrays"]["time"][1] for lap in header["laps"]]
        self.total = sum(self.sizes)
        self.stored = {}
        self.cars = self.bits(header["anchors"], self.total) if header.get("anchors") else None
        if self.cars is not None:
            self.split(self.cars)
        if header.get("dates"):
            self.buffer(1, header["dates"])
        if header.get("pads"):
            self.buffer(4, header["pads"]["flags"])
            self.buffer(1, header["pads"]["vals"])
        for column in header["columns"]:
            self.column(column)

    def row(self, op, dtype, offset, count, order, n, words):
        self.f.plan.append([op, dtype, offset, count, order, n, self.f.words, 0])
        self.f.want.append(words)
        self.f.words += len(words)

    def buffer(self, op, descriptor):
        values = self.ct._buffer(descriptor, self.view)
        dtype, offset, count, *order = descriptor
        self.f.used.add((offset, count * WIDTHS[DTYPES.index(dtype)]))
        kept = {1: np.int64, 2: np.float64}.get(op)
        words = _words(values.astype(kept) if kept else values)
        self.row(op, DTYPES.index(dtype), offset, count, *(order or [0]), 0, words)
        return values

    def bits(self, descriptor, n):
        values = self.ct._buffer(descriptor, self.view)
        dtype, offset, count, *order = descriptor
        self.f.used.add((offset, count))
        flags = np.unpackbits(values, count=n)
        self.row(5, DTYPES.index(dtype), offset, count, *(order or [0]), n, _words(flags))
        return flags.astype(bool)

    def split(self, mask, on=None, off=None):
        n = len(mask)
        self.f.masks.append(mask.astype(np.uint8))
        if on is None:
            words = _words(np.concatenate([np.flatnonzero(mask), np.flatnonzero(~mask)]))
            vals = np.zeros(n)
        else:
            column = np.empty(n)
            column[mask], column[~mask] = on, off
            vals, words = np.concatenate([on, off]).astype(np.float64), _words(column)
        self.f.vals.append(vals)
        self.row(7 if on is None else 6, 0, self.f.mask_at, 0, 0, n, words)
        self.f.mask_at += n

    def values(self, d):
        enc = d["enc"]
        if enc == "f64":
            self.buffer(3, d["buf"])
        elif enc in ("dec", "int"):
            self.buffer(1, d["buf"])
        elif enc == "split":
            whole = self.bits(d["mask"], d["ints"][2] + d["rest"][2])
            self.split(whole, self.buffer(2, d["ints"]), self.buffer(3, d["rest"]))
        else:
            raise SystemExit(f"encoding {enc}")

    def column(self, d):
        enc = d["enc"]
        if enc in ("lerp", "interp"):
            anchor = d["anchor"]
            if anchor["enc"] == "ahead":
                self.values(anchor["rest"])
                self.buffer(2, anchor["v"])
                self.buffer(4, anchor["res"])
            else:
                self.values(anchor)
            self.values(d["rest"])
            self.buffer(4, d["res"])
        elif enc == "spline":
            whole = self.bits(d["mask"], self.total)
            if d.get("xor") is not None:
                whole = whole ^ self.stored[d["xor"]]
            if d.get("xor_cars"):
                whole = whole ^ ~self.cars
            self.stored[d["key"]] = whole
            column = self.columns[d["key"]]
            ints = self.buffer(2, d["ints"]).astype(np.float64)
            if not np.array_equal(column[whole], ints):
                raise SystemExit(f"{self.f.name} {d['key']}: the mask is not the decoder's")
            self.split(whole, ints, column[~whole])
            self.buffer(4, d["res"])
            start = 0
            for size in self.sizes:
                self.split(whole[start : start + size])
                start += size
        elif enc in ("integ", "integs"):
            self.values(d["rest"])
            self.buffer(4, d["res"])
            if enc == "integs":
                self.buffer(4, d["spl"])
        elif enc == "ratio":
            self.buffer(3, d["div"])
            self.buffer(4, d["res"])
        elif enc in ("accx", "lat"):
            self.buffer(4, d["res"])
        else:
            self.values(d)


def _descriptors(node):
    if isinstance(node, dict):
        for value in node.values():
            yield from _descriptors(value)
    elif isinstance(node, list):
        if len(node) in (3, 4) and node[0] in DTYPES:
            yield node
        else:
            for value in node:
                yield from _descriptors(value)


def load(folder, limit=None):
    from tif1.core_utils import columnar_telemetry as ct

    files, encodings = [], {}
    for path in sorted(Path(folder).glob("*.pkl")):
        for name, blob in sorted(pickle.loads(path.read_bytes()).items()):
            raw = np.frombuffer(bytes(ct._decompress(blob)), np.uint8)
            size = struct.unpack_from("<I", raw)[0]
            header = json.loads(bytes(raw[4 : 4 + size]))
            start = (4 + size + 7) // 8 * 8
            file = File(name, blob, raw, raw[start:].copy())
            laps = ct.decode_driver_file(blob)
            columns = {}
            for column in header["columns"]:
                key = column["key"]
                encodings[column["enc"]] = encodings.get(column["enc"], 0) + 1
                if column["kind"] == "f8":
                    parts = [
                        laps[lap.get("lap", number)][key]
                        for number, lap in zip(laps, header["laps"], strict=True)
                    ]
                    columns[key] = np.concatenate([np.asarray(p, float) for p in parts])
            _Walk(file, header, columns, ct)
            every = {(o, c * WIDTHS[DTYPES.index(t)]) for t, o, c, *_ in _descriptors(header) if c}
            used = {u for u in file.used if u[1]}
            if every != used:
                raise SystemExit(f"{name}: {len(every - used)} buffers without a row")
            at = 0
            for offset, count in sorted(used):
                if not at <= offset < at + 8:
                    raise SystemExit(f"{name}: gap or overlap at {at}")
                at = offset + count
            if not at <= len(file.body) < at + 8:
                raise SystemExit(f"{name}: {len(file.body) - at} bytes at the end without a row")
            file.plan = np.array(file.plan, np.int64).ravel()
            file.want = np.concatenate(file.want)
            file.masks = np.concatenate(file.masks) if file.masks else np.zeros(0, np.uint8)
            file.vals = np.concatenate(file.vals) if file.vals else np.zeros(0)
            files.append(file)
            if limit and len(files) == limit:
                return files, encodings
    return files, encodings
