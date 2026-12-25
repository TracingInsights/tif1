"""Per-driver columnar telemetry files (``{driver}/tel.v3.{first}.bin``): encoder and decoder.

One file holds ten consecutive laps of one driver in one session (laps
``first`` to ``first + 9``, ``first`` = 1, 11, 21...), as typed arrays in a
single zstd frame, instead of one ``{lap}_tel.json`` per lap (~61 KB gzipped
each). A cold telemetry wave for a race driver is then 6 requests instead of
57, for ~85% fewer bytes. :func:`decode_driver_file` returns, per lap, exactly the ``tel``
mapping :func:`tif1.core_utils.json_utils.decode_telemetry_payload` returns
for that lap's JSON with the native decoder: same keys in the same order,
int64/float64 numpy arrays with bit-identical values, ``DriverAhead`` as a
:class:`~tif1.core_utils.json_utils.DictionaryChannel` with the same
categories, and every other value (``dataKey``, any channel the decoder keeps
as a list) as the same Python object. Every frame builder downstream is
therefore unchanged. The layout and the rounding rules are documented in
``design/TELEMETRY_COLUMNAR_FORMAT.md``.

File layout (little-endian)::

    magic   8 bytes  b"TIF1TEL\\x03" (the last byte is the format version)
    raw     u64      size of the decompressed body
    body    zstd frame of:
        u32 header length | header (JSON) | padding to 8 | buffers (8-aligned)

The header lists the laps (number, sample count, key order, the values kept
as JSON, the ``DriverAhead`` categories) and one entry per (channel, dtype)
column, in decoding order: the encoding, the buffer slices and the per-lap
lengths. Value encodings:

- ``int``: an int64 channel narrowed to the smallest integer dtype holding it.
- ``dec``: a float64 channel whose every sample is ``n / 10**k`` for an
  integer ``n`` (lap ``time`` in milliseconds): ``n`` stored narrowed,
  optionally as deltas; ``n / 10**k`` (one IEEE division of two exact
  doubles) is the correctly rounded value of the decimal, exactly what the
  JSON parser produced.
- ``split``: a float64 channel where some samples are whole numbers (the car
  and position samples fastf1 merges; the rest are interpolated): a bit mask,
  the whole samples as narrowed integers and the others as raw float64.
- ``f64``: raw float64.

Predicted encodings (version 2 on): a float64 channel derived upstream from other
channels is stored as the difference, in units in the last place, between
each sample and a prediction computed from channels decoded before it, with
IEEE double arithmetic only (no libm, no fused multiply-add), so every
decoder computes the same prediction bit for bit and the stored difference
restores the exact sample, NaN payloads included:

- ``interp``: samples fastf1 interpolated linearly between two car samples
  (``rpm``, ``speed``, ``throttle``, ``DistanceToDriverAhead`` at the
  position rows), predicted with ``numpy.interp``'s formula over the rows'
  float64 nanosecond dates (millisecond ``time`` plus one start date per lap,
  the header's ``dates``, which the encoder finds modulo 512 ns);
- ``lerp``: the same samples without the dates, predicted with the
  interpolation fraction the reference channel (``rpm``) shows at that row;
- ``spline``: ``x``/``y``/``z`` at the car rows, predicted with the quadratic
  interpolating spline (scipy's ``make_interp_spline(k=2)`` knots) through
  the lap's whole samples over the row dates;
- ``integ``: ``distance`` at the car rows, predicted as the previous car row's
  distance plus ``speed / 3.6 * dt`` (fastf1's ``integrate_distance``);
  ``integs`` adds the position rows, predicted with the spline through the
  car rows;
- ``ratio``: ``rel_distance``, predicted as ``distance / D`` with one ``D`` per
  lap (fastf1's ``add_relative_distance``);
- ``accx``: ``acc_x``, predicted with the longitudinal acceleration formula of
  the data pipeline (gradient of ``speed / 3.6`` over the gradient of ``time``,
  three-sample moving average);
- ``lat``: ``acc_y``/``acc_z``, predicted with the pipeline's lateral and
  vertical formulas (heading from an fdlibm ``atan2`` written with ``+ - * /``,
  ``numpy.unwrap``, curvature over the distance gradient, nine-sample moving
  average).

Version 3 (Paros P11) adds, each chosen by size:

- ``ahead``: the car rows of ``DistanceToDriverAhead`` (the ``anchor`` part of
  its ``interp``/``lerp`` column), predicted from the previous car row of the
  lap with the same driver ahead: ``DistanceToDriverAhead + distance`` grows
  by the other car's whole km/h times the time step. Stored: those speeds
  (integers), the ULP residuals, the other car rows as values;
- buffer deltas: an integer or float64 value buffer may be stored as the
  zigzag delta of order 1 or 2 of its values (of their order keys for
  float64), the order being the fourth element of its descriptor;
- mask XOR: a ``spline`` mask may be stored XOR the non-car rows
  (``xor_cars``) or XOR the mask of the ``x`` column (``xor``).

The encoder keeps, per channel, the smallest of its candidate encodings (the
value encoding included). Multi-byte buffers are byte-shuffled (byte ``i`` of every value, then byte
``i + 1``...) before compression. The encoder decodes every column back and
compares the bits; a column that does not round-trip is stored as ``f64``.
"""

from __future__ import annotations

import functools
import math
import struct
import sys
from typing import Any

import numpy as np

from . import json_utils as _json_utils
from .constants import (
    COLUMNAR_CHUNK_LAPS,
    COLUMNAR_FORMAT_VERSION,
    columnar_chunk_first_lap,
    columnar_file_name,
    columnar_file_path,
)
from .json_codec import codec
from .json_utils import DictionaryChannel

FORMAT_VERSION = COLUMNAR_FORMAT_VERSION
MAGIC = b"TIF1TEL" + bytes([FORMAT_VERSION])
#: Header fields a decoder of this version knows. A file with another one is refused (the lap
#: JSON answers): a field that changes how the columns decode must never be skipped in silence.
#: Keep it in step with ``HEADER_FIELDS`` of ``native/src/telfile.rs``.
HEADER_FIELDS = frozenset({"version", "laps", "neighbours", "anchors", "dates", "columns", "pads"})
#: Laps per file (see :data:`tif1.core_utils.constants.COLUMNAR_CHUNK_LAPS`;
#: one file per driver rode a single connection and was slower).
CHUNK_LAPS = COLUMNAR_CHUNK_LAPS
chunk_first_lap = columnar_chunk_first_lap
driver_file_path = columnar_file_path
_RAW_SIZE = struct.Struct("<Q")
_HEADER_SIZE = struct.Struct("<I")
_INT_DTYPES = (np.int8, np.int16, np.int32, np.int64)
_UINT_DTYPES = (np.uint8, np.uint16, np.uint32, np.uint64)
# |n| below 2**53: every such integer is an exact double, so ``n / 10**k``
# is one correctly rounded division.
_EXACT_INT_LIMIT = 2**53
_MAGNITUDE_BITS = np.int64(0x7FFF_FFFF_FFFF_FFFF)

# Predicted channels, in decoding order: channel -> candidate (encoding,
# references); the encoder keeps the smallest candidate, its value encoding
# included. A channel missing from a file, or one that does not round-trip,
# keeps its value encoding.
_INTERP = ("interp", {"time": "time"})
_SPLINE = ("spline", {"time": "time"})
_PREDICTED: dict[str, list[tuple[str, dict[str, str]]]] = {
    "rpm": [_INTERP],
    "speed": [_INTERP, ("lerp", {"ref": "rpm"})],
    "throttle": [_INTERP, ("lerp", {"ref": "rpm"})],
    "x": [_SPLINE],
    "y": [_SPLINE],
    "z": [_SPLINE],
    "distance": [
        ("integs", {"speed": "speed", "time": "time"}),
        ("integ", {"speed": "speed", "time": "time"}),
    ],
    # after ``distance``: its car rows may be stored as ``ahead`` (they read ``distance``)
    "DistanceToDriverAhead": [_INTERP, ("lerp", {"ref": "rpm"})],
    "rel_distance": [("ratio", {"of": "distance"})],
    "acc_x": [("accx", {"speed": "speed", "time": "time"})],
    "acc_y": [("lat", {"speed": "speed", "x": "x", "other": "y", "distance": "distance"})],
    "acc_z": [("lat", {"speed": "speed", "x": "x", "other": "z", "distance": "distance"})],
}
# The channels whose whole samples mark the car rows (the ``anchors``).
_ANCHOR_CHANNELS = ("rpm", "speed", "throttle")
# The lap start dates are searched as ``_DATE_BASE + k``, ``0 <= k < 512``:
# float64 nanosecond dates of 2006-2043 are multiples of 256 and
# ``ms * 1e6`` advances by 64 mod 512, so ``T0 mod 512`` fixes every rounding.
_DATE_BASE = 2**60 + 2**59
_DATE_CANDIDATES = 512
_MS_LIMIT = 2**40
# ``ahead``: the channel whose car rows it predicts, the driver-ahead codes it reads.
_AHEAD_CHANNEL = "DistanceToDriverAhead"
_AHEAD_CODES = "DriverAhead"
# ``spline`` masks stored XOR the mask of this channel (decoded before them).
_MASK_XOR_REF = "x"
# Delta orders a buffer may carry (the fourth element of its descriptor).
_DELTA_ORDERS = (1, 2)
#: Encoder parts of version 3, each chosen per column or buffer by size (the
#: ablation of ``tools/perf/paros_p11_*.py`` turns them off one at a time;
#: every decoder reads all of them): ``deltas`` (zigzag deltas of buffers),
#: ``dec`` (plain or delta integers of ``dec`` by size), ``ahead``, ``xor``,
#: ``start_tie`` (the lap start among the ``rpm``-tied ones by the spline hits,
#: Paros P13 A) and ``pads`` (the pad rows, P13 B).
_ENCODER_PARTS: frozenset[str] = frozenset({"deltas", "dec", "ahead", "xor", "start_tie", "pads"})


class ColumnarFormatError(ValueError):
    """A driver file that is not a valid ``tel.v3.bin`` (bad magic, truncated, corrupt)."""


def encode_driver_files(laps: dict[int, dict[str, Any]], *, level: int = 19) -> dict[str, bytes]:
    """Every file of one driver: ``tel.v3.{first}.bin`` file name -> bytes.

    Args:
        laps: Lap number -> ``tel`` mapping (see :func:`encode_driver_file`):
            all laps of the driver, so the files at a border get their pad rows.
        level: zstd compression level.
    """
    groups: dict[int, dict[int, dict[str, Any]]] = {}
    for lap, tel in laps.items():
        groups.setdefault(columnar_chunk_first_lap(lap), {})[int(lap)] = tel
    every = {int(lap): tel for lap, tel in laps.items()}
    return {
        columnar_file_name(first): encode_driver_file(group, level=level, neighbours=every)
        for first, group in sorted(groups.items())
    }


# -- shared: units in the last place -----------------------------------------------


def _ordered(values: np.ndarray) -> np.ndarray:
    """float64 -> int64 keys in the order of the floats (an involution on the bits)."""
    bits = np.ascontiguousarray(values, dtype=np.float64).view(np.int64)
    return bits ^ ((bits >> 63) & _MAGNITUDE_BITS)


def _from_ordered(keys: np.ndarray) -> np.ndarray:
    """Inverse of :func:`_ordered`."""
    return (keys ^ ((keys >> 63) & _MAGNITUDE_BITS)).view(np.float64)


def _residuals(actual: np.ndarray, predicted: np.ndarray) -> np.ndarray:
    """Zigzag-coded distance in ULPs from ``predicted`` to ``actual`` (uint64, wrapping)."""
    diff = _ordered(actual) - _ordered(predicted)
    return ((diff << 1) ^ (diff >> 63)).view(np.uint64)


def _apply_residuals(predicted: np.ndarray, zigzag: np.ndarray) -> np.ndarray:
    """``actual`` from ``predicted`` and the zigzag ULP distances (inverse of :func:`_residuals`)."""
    native = _json_utils.NATIVE_TEL_APPLY
    if native is not None:
        out = np.array(predicted, dtype=np.float64)  # a copy: the kernel works in place
        native(out, np.ascontiguousarray(zigzag, dtype=np.uint64))
        return out
    zz = zigzag.astype(np.uint64)
    diff = (zz >> np.uint64(1)).view(np.int64) ^ -(zz & np.uint64(1)).view(np.int64)
    return _from_ordered(_ordered(predicted) + diff)


def _canonical(predicted: np.ndarray) -> np.ndarray:
    """A NaN prediction becomes 0.0 (NaN payloads of arithmetic differ across CPUs)."""
    return np.where(np.isnan(predicted), 0.0, predicted)


# -- shared: predictions (encoder and decoder run the same code) ------------------


class _Rows:
    """Row layout of a file: the laps' samples concatenated in lap order."""

    def __init__(self, sizes: list[int]) -> None:
        self.sizes = np.asarray(sizes, dtype=np.int64)
        self.total = int(self.sizes.sum())
        self.ends = np.cumsum(self.sizes)
        self.starts = self.ends - self.sizes
        self.lap_start = np.repeat(self.starts, self.sizes)
        self.lap_end = np.repeat(self.ends, self.sizes)


class _Anchors:
    """Car rows (whole ``rpm``/``speed``/``throttle``) and each row's neighbours in its lap."""

    def __init__(self, mask: np.ndarray, rows: _Rows) -> None:
        total = rows.total
        index = np.arange(total, dtype=np.int64)
        self.mask = mask
        prev = np.maximum.accumulate(np.where(mask, index, -1)) if total else index
        nxt = np.minimum.accumulate(np.where(mask, index, total)[::-1])[::-1] if total else index
        self.prev = prev  # nearest anchor at or before the row
        self.next = nxt  # nearest anchor at or after the row
        self.has_prev = prev >= rows.lap_start
        self.has_next = nxt < rows.lap_end
        # previous anchor strictly before the row, in the same lap
        before = np.concatenate([np.array([-1], dtype=np.int64), prev[:-1]]) if total else index
        self.before = before
        self.has_before = before >= rows.lap_start
        self.count = int(np.count_nonzero(mask))
        self._between: tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray] | None = None

    def between(self) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """``interp`` rows, their anchors, and the rows neither anchor nor predicted (cached).

        Read-only: every ``interp`` channel of the file shares them.
        """
        if self._between is None:
            rows = np.flatnonzero(~self.mask & self.has_prev & self.has_next)
            rest = ~self.mask
            rest[rows] = False
            self._between = (rows, self.prev[rows], self.next[rows], rest)
        return self._between


def _lerp_rows(ref: np.ndarray, anchors: _Anchors) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Rows predicted by ``lerp`` and their anchors: (rows, j0, j1)."""
    j0 = np.where(anchors.has_prev, anchors.prev, 0)
    j1 = np.where(anchors.has_next, anchors.next, 0)
    predicted = ~anchors.mask & anchors.has_prev & anchors.has_next
    predicted &= ref[j0] != ref[j1]
    rows = np.flatnonzero(predicted)
    return rows, j0[rows], j1[rows]


def _lerp_predict(
    ref: np.ndarray, values: np.ndarray, rows: np.ndarray, j0: np.ndarray, j1: np.ndarray
) -> np.ndarray:
    """``y0 + (y1 - y0) * f`` with ``f`` the reference's interpolation fraction."""
    r0 = ref[j0]
    fraction = (ref[rows] - r0) / (ref[j1] - r0)
    y0 = values[j0]
    return _canonical(y0 + (values[j1] - y0) * fraction)


def _interp_rows(anchors: _Anchors) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Rows predicted by ``interp`` (between two car rows of their lap) and those rows."""
    rows, j0, j1, _rest = anchors.between()
    return rows, j0, j1


def _row_dates(time: np.ndarray, starts: np.ndarray, rows: _Rows) -> np.ndarray:
    """Each row's date as fastf1 interpolates over it: float64 nanoseconds.

    ``float(T0 + round(time * 1000) * 10**6)`` with ``T0`` the lap's start
    date (``starts``, int64 ns, wrapping arithmetic); NaN where ``time`` is
    not a usable millisecond count.
    """
    with np.errstate(invalid="ignore"):
        ms = np.rint(time * 1000.0)
        usable = np.abs(ms) < _MS_LIMIT
    ns = np.repeat(starts.astype(np.int64), rows.sizes)
    ns = ns + np.where(usable, ms, 0.0).astype(np.int64) * np.int64(1_000_000)
    return np.where(usable, ns.astype(np.float64), np.nan)


def _interp_predict(
    dates: np.ndarray, values: np.ndarray, rows: np.ndarray, j0: np.ndarray, j1: np.ndarray
) -> np.ndarray:
    """``numpy.interp`` of ``values`` at ``dates[rows]`` between the car rows ``j0`` and ``j1``.

    numpy's formula spelled out (``slope * (x - x0) + y0``, retried from the
    right end when NaN, ``y0`` at ``x == x0``), two roundings each, never fused.
    """
    x, x0, x1 = dates[rows], dates[j0], dates[j1]
    y0, y1 = values[j0], values[j1]
    with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
        slope = (y1 - y0) / (x1 - x0)
        out = slope * (x - x0) + y0
        retry = np.isnan(out)
        if retry.any():
            out = np.where(retry, slope * (x - x1) + y1, out)
            out = np.where(np.isnan(out) & (y0 == y1), y0, out)
    out = np.where(x0 == x, y0, out)
    return _canonical(out)


def _de_boor2(knots: np.ndarray, x: np.ndarray, interval: np.ndarray) -> list[np.ndarray]:
    """The three nonzero quadratic B-splines at ``x`` (scipy's ``_deBoor_D``, vectorized)."""
    h = [np.ones_like(x), np.zeros_like(x), np.zeros_like(x)]
    with np.errstate(divide="ignore", invalid="ignore"):
        for j in (1, 2):
            hh = h[:j]
            h = [np.zeros_like(x), *h[1:]]
            for n in range(1, j + 1):
                xb = knots[interval + n]
                xa = knots[interval + n - j]
                same = xb == xa
                w = hh[n - 1] / (xb - xa)
                h[n - 1] = np.where(same, h[n - 1], h[n - 1] + w * (xb - x))
                h[n] = np.where(same, 0.0, w * (x - xa))
    return h


def _spline_lap(xd: np.ndarray, yd: np.ndarray, xe: np.ndarray) -> np.ndarray:
    """Quadratic interpolating spline through ``(xd, yd)`` evaluated at ``xe``.

    scipy's ``make_interp_spline(k=2)`` knots (``xd[0]`` and ``xd[-1]`` three
    times, the midpoints of ``xd`` but the first and last), the collocation
    rows from :func:`_de_boor2`, a tridiagonal solve without pivoting (one
    Python float operation at a time, the order ``tif1_native.tel_spline``
    uses) and the evaluation ``((0 + c0*h0) + c1*h1) + c2*h2``. Fewer than
    three points, a NaN or a non-increasing ``xd`` predict 0.
    """
    n = xd.size
    if n < 3 or not np.all(xd[1:] > xd[:-1]) or np.isnan(xd).any():
        return np.zeros(xe.size)
    mid = (xd[2:-1] + xd[1:-2]) / 2.0
    knots = np.concatenate([np.repeat(xd[:1], 3), mid, np.repeat(xd[-1:], 3)])
    interval = np.clip(np.searchsorted(knots, xd, side="right") - 1, 2, n - 1)
    h = _de_boor2(knots, xd, interval)
    offset = interval - 2 - np.arange(n)  # column of h[0] relative to the diagonal
    sub, diag, sup = np.zeros(n), np.zeros(n), np.zeros(n)
    for c in range(3):
        position = offset + c
        for target, where in ((sub, -1), (diag, 0), (sup, 1)):
            hit = position == where
            target[hit] = h[c][hit]
        if np.any((np.abs(position) > 1) & (h[c] != 0)):
            return np.zeros(xe.size)
    d = diag.tolist()
    s = sub.tolist()
    u = sup.tolist()
    r = yd.tolist()
    for i in range(1, n):
        factor = s[i] / d[i - 1]
        d[i] = d[i] - factor * u[i - 1]
        r[i] = r[i] - factor * r[i - 1]
    coef = [0.0] * n
    coef[n - 1] = r[n - 1] / d[n - 1]
    for i in range(n - 2, -1, -1):
        coef[i] = (r[i] - u[i] * coef[i + 1]) / d[i]
    c_arr = np.asarray(coef)
    finite_x = ~np.isnan(xe)
    xs = np.where(finite_x, xe, xd[0])
    at = np.clip(np.searchsorted(knots, xs, side="right") - 1, 2, n - 1)
    he = _de_boor2(knots, xs, at)
    with np.errstate(invalid="ignore", over="ignore"):
        out = ((0.0 + c_arr[at - 2] * he[0]) + c_arr[at - 1] * he[1]) + c_arr[at] * he[2]
    return np.where(finite_x, out, np.nan)


def _spline_predict(
    dates: np.ndarray,
    values: np.ndarray,
    points: np.ndarray,
    targets: np.ndarray,
    rows: _Rows,
    pads: _PadPoints | None = None,
) -> np.ndarray:
    """Per lap, the spline through the ``points`` rows evaluated at the ``targets`` rows.

    With ``pads``, a lap's points also take its pad rows: the one before as
    the first point, the one after as the last (the laps grow by those rows).
    """
    if pads is not None:
        grown = _grow_laps(dates, values, points, targets, rows, pads)
        dates, values, points, targets, rows = grown
    native = _json_utils.NATIVE_TEL_SPLINE
    if native is not None:
        return native(
            _f64(dates),
            _f64(values),
            np.ascontiguousarray(points, dtype=bool),
            np.ascontiguousarray(targets, dtype=np.int64),
            _lap_sizes(rows),
        )
    out = np.zeros(targets.size, dtype=np.float64)
    lap_of_target = np.searchsorted(rows.ends, targets, side="right")
    for lap, (start, stop) in enumerate(zip(rows.starts.tolist(), rows.ends.tolist(), strict=True)):
        mine = np.flatnonzero(lap_of_target == lap)
        if mine.size == 0:
            continue
        data = start + np.flatnonzero(points[start:stop])
        out[mine] = _spline_lap(dates[data], values[data], dates[targets[mine]])
    return _canonical(out)


# -- pad rows (Paros P13): the rows just outside a lap that its splines also take --
#
# fastf1 builds a lap's telemetry from ``get_pos_data(pad=1)`` and
# ``get_car_data(pad=1)``: one position row and one car row before and after
# the lap. The header's ``pads`` carries them per lap: ``flags`` (one u1 per
# lap, the bits of ``_PAD_SIDES``) and ``vals`` (integers, per lap and set bit
# in bit order: a position row ``d, x, y, z``, a car row ``d, speed``). ``d`` > 0
# is the distance in ms: from the pad row to the previous lap's last row
# (before), or from this lap's last row to the pad row (after). A ``spline``
# column of ``x``/``y``/``z`` and an ``integs`` column take them with
# ``"pad": true``.
_PAD_POS_BEFORE, _PAD_POS_AFTER, _PAD_CAR_BEFORE, _PAD_CAR_AFTER = 0, 1, 2, 3
_PAD_SIDES = (_PAD_POS_BEFORE, _PAD_POS_AFTER, _PAD_CAR_BEFORE, _PAD_CAR_AFTER)
_PAD_AXES = ("x", "y", "z")
_PAD_FLAG_LIMIT = 16

# Per lap: has the row before, its date, its value, has the row after, its date, its value.
_PadPoints = tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]


class _Pads:
    """The pad rows of a file's laps (header ``pads``), for the encoder and the decoders."""

    def __init__(self, laps: int) -> None:
        self.flags = np.zeros(laps, dtype=np.int64)
        self.d = np.zeros((4, laps), dtype=np.int64)  # per side
        self.xyz = np.zeros((2, laps, 3), dtype=np.float64)  # position sides
        self.speed = np.zeros((2, laps), dtype=np.float64)  # car sides

    def has(self, side: int) -> np.ndarray:
        return ((self.flags >> side) & 1).astype(bool)

    @classmethod
    def read(cls, flags: np.ndarray, vals: np.ndarray, laps: int) -> _Pads:
        """Parse the two buffers; anything inconsistent is a :class:`ColumnarFormatError`."""
        if flags.dtype != np.uint8 or flags.size != laps:
            raise ColumnarFormatError("pad flags do not match the laps")
        if vals.dtype.kind != "i":
            raise ColumnarFormatError("pad values are not signed integers")
        pads = cls(laps)
        values = vals.tolist()
        at = 0
        for lap, flag in enumerate(flags.tolist()):
            if flag >= _PAD_FLAG_LIMIT:
                raise ColumnarFormatError("unknown pad flag")
            pads.flags[lap] = flag
            for side in _PAD_SIDES:
                if not (flag >> side) & 1:
                    continue
                width = 4 if side < _PAD_CAR_BEFORE else 2
                if at + width > len(values):
                    raise ColumnarFormatError("pad values do not match their flags")
                d = values[at]
                if not 0 < d < _MS_LIMIT:
                    raise ColumnarFormatError("pad offset out of range")
                pads.d[side, lap] = d
                if side < _PAD_CAR_BEFORE:
                    pads.xyz[side, lap] = [float(v) for v in values[at + 1 : at + 4]]
                else:
                    pads.speed[side - _PAD_CAR_BEFORE, lap] = float(values[at + 1])
                at += width
        if at != len(values):
            raise ColumnarFormatError("pad values do not match their flags")
        return pads

    def write(self) -> tuple[np.ndarray, np.ndarray]:
        """The ``flags`` (u1) and ``vals`` (int64) buffers."""
        values: list[int] = []
        for lap, flag in enumerate(self.flags.tolist()):
            for side in _PAD_SIDES:
                if not (flag >> side) & 1:
                    continue
                values.append(int(self.d[side, lap]))
                if side < _PAD_CAR_BEFORE:
                    values.extend(int(v) for v in self.xyz[side, lap])
                else:
                    values.append(int(self.speed[side - _PAD_CAR_BEFORE, lap]))
        return self.flags.astype(np.uint8), np.asarray(values, dtype=np.int64)

    def keep(self, sides: tuple[int, ...]) -> None:
        """Drop every side not in ``sides``."""
        mask = sum(1 << side for side in sides)
        self.flags &= mask

    def dates(
        self, side: int, starts: np.ndarray, time: np.ndarray, rows: _Rows
    ) -> tuple[np.ndarray, np.ndarray]:
        """(flagged, float64 date) per lap of one side: ``float(T0 + ms * 10**6)``, int64 wrapping.

        ``ms`` is ``-d`` before the lap and ``ms_last + d`` after it, where
        ``ms_last = rint(time * 1000)`` of the lap's last row; a flagged after
        side whose lap has no usable last row is an error.
        """
        has = self.has(side)
        d = self.d[side]
        if side in (_PAD_POS_BEFORE, _PAD_CAR_BEFORE):
            ms = -d
        else:
            nonempty = rows.sizes > 0
            last = np.where(nonempty, rows.ends - 1, 0)
            with np.errstate(invalid="ignore"):
                ms_last = np.rint(time[last] * 1000.0) if time.size else np.zeros(d.size)
                usable = nonempty & (np.abs(ms_last) < _MS_LIMIT)
            if np.any(has & ~usable):
                raise ColumnarFormatError("pad row after a lap without a usable last time")
            ms = np.where(usable, ms_last, 0.0).astype(np.int64) + d
        ns = starts.astype(np.int64) + ms * np.int64(1_000_000)
        return has, ns.astype(np.float64)

    def position_points(
        self, axis: int, starts: np.ndarray, time: np.ndarray, rows: _Rows
    ) -> _PadPoints:
        """The pad points of the ``x``/``y``/``z`` spline (``axis`` 0, 1, 2)."""
        has_b, date_b = self.dates(_PAD_POS_BEFORE, starts, time, rows)
        has_a, date_a = self.dates(_PAD_POS_AFTER, starts, time, rows)
        return has_b, date_b, self.xyz[0, :, axis], has_a, date_a, self.xyz[1, :, axis]

    def car_points(
        self,
        starts: np.ndarray,
        time: np.ndarray,
        distance: np.ndarray,
        anchors: _Anchors,
        rows: _Rows,
    ) -> _PadPoints:
        """The pad points of the ``integs`` spline: ``distance`` at the car rows outside the lap.

        Before the lap ``speed / 3.6 * t`` (``t = -d / 1000``, seconds from the
        lap start, fastf1's ``integrate_distance`` starts there); after it
        ``d_last + speed / 3.6 * (t - t_last)`` with ``t = (ms_last + d) /
        1000`` and ``d_last``/``t_last`` the lap's last car row. A flagged side
        on a lap without a car row is an error.
        """
        has_b, date_b = self.dates(_PAD_CAR_BEFORE, starts, time, rows)
        has_a, date_a = self.dates(_PAD_CAR_AFTER, starts, time, rows)
        nonempty = rows.sizes > 0
        last = np.where(nonempty, rows.ends - 1, 0)
        has_car = nonempty & anchors.has_prev[last] if rows.total else np.zeros_like(nonempty)
        if np.any((has_b | has_a) & ~has_car):
            raise ColumnarFormatError("car pad row on a lap without a car row")
        val_b = np.zeros(has_b.size, dtype=np.float64)
        val_a = np.zeros(has_a.size, dtype=np.float64)
        for lap in np.flatnonzero(has_b).tolist():
            t = float(-self.d[_PAD_CAR_BEFORE, lap]) / 1000.0
            val_b[lap] = float(self.speed[0, lap]) / 3.6 * t
        for lap in np.flatnonzero(has_a).tolist():
            row = int(anchors.prev[last[lap]])
            ms_last = float(np.rint(time[last[lap]] * 1000.0))
            t = float(int(ms_last) + int(self.d[_PAD_CAR_AFTER, lap])) / 1000.0
            d_last, t_last = float(distance[row]), float(time[row])
            val_a[lap] = d_last + float(self.speed[1, lap]) / 3.6 * (t - t_last)
        return has_b, date_b, val_b, has_a, date_a, val_a


def _grow_laps(
    dates: np.ndarray,
    values: np.ndarray,
    points: np.ndarray,
    targets: np.ndarray,
    rows: _Rows,
    pads: _PadPoints,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, _Rows]:
    """The rows with each lap's pad rows inserted (first and last row of the lap, as points)."""
    has_b, date_b, val_b, has_a, date_a, val_a = pads
    grown = _Rows((rows.sizes + has_b.astype(np.int64) + has_a.astype(np.int64)).tolist())
    shift = grown.starts - rows.starts + has_b.astype(np.int64)
    position = np.arange(rows.total, dtype=np.int64) + np.repeat(shift, rows.sizes)
    g_dates = np.zeros(grown.total, dtype=np.float64)
    g_values = np.zeros(grown.total, dtype=np.float64)
    g_points = np.zeros(grown.total, dtype=bool)
    g_dates[position] = dates
    g_values[position] = values
    g_points[position] = points
    for has, at, date, value in (
        (has_b, grown.starts, date_b, val_b),
        (has_a, grown.ends - 1, date_a, val_a),
    ):
        where = at[has]
        g_dates[where] = date[has]
        g_values[where] = value[has]
        g_points[where] = True
    return g_dates, g_values, g_points, position[targets], grown


@functools.cache
def _date_offsets() -> np.ndarray:
    """The first offset ``k`` of every run of offsets that round all dates of a lap alike.

    A row's date is ``float(_DATE_BASE + k + ns)`` with ``ns`` a multiple of
    ``10**6``, so ``ns mod 512`` is one of eight values. While the sum stays
    in ``[2**60, 2**61)`` the float is the sum rounded to a multiple of 256,
    ties to the even multiple, which depends on ``(k + ns) mod 512`` only. Two
    neighbouring offsets that round these eight residues alike give every row
    the same date, hence the same count of hits: 16 runs cover the 512 offsets.
    """
    offsets = np.arange(_DATE_CANDIDATES, dtype=np.int64)[:, None]
    residues = np.arange(0, 512, 64, dtype=np.int64)[None, :]
    dates = (_DATE_BASE + offsets + residues).astype(np.float64)
    changed = (dates[1:] != dates[:-1]).any(axis=1)
    starts = np.concatenate([[0], np.flatnonzero(changed) + 1]).astype(np.int64)
    starts.flags.writeable = False  # one cached table for every call
    return starts


# ``_DATE_BASE + k + ns`` stays in ``[2**60, 2**61)`` for every ``k`` below 512.
_DATE_NS_MIN = -(2**59)
_DATE_NS_MAX = 2**59 - _DATE_CANDIDATES


def _find_lap_starts(
    time: np.ndarray, rpm: np.ndarray, anchors: _Anchors, rows: _Rows
) -> np.ndarray:
    """Encoder: per lap, the start date (mod 512 ns) under which ``interp`` reproduces most of ``rpm``.

    The answer is the first of the 512 offsets with the most hits. Offsets
    that round every date alike have equal hits, so only the first of each
    run is tried (:func:`_date_offsets`); a lap with a time outside the range
    where that holds tries all 512.
    """
    ties = _lap_start_ties(time, rpm, anchors, rows)
    return np.array([_DATE_BASE + int(tied[0]) for tied in ties], dtype=np.int64)


def _lap_start_ties(
    time: np.ndarray, rpm: np.ndarray, anchors: _Anchors, rows: _Rows
) -> list[np.ndarray]:
    """Encoder: per lap, the offsets (ascending) with the most ``interp`` hits of ``rpm``.

    Only the first offset of each run of :func:`_date_offsets` stands for the
    run. A lap without ``interp`` rows ties on every run (``rpm`` scores none);
    a lap with unusable times gets ``[0]``.
    """
    ties = [_date_offsets() for _ in range(rows.sizes.size)]
    predicted, j0, j1 = _interp_rows(anchors)
    lap_of = np.repeat(np.arange(rows.sizes.size), rows.sizes)
    with np.errstate(invalid="ignore"):
        ms = np.rint(time * 1000.0)
        usable = np.abs(ms) < _MS_LIMIT
    ns = np.where(usable, ms, 0.0).astype(np.int64) * np.int64(1_000_000)
    in_range = (ns >= _DATE_NS_MIN) & (ns < _DATE_NS_MAX)
    every_offset = np.arange(_DATE_CANDIDATES, dtype=np.int64)

    for lap in range(rows.sizes.size):
        mine = lap_of[predicted] == lap
        if not mine.any():
            continue
        at, left, right = predicted[mine], j0[mine], j1[mine]
        if not (usable[at].all() and usable[left].all() and usable[right].all()):
            ties[lap] = np.zeros(1, dtype=np.int64)
            continue
        tried = every_offset
        if in_range[at].all() and in_range[left].all() and in_range[right].all():
            tried = _date_offsets()
        base = _DATE_BASE + tried[:, None]
        x = (base + ns[at][None, :]).astype(np.float64)
        x0 = (base + ns[left][None, :]).astype(np.float64)
        x1 = (base + ns[right][None, :]).astype(np.float64)
        y0, y1 = rpm[left], rpm[right]
        with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
            guess = (y1 - y0) / (x1 - x0) * (x - x0) + y0
        hits = (guess.view(np.int64) == rpm[at].view(np.int64)).sum(axis=1)
        ties[lap] = tried[hits == hits.max()]
    return ties


# The channels a lap and its neighbours need for the pad rows and the tie-break.
_PAD_CHANNELS = ("time", "rpm", "speed", "throttle", "distance", "x", "y", "z")


def _neighbour_rows(
    tel: Any,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, dict[str, np.ndarray]] | None:
    """A lap's rows: (ms, usable ms, car rows, channels with ``position``), or None.

    Car rows as the file's ``anchors`` (whole ``rpm``/``speed``/``throttle``,
    false ones dropped); position rows: not car rows, ``x``, ``y`` and ``z``
    whole. None unless every channel of :data:`_PAD_CHANNELS` is a float64
    array of one nonzero length.
    """
    if not isinstance(tel, dict):
        return None
    channels: dict[str, np.ndarray] = {}
    for name in _PAD_CHANNELS:
        value = tel.get(name)
        if not (isinstance(value, np.ndarray) and value.ndim == 1 and value.dtype == np.float64):
            return None
        channels[name] = value
    if len({value.size for value in channels.values()}) != 1 or not channels["time"].size:
        return None
    time = channels["time"]
    rows = _Rows([time.size])
    car = _whole(channels["rpm"]) & _whole(channels["speed"]) & _whole(channels["throttle"])
    car = _drop_false_car_rows(car, time, channels["speed"], channels["distance"], rows)
    position = ~car & _whole(channels["x"]) & _whole(channels["y"]) & _whole(channels["z"])
    with np.errstate(invalid="ignore"):
        ms = np.rint(time * 1000.0)
        usable = np.abs(ms) < _MS_LIMIT
    ms_int = np.where(usable, ms, 0.0).astype(np.int64)
    return ms_int, usable, car, {"position": position, **channels}


def _find_pads(numbers: list[int], around: dict[int, Any]) -> _Pads:
    """Encoder: every pad row the neighbouring laps (lap number - 1 and + 1) offer."""
    pads = _Pads(len(numbers))
    seen: dict[int, Any] = {}

    def neighbour(lap: int) -> Any:
        if lap not in seen:
            seen[lap] = _neighbour_rows(around.get(lap))
        return seen[lap]

    for index, lap in enumerate(numbers):
        this = neighbour(lap)
        prev, nxt = neighbour(lap - 1), neighbour(lap + 1)
        flag = 0
        if prev is not None:
            ms, usable, car, ch = prev
            if usable[-1]:
                for side, mask in ((_PAD_POS_BEFORE, ch["position"]), (_PAD_CAR_BEFORE, car)):
                    d = ms[-1] - ms
                    found = np.flatnonzero(mask & usable & (d > 0) & (d < _MS_LIMIT))
                    if found.size:
                        flag |= 1 << side
                        _set_pad(pads, side, index, int(d[found[-1]]), ch, int(found[-1]))
        if nxt is not None and this is not None and this[1][-1]:
            last_ms = int(this[0][-1])
            ms, usable, car, ch = nxt
            for side, mask in ((_PAD_POS_AFTER, ch["position"]), (_PAD_CAR_AFTER, car)):
                found = np.flatnonzero(mask & usable & (ms > 0) & (ms + last_ms < _MS_LIMIT))
                if found.size:
                    flag |= 1 << side
                    _set_pad(pads, side, index, int(ms[found[0]]), ch, int(found[0]))
        pads.flags[index] = flag
    return pads


def _set_pad(pads: _Pads, side: int, lap: int, d: int, channels: dict, row: int) -> None:
    pads.d[side, lap] = d
    if side < _PAD_CAR_BEFORE:
        pads.xyz[side, lap] = [float(channels[axis][row]) for axis in _PAD_AXES]
    else:
        pads.speed[side - _PAD_CAR_BEFORE, lap] = float(channels["speed"][row])


def _spline_hits(
    row_ns: np.ndarray,
    values: np.ndarray,
    points: np.ndarray,
    pad_ns: tuple[int, int],
    pad_values: tuple[float, float],
    variants: list[tuple[int, bool, bool]],
) -> np.ndarray:
    """Encoder: per variant ``(offset, before, after)``, the exact rows of one lap's spline.

    The spline runs through ``points`` (and the pad rows the variant takes) over
    the dates ``float(_DATE_BASE + offset + ns)``; its targets are the other
    rows. All variants go through one :func:`_spline_predict` call as laps.
    """
    targets = np.flatnonzero(~points)
    if targets.size == 0 or not variants:
        return np.zeros(len(variants), dtype=np.int64)
    want = values[targets].view(np.int64)
    dates, vals, marks, wanted, sizes = [], [], [], [], []
    at = 0
    for offset, before, after in variants:
        ns, v, p = row_ns, values, points
        if before:
            ns = np.concatenate([np.array([pad_ns[0]], dtype=np.int64), ns])
            v = np.concatenate([[pad_values[0]], v])
            p = np.concatenate([[True], p])
        if after:
            ns = np.concatenate([ns, np.array([pad_ns[1]], dtype=np.int64)])
            v = np.concatenate([v, [pad_values[1]]])
            p = np.concatenate([p, [True]])
        dates.append((np.int64(_DATE_BASE + offset) + ns).astype(np.float64))
        vals.append(v)
        marks.append(p)
        wanted.append(at + int(before) + targets)
        sizes.append(ns.size)
        at += ns.size
    predicted = _spline_predict(
        np.concatenate(dates),
        np.concatenate(vals),
        np.concatenate(marks),
        np.concatenate(wanted),
        _Rows(sizes),
    )
    return (predicted.view(np.int64).reshape(len(variants), targets.size) == want).sum(axis=1)


def _subsets(before: bool, after: bool) -> list[tuple[bool, bool]]:
    """The pad sides to try, fewest first (the first of equal scores wins)."""
    order = ((False, False), (True, False), (False, True), (True, True))
    return [(b, a) for b, a in order if b <= before and a <= after]


def _choose_lap_starts(
    ties: list[np.ndarray],
    channels: dict[str, np.ndarray],
    anchors: _Anchors,
    rows: _Rows,
    pads: _Pads | None,
) -> np.ndarray:
    """Encoder: per lap, the start among the ``rpm``-tied ones with the most exact spline rows.

    The score is the exact rows of ``x``/``y``/``z`` (their non-whole rows) and
    ``distance`` (its non-car rows), with every pad row of the lap; the first
    of equal scores wins. With ``pads``, a lap then keeps a pad side only when
    it adds exact rows (the position sides for ``x``/``y``/``z``, the car sides
    for ``distance``), so a pad row never costs bytes for nothing.
    """
    starts = np.array([_DATE_BASE + int(tied[0]) for tied in ties], dtype=np.int64)
    time = channels["time"]
    with np.errstate(invalid="ignore"):
        ms_all = np.rint(time * 1000.0)
        usable_all = np.abs(ms_all) < _MS_LIMIT
    for lap, tied in enumerate(ties):
        lo, hi = int(rows.starts[lap]), int(rows.ends[lap])
        if hi == lo or not usable_all[lo:hi].all():
            if pads is not None:
                pads.flags[lap] = 0
            continue
        ms = ms_all[lo:hi].astype(np.int64)
        row_ns = ms * np.int64(1_000_000)
        flag = 0 if pads is None else int(pads.flags[lap])
        car = anchors.mask[lo:hi]
        distance = channels["distance"][lo:hi]
        pos_ns = car_ns = (0, 0)
        car_values = (0.0, 0.0)
        if pads is not None:
            last = int(ms[-1])
            pos_ns = (
                -int(pads.d[_PAD_POS_BEFORE, lap]) * 1_000_000,
                (last + int(pads.d[_PAD_POS_AFTER, lap])) * 1_000_000,
            )
            car_ns = (
                -int(pads.d[_PAD_CAR_BEFORE, lap]) * 1_000_000,
                (last + int(pads.d[_PAD_CAR_AFTER, lap])) * 1_000_000,
            )
            if flag & (1 << _PAD_CAR_AFTER | 1 << _PAD_CAR_BEFORE):
                if not car.any():
                    flag &= ~(1 << _PAD_CAR_BEFORE | 1 << _PAD_CAR_AFTER)
                else:
                    car_row = int(np.flatnonzero(car)[-1])
                    t_before = float(-int(pads.d[_PAD_CAR_BEFORE, lap])) / 1000.0
                    t_after = float(last + int(pads.d[_PAD_CAR_AFTER, lap])) / 1000.0
                    car_values = (
                        float(pads.speed[0, lap]) / 3.6 * t_before,
                        float(distance[car_row])
                        + float(pads.speed[1, lap]) / 3.6 * (t_after - float(time[lo + car_row])),
                    )
        pos = (bool(flag >> _PAD_POS_BEFORE & 1), bool(flag >> _PAD_POS_AFTER & 1))
        cars = (bool(flag >> _PAD_CAR_BEFORE & 1), bool(flag >> _PAD_CAR_AFTER & 1))

        position_splines: list[_LapSpline] = []
        for axis, name in enumerate(_PAD_AXES):
            values = channels[name][lo:hi]
            pad_values = (0.0, 0.0)
            if pads is not None:
                pad_values = (float(pads.xyz[0, lap, axis]), float(pads.xyz[1, lap, axis]))
            position_splines.append((values, _whole(values), pos_ns, pad_values))
        car_splines: list[_LapSpline] = [(distance, car, car_ns, car_values)] if car.any() else []

        offset = int(tied[0])
        if tied.size > 1:
            score = _splines_hits(row_ns, position_splines, [(int(k), *pos) for k in tied.tolist()])
            score += _splines_hits(row_ns, car_splines, [(int(k), *cars) for k in tied.tolist()])
            offset = int(tied[int(np.argmax(score))])
        starts[lap] = _DATE_BASE + offset
        if pads is not None:
            keep = 0
            for sides, splines, (bit_b, bit_a) in (
                (pos, position_splines, (_PAD_POS_BEFORE, _PAD_POS_AFTER)),
                (cars, car_splines, (_PAD_CAR_BEFORE, _PAD_CAR_AFTER)),
            ):
                if not (sides[0] or sides[1]):
                    continue
                options = _subsets(*sides)
                hits = _splines_hits(row_ns, splines, [(offset, b, a) for b, a in options])
                best = options[int(np.argmax(hits))]
                keep |= (best[0] << bit_b) | (best[1] << bit_a)
            pads.flags[lap] = keep
    return starts


# One spline of a lap for the tie-break: values, points, pad ns (before, after), pad values.
_LapSpline = tuple[np.ndarray, np.ndarray, tuple[int, int], tuple[float, float]]


def _splines_hits(
    row_ns: np.ndarray, splines: list[_LapSpline], variants: list[tuple[int, bool, bool]]
) -> np.ndarray:
    """Encoder: the exact rows of several splines of one lap, summed per variant."""
    total = np.zeros(len(variants), dtype=np.int64)
    for values, points, pad_ns, pad_values in splines:
        total += _spline_hits(row_ns, values, points, pad_ns, pad_values, variants)
    return total


def _integ_increments(
    speed: np.ndarray, time: np.ndarray, anchors: _Anchors
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Rows predicted by ``integ``, their previous anchors and ``speed / 3.6 * dt``."""
    rows = np.flatnonzero(anchors.mask & anchors.has_before)
    prev = anchors.before[rows]
    return rows, prev, speed[rows] / 3.6 * (time[rows] - time[prev])


def _integ_decode(
    values: np.ndarray,
    rows: np.ndarray,
    prev: np.ndarray,
    increments: np.ndarray,
    zigzag: np.ndarray,
) -> None:
    """Fill ``values[rows]`` in row order: ``values[prev] + increment``, then the residual.

    Each row depends on the decoded previous anchor. A run of zero residuals is
    one sequential sum (``np.add.accumulate`` adds left to right), so only the
    rows with a residual and the chain starts are handled one by one.
    """
    if rows.size == 0:
        return
    native = _json_utils.NATIVE_TEL_INTEG
    if native is not None:
        native(
            values,
            np.ascontiguousarray(rows, dtype=np.int64),
            np.ascontiguousarray(prev, dtype=np.int64),
            np.ascontiguousarray(increments, dtype=np.float64),
            np.ascontiguousarray(zigzag, dtype=np.uint64),
        )
        return
    nonzero = zigzag != 0
    # a row starts a run when its previous anchor is not the row before it in the
    # chain (the first predicted row of a lap) or when it carries a residual
    chain_break = np.ones(rows.size, dtype=bool)
    chain_break[1:] = prev[1:] != rows[:-1]
    starts = np.flatnonzero(chain_break | nonzero)
    ends = np.append(starts[1:], rows.size)
    for start, end in zip(starts.tolist(), ends.tolist(), strict=True):
        values[rows[start]] = _integ_step(values, rows, prev, increments, zigzag, start)
        if end - start > 1:
            run = np.empty(end - start, dtype=np.float64)
            run[0] = values[rows[start]]
            run[1:] = increments[start + 1 : end]
            sums = np.add.accumulate(run)
            if np.isnan(sums).any():  # a NaN sum predicts 0.0: one row at a time
                for k in range(start + 1, end):
                    values[rows[k]] = _integ_step(values, rows, prev, increments, zigzag, k)
            else:
                values[rows[start + 1 : end]] = sums[1:]


_F64 = struct.Struct("<d")
_I64 = struct.Struct("<q")


def _integ_step(
    values: np.ndarray,
    rows: np.ndarray,
    prev: np.ndarray,
    increments: np.ndarray,
    zigzag: np.ndarray,
    k: int,
) -> float:
    """Decoded value of the ``k``-th ``integ`` row (Python floats are IEEE doubles)."""
    predicted = float(values[prev[k]]) + float(increments[k])
    if math.isnan(predicted):  # NaN predicts 0.0
        predicted = 0.0
    zz = int(zigzag[k])
    if not zz:
        return predicted
    return _move_ulps(predicted, zz)


def _move_ulps(value: float, zz: int) -> float:
    """``value`` moved by the zigzag-coded ULP distance ``zz`` (one value of :func:`_apply_residuals`)."""
    diff = (zz >> 1) ^ -(zz & 1)
    (bits,) = _I64.unpack(_F64.pack(value))
    key = bits ^ 0x7FFF_FFFF_FFFF_FFFF if bits < 0 else bits
    key = (key + diff + 2**63) % 2**64 - 2**63  # int64 wrapping
    bits = key ^ 0x7FFF_FFFF_FFFF_FFFF if key < 0 else key
    return _F64.unpack(_I64.pack(bits))[0]


def _integ_predict_sequential(
    values: np.ndarray, rows: np.ndarray, prev: np.ndarray, increments: np.ndarray
) -> np.ndarray:
    """Encoder side of ``integ``: the prediction of each row from the true previous value."""
    return _canonical(values[prev] + increments)


def _ratio_predict(numerator: np.ndarray, divisors: np.ndarray, rows: _Rows) -> np.ndarray:
    """``numerator / D`` with one divisor per lap."""
    return _canonical(numerator / np.repeat(divisors, rows.sizes))


def _accx_predict(speed: np.ndarray, time: np.ndarray, rows: _Rows) -> np.ndarray:
    """The pipeline's longitudinal acceleration of each lap from ``speed`` and ``time``.

    Per lap: ``a = gradient(speed / 3.6) / gradient(time)`` (central
    differences, one-sided at the ends), interior samples above 25 replaced by
    the previous sample as it was, then a three-sample moving average (two
    samples at the ends). A lap of one sample predicts 0.
    """
    out = np.zeros(rows.total, dtype=np.float64)
    third = 1.0 / 3.0
    for start, size in zip(rows.starts.tolist(), rows.sizes.tolist(), strict=True):
        if size < 2:
            continue
        v = speed[start : start + size] / 3.6
        t = time[start : start + size]
        gv = np.empty(size, dtype=np.float64)
        gt = np.empty(size, dtype=np.float64)
        gv[1:-1] = (v[2:] - v[:-2]) / 2.0
        gt[1:-1] = (t[2:] - t[:-2]) / 2.0
        gv[0] = v[1] - v[0]
        gt[0] = t[1] - t[0]
        gv[-1] = v[-1] - v[-2]
        gt[-1] = t[-1] - t[-2]
        a = gv / gt
        bad = np.zeros(size, dtype=bool)
        bad[1:-1] = a[1:-1] > 25
        if bad.any():
            held = a.copy()
            held[1:][bad[1:]] = a[:-1][bad[1:]]
            a = held
        w = a * third
        lap = out[start : start + size]
        if size == 2:
            lap[:] = w[0] + w[1]
            continue
        lap[1:-1] = (w[:-2] + w[1:-1]) + w[2:]
        lap[0] = w[0] + w[1]
        lap[-1] = w[-2] + w[-1]
    return _canonical(out)


# fdlibm's atan (s_atan.c): the reduction constants and the polynomial. Only
# + - * / on doubles, so numpy and the native decoder compute the same bits
# on every CPU (libm's atan2 differs between platforms and numpy's SIMD loops).
_ATAN_HI = (
    4.63647609000806093515e-01,
    7.85398163397448278999e-01,
    9.82793723247329054082e-01,
    1.57079632679489655800e00,
)
_ATAN_LO = (
    2.26987774529616870924e-17,
    3.06161699786838301793e-17,
    1.39033110312309984516e-17,
    6.12323399573676603587e-17,
)
_ATAN_T = (
    3.33333333333329318027e-01,
    -1.99999999998764832476e-01,
    1.42857142725034663711e-01,
    -1.11111104054623557880e-01,
    9.09088713343650656196e-02,
    -7.69187620504482999495e-02,
    6.66107313738753120669e-02,
    -5.83357013379057348645e-02,
    4.97687799461593236017e-02,
    -3.65315727442169155270e-02,
    1.62858201153657823623e-02,
)
_PI = 3.14159265358979311600e00
_PI_LO = 1.22464679914735317720e-16
_TWO_PI = 2.0 * _PI
_EPS = float(np.finfo(np.float64).eps)


def _atan_abs(t: np.ndarray) -> np.ndarray:
    """``atan(t)`` for ``t >= 0`` (fdlibm's reduction and polynomial; NaN stays NaN)."""
    a = _ATAN_T
    with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
        x = np.where(
            t < 0.6875,
            (2.0 * t - 1.0) / (2.0 + t),
            np.where(
                t < 1.1875,
                (t - 1.0) / (t + 1.0),
                np.where(t < 2.4375, (t - 1.5) / (1.0 + 1.5 * t), -1.0 / t),
            ),
        )
        x = np.where(t < 0.4375, t, x)
        z = x * x
        w = z * z
        s1 = z * (a[0] + w * (a[2] + w * (a[4] + w * (a[6] + w * (a[8] + w * a[10])))))
        s2 = w * (a[1] + w * (a[3] + w * (a[5] + w * (a[7] + w * a[9]))))
        poly = x * (s1 + s2)
        band = np.where(t < 0.6875, 0, np.where(t < 1.1875, 1, np.where(t < 2.4375, 2, 3)))
        hi = np.asarray(_ATAN_HI)[band]
        lo = np.asarray(_ATAN_LO)[band]
        reduced = hi - ((poly - lo) - x)
        return np.where(t < 0.4375, x - poly, reduced)


def _atan2(y: np.ndarray, x: np.ndarray) -> np.ndarray:
    """``atan2(y, x)`` from :func:`_atan_abs` and fdlibm's quadrant rules."""
    with np.errstate(divide="ignore", invalid="ignore"):
        z = _atan_abs(np.abs(y / x))
    neg_y = np.signbit(y)
    out = np.where(neg_y, -z, z)
    left = np.signbit(x)
    out = np.where(left & ~neg_y, _PI - (z - _PI_LO), out)
    return np.where(left & neg_y, (z - _PI_LO) - _PI, out)


def _unwrap(theta: np.ndarray) -> np.ndarray:
    """``numpy.unwrap(theta)`` (period 2*pi) with the remainder spelled out (``fmod`` is exact)."""
    dd = theta[1:] - theta[:-1]
    shifted = dd + _PI
    mod = np.fmod(shifted, _TWO_PI)
    mod = np.where(mod < 0, mod + _TWO_PI, mod)
    mod = np.where(mod == 0, 0.0, mod)
    ddmod = mod - _PI
    ddmod = np.where((ddmod == -_PI) & (dd > 0), _PI, ddmod)
    correction = np.where(np.abs(dd) < _PI, 0.0, ddmod - dd)
    out = theta.copy()
    out[1:] = theta[1:] + np.cumsum(correction)
    return out


def _gradient(f: np.ndarray) -> np.ndarray:
    """``numpy.gradient(f)`` with unit spacing (``f`` has at least two samples)."""
    g = np.empty(f.size, dtype=np.float64)
    g[1:-1] = (f[2:] - f[:-2]) / 2.0
    g[0] = f[1] - f[0]
    g[-1] = f[-1] - f[-2]
    return g


def _hold_above(values: np.ndarray, limit: float) -> np.ndarray:
    """Interior samples with ``|v| > limit`` replaced by the previous sample as it was.

    The pipeline's data matches the previous input sample, not the previous
    replaced one (two jumps in a row keep the first jump).
    """
    bad = np.zeros(values.size, dtype=bool)
    bad[1:-1] = np.abs(values[1:-1]) > limit
    if not bad.any():
        return values
    out = values.copy()
    out[1:][bad[1:]] = values[:-1][bad[1:]]
    return out


def _moving_sum9(values: np.ndarray) -> np.ndarray:
    """Nine-sample moving average (``values * (1/9)`` summed left to right, clipped at the ends)."""
    w = values * (1.0 / 9.0)
    size = w.size
    out = np.zeros(size, dtype=np.float64)
    for offset in range(-4, 5):
        lo = max(0, -offset)
        hi = min(size, size - offset)
        if lo >= hi:
            continue
        out[lo:hi] = out[lo:hi] + w[lo + offset : hi + offset]
    return out


def _lateral_predict(
    speed: np.ndarray,
    x: np.ndarray,
    other: np.ndarray,
    distance: np.ndarray,
    rows: _Rows,
) -> np.ndarray:
    """The pipeline's lateral (``other`` = y) or vertical (``other`` = z) acceleration.

    Per lap: the heading ``atan2(d other, dx + eps)`` (first sample = second),
    unwrapped, its gradient with jumps above 0.5 held, divided by the
    distance gradient plus 1e-4, times ``(speed / 3.6)**2``; samples above
    150 in magnitude become 0, then a nine-sample moving average. A lap of one
    sample predicts 0.
    """
    out = np.zeros(rows.total, dtype=np.float64)
    for start, size in zip(rows.starts.tolist(), rows.sizes.tolist(), strict=True):
        if size < 2:
            continue
        stop = start + size
        v = speed[start:stop] / 3.6
        theta = _atan2(_gradient(other[start:stop]), _gradient(x[start:stop]) + _EPS)
        theta[0] = theta[1]
        dtheta = _hold_above(_gradient(_unwrap(theta)), 0.5)
        with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
            curvature = dtheta / (_gradient(distance[start:stop]) + 0.0001)
            acc = (v * v) * curvature
        acc = np.where(np.abs(acc) > 150, 0.0, acc)
        out[start:stop] = _moving_sum9(acc)
    return _canonical(out)


# -- encoder -----------------------------------------------------------------------


def _narrow(values: np.ndarray) -> np.ndarray:
    """``values`` (integers) in the smallest signed dtype holding them."""
    if values.size == 0:
        return values.astype(np.int8)
    lo, hi = int(values.min()), int(values.max())
    for dtype in _INT_DTYPES:
        info = np.iinfo(dtype)
        if info.min <= lo and hi <= info.max:
            return values.astype(dtype)
    return values.astype(np.int64)  # pragma: no cover - int64 input always fits


def _narrow_unsigned(values: np.ndarray) -> np.ndarray:
    """``values`` (uint64) in the smallest unsigned dtype holding them."""
    if values.size == 0:
        return values.astype(np.uint8)
    hi = int(values.max())
    for dtype in _UINT_DTYPES:
        if hi <= np.iinfo(dtype).max:
            return values.astype(dtype)
    return values  # pragma: no cover - uint64 input always fits


def _shuffle(arr: np.ndarray) -> bytes:
    """Bytes of ``arr`` with its byte planes grouped (byte shuffle)."""
    width = arr.dtype.itemsize
    raw = np.ascontiguousarray(arr).view(np.uint8)
    if width == 1 or arr.size == 0:
        return raw.tobytes()
    return raw.reshape(-1, width).T.tobytes()


def _unsigned_twins(width: int) -> tuple[np.dtype, np.dtype]:
    """The unsigned and signed integer dtypes of ``width`` bytes."""
    return np.dtype(f"<u{width}"), np.dtype(f"<i{width}")


def _delta_encode(arr: np.ndarray, order: int) -> np.ndarray:
    """Zigzag delta of ``order`` (wrapping in the dtype's width) of an integer array.

    A float64 array is taken as its order keys (:func:`_ordered`) first.
    Returns the unsigned array of the same width that the buffer stores.
    """
    if arr.dtype.kind == "f":
        arr = _ordered(arr)
    width = arr.dtype.itemsize
    unsigned, signed = _unsigned_twins(width)
    out = np.ascontiguousarray(arr).view(unsigned)
    for _ in range(order):
        out = np.diff(out, prepend=unsigned.type(0))
    s = out.view(signed)
    return ((s << 1) ^ (s >> (8 * width - 1))).view(unsigned)


def _delta_decode(coded: np.ndarray, dtype: np.dtype, order: int) -> np.ndarray:
    """Inverse of :func:`_delta_encode`: ``coded`` (unsigned, the dtype's width) -> ``dtype``."""
    unsigned, _signed = _unsigned_twins(dtype.itemsize)
    one = unsigned.type(1)
    values = (coded >> one) ^ (unsigned.type(0) - (coded & one))
    for _ in range(order):
        values = np.cumsum(values, dtype=unsigned)
    if dtype.kind == "f":
        return _from_ordered(values.view(np.int64))
    return values.view(dtype)


def _zstd3_size(data: bytes) -> int:
    """The encoder's size estimate: zstd level 3 of ``data``."""
    return len(_zstd_compress_level(data, 3))


def _coded(arr: np.ndarray, deltas: bool) -> tuple[bytes, int, int]:
    """``(stored bytes, delta order, estimated size)`` of a buffer.

    With ``deltas``, an integer or float64 buffer of two or more values takes
    the zigzag delta of order 1 or 2 that compresses smallest, or none.
    """
    data = _shuffle(arr)
    if not (
        deltas
        and "deltas" in _ENCODER_PARTS
        and arr.size >= 2
        and (arr.dtype.kind in "iu" or arr.dtype == np.float64)
    ):
        return data, 0, -1
    best = (data, 0, _zstd3_size(data))
    for order in _DELTA_ORDERS:
        trial = _shuffle(_delta_encode(arr, order))
        size = _zstd3_size(trial)
        if size < best[2]:
            best = (trial, order, size)
    return best


class _Body:
    """Collects the 8-aligned buffers of the body."""

    def __init__(self) -> None:
        self.chunks: list[bytes] = []
        self.size = 0

    def add(self, arr: np.ndarray, deltas: bool = False) -> list[Any]:
        """Append ``arr`` (shuffled); returns its descriptor ``[dtype, offset, count]``.

        With ``deltas`` (value buffers), the buffer may be stored as a zigzag
        delta (:func:`_coded`); its order is then the fourth element.
        """
        return self.put(arr, *_coded(arr, deltas)[:2])

    def put(self, arr: np.ndarray, data: bytes, order: int) -> list[Any]:
        """Append ``data``, the stored bytes of ``arr`` (from :func:`_coded`)."""
        descriptor = [arr.dtype.str, self.size, int(arr.size)]
        if order:
            descriptor.append(order)
        self.chunks.append(data)
        self.size += len(data)
        pad = -self.size % 8
        if pad:
            self.chunks.append(b"\0" * pad)
            self.size += pad
        return descriptor

    def view(self) -> memoryview:
        """The body written so far (the encoder's round-trip checks)."""
        return memoryview(b"".join(self.chunks))

    def adopt(self, trial: _Body, descriptor: dict[str, Any]) -> dict[str, Any]:
        """Append the buffers of ``trial`` and move ``descriptor`` (written for it) behind them.

        Every buffer ends on a multiple of 8, so the bytes and the descriptor
        equal those of encoding the column into this body directly.
        """
        _shift_buffers(descriptor, self.size)
        self.chunks += trial.chunks
        self.size += trial.size
        return descriptor


def _shift_buffers(descriptor: dict[str, Any], base: int) -> None:
    """Add ``base`` to the offset of every ``[dtype, offset, count]`` in ``descriptor``."""
    for value in descriptor.values():
        if isinstance(value, dict):
            _shift_buffers(value, base)
        elif isinstance(value, list):
            value[1] += base


def _decimal_scale(values: np.ndarray) -> int | None:
    """The smallest ``k`` (0-6) with ``values == round(values * 10**k) / 10**k`` bitwise."""
    if values.size == 0 or not np.isfinite(values).all() or np.signbit(values[values == 0]).any():
        return None
    for k in range(7):
        scale = 10.0**k
        ints = np.round(values * scale)
        if np.abs(ints).max() >= _EXACT_INT_LIMIT:
            return None
        if np.array_equal((ints / scale).view(np.int64), values.view(np.int64)):
            return k
    return None


def _whole(values: np.ndarray) -> np.ndarray:
    """Samples ``split`` stores as integers: finite, whole, ``|v| < 2**31``, not ``-0.0``."""
    whole = np.isfinite(values) & (values == np.trunc(values)) & (np.abs(values) < 2**31)
    whole &= ~((values == 0) & np.signbit(values))
    return whole


def _encode_float(values: np.ndarray, body: _Body) -> dict[str, Any]:
    """Value-encoding descriptor of a float64 array (``dec``, ``split`` or ``f64``)."""
    k = _decimal_scale(values)
    if k is not None:
        ints = np.round(values * 10.0**k).astype(np.int64)
        deltas = np.diff(ints, prepend=np.int64(0))
        plain, delta = _narrow(ints), _narrow(deltas)
        if "dec" in _ENCODER_PARTS:  # plain or delta integers, whichever is smaller
            plain_coded, delta_coded = _coded(plain, True), _coded(delta, True)
            if plain_coded[2] < 0:
                plain_coded = (*plain_coded[:2], _zstd3_size(plain_coded[0]))
                delta_coded = (*delta_coded[:2], _zstd3_size(delta_coded[0]))
            use_delta = delta_coded[2] < plain_coded[2]
            chosen, coded = (delta, delta_coded) if use_delta else (plain, plain_coded)
            return {"enc": "dec", "k": k, "delta": use_delta, "buf": body.put(chosen, *coded[:2])}
        use_delta = delta.dtype.itemsize < plain.dtype.itemsize or bool(np.all(deltas[1:] >= 0))
        return {
            "enc": "dec",
            "k": k,
            "delta": use_delta,
            "buf": body.add(delta if use_delta else plain, deltas=True),
        }
    whole = _whole(values)
    if whole.any():
        return {
            "enc": "split",
            "mask": body.add(np.packbits(whole)),
            "ints": body.add(_narrow(values[whole].astype(np.int64)), deltas=True),
            "rest": body.add(values[~whole], deltas=True),
        }
    return {"enc": "f64", "buf": body.add(values, deltas=True)}


def _ahead_pairs(
    codes: np.ndarray, time: np.ndarray, distance: np.ndarray, anchors: _Anchors
) -> tuple[np.ndarray, np.ndarray]:
    """Car rows ``ahead`` predicts and the previous car row of each, in row order.

    A car row with a previous car row in its lap, the same driver ahead (a
    code, not null), a later ``time`` and finite ``distance`` at both.
    """
    rows = np.flatnonzero(anchors.mask & anchors.has_before)
    prev = anchors.before[rows]
    with np.errstate(invalid="ignore"):
        ok = (codes[rows] == codes[prev]) & (codes[rows] >= 0) & (time[rows] > time[prev])
    ok &= np.isfinite(distance[rows]) & np.isfinite(distance[prev])
    return rows[ok], prev[ok]


def _ahead_increments(
    speeds: np.ndarray, time: np.ndarray, rows: np.ndarray, prev: np.ndarray
) -> np.ndarray:
    """``v / 3.6 * dt`` of each ``ahead`` row (``v`` the stored whole km/h, as float64)."""
    return speeds.astype(np.float64) / 3.6 * (time[rows] - time[prev])


def _ahead_decode(
    values: np.ndarray,
    rows: np.ndarray,
    prev: np.ndarray,
    increments: np.ndarray,
    distance: np.ndarray,
    zigzag: np.ndarray,
) -> None:
    """Fill ``values[rows]`` in row order: ``((d[p] + D[p]) + inc) - D[i]``, then the residual.

    Each row reads the decoded value of its previous car row, which is either
    stored or predicted before it (Python floats are IEEE doubles).
    """
    if rows.size == 0:
        return
    native = _json_utils.NATIVE_TEL_AHEAD
    if native is not None:
        native(
            values,
            np.ascontiguousarray(rows, dtype=np.int64),
            np.ascontiguousarray(prev, dtype=np.int64),
            np.ascontiguousarray(increments, dtype=np.float64),
            np.ascontiguousarray(distance, dtype=np.float64),
            np.ascontiguousarray(zigzag, dtype=np.uint64),
        )
        return
    out = values.tolist()
    dist = distance.tolist()
    for row, before, inc, zz in zip(
        rows.tolist(), prev.tolist(), increments.tolist(), zigzag.tolist(), strict=True
    ):
        predicted = ((out[before] + dist[before]) + inc) - dist[row]
        if math.isnan(predicted):
            predicted = 0.0
        out[row] = _move_ulps(predicted, zz) if zz else predicted
    values[rows] = [out[row] for row in rows.tolist()]


def _encode_ahead(
    values: np.ndarray, anchors: _Anchors, context: _DecodeContext
) -> tuple[_Body, dict[str, Any]] | None:
    """``ahead`` encoding of the car rows of ``DistanceToDriverAhead``, or None without its inputs.

    fastf1's ``DistanceToDriverAhead`` plus the own ``distance`` grows, between
    two car rows with the same driver ahead, by the other car's whole km/h
    speed times the time step. Stored: that speed per predicted row
    (integers), the ULP residuals, and the other car rows as values.
    """
    codes = context.ints.get(_AHEAD_CODES)
    distance = context.decoded.get("distance")
    time = context.decoded.get("time")
    if codes is None or distance is None or time is None:
        return None
    rows, prev = _ahead_pairs(codes, time, distance, anchors)
    d, dist = values, distance
    with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
        speed = np.rint(
            ((d[rows] + dist[rows]) - (d[prev] + dist[prev])) * 3.6 / (time[rows] - time[prev])
        )
    speed = np.where(np.isfinite(speed) & (np.abs(speed) < 2**31), speed, 0.0).astype(np.int64)
    increments = _ahead_increments(speed, time, rows, prev)
    with np.errstate(invalid="ignore", over="ignore"):
        predicted = _canonical(((d[prev] + dist[prev]) + increments) - dist[rows])
    rest = anchors.mask.copy()
    rest[rows] = False
    trial = _Body()
    descriptor: dict[str, Any] = {
        "enc": "ahead",
        "codes": _AHEAD_CODES,
        "distance": "distance",
        "time": "time",
        "rest": _encode_float(values[rest], trial),
        "v": trial.add(_narrow(speed), deltas=True),
        "res": trial.add(_narrow_unsigned(_residuals(d[rows], predicted))),
    }
    return trial, descriptor


def _encode_anchor_part(
    key: str, values: np.ndarray, anchors: _Anchors, context: _DecodeContext, body: _Body
) -> dict[str, Any]:
    """The car rows of an ``interp``/``lerp`` column: values, or ``ahead`` when smaller."""
    plain_trial = _Body()
    plain = _encode_float(values[anchors.mask], plain_trial)
    if key != _AHEAD_CHANNEL or "ahead" not in _ENCODER_PARTS:
        return body.adopt(plain_trial, plain)
    ahead = _encode_ahead(values, anchors, context)
    if ahead is None or _zstd3_size(b"".join(ahead[0].chunks)) >= _zstd3_size(
        b"".join(plain_trial.chunks)
    ):
        return body.adopt(plain_trial, plain)
    return body.adopt(*ahead)


def _encode_between_anchors(
    key: str,
    values: np.ndarray,
    context: _DecodeContext,
    anchors: _Anchors,
    predicted_rows: np.ndarray,
    predicted: np.ndarray,
    descriptor: dict[str, Any],
    body: _Body,
) -> None:
    """``lerp``/``interp`` parts: the anchor rows, the other unpredicted rows, the residuals."""
    rest = np.ones(values.size, dtype=bool)
    rest[anchors.mask] = False
    rest[predicted_rows] = False
    descriptor["anchor"] = _encode_anchor_part(key, values, anchors, context, body)
    descriptor["rest"] = _encode_float(values[rest], body)
    descriptor["res"] = body.add(_narrow_unsigned(_residuals(values[predicted_rows], predicted)))


def _encode_predicted(
    enc: str,
    refs: dict[str, str],
    values: np.ndarray,
    context: _DecodeContext,
    body: _Body,
    key: str = "",
) -> dict[str, Any] | None:
    """Descriptor of a predicted column, or None when its references are missing."""
    decoded, rows, anchors = context.decoded, context.rows, context.anchors
    if rows is None or any(name not in decoded for name in refs.values()):
        return None
    descriptor: dict[str, Any] = {"enc": enc, **refs}
    if enc == "interp":
        if anchors is None or context.starts is None:
            return None
        dates = context.dates(decoded[refs["time"]])
        interp_rows, j0, j1 = _interp_rows(anchors)
        predicted = _interp_predict(dates, values, interp_rows, j0, j1)
        _encode_between_anchors(
            key, values, context, anchors, interp_rows, predicted, descriptor, body
        )
    elif enc == "lerp":
        if anchors is None:
            return None
        ref = decoded[refs["ref"]]
        lerp_rows, j0, j1 = _lerp_rows(ref, anchors)
        predicted = _lerp_predict(ref, values, lerp_rows, j0, j1)
        _encode_between_anchors(
            key, values, context, anchors, lerp_rows, predicted, descriptor, body
        )
    elif enc == "spline":
        if context.starts is None:
            return None
        dates = context.dates(decoded[refs["time"]])
        whole = _whole(values)
        targets = np.flatnonzero(~whole)
        predicted = _spline_predict(dates, values, whole, targets, rows)
        mask, field = np.packbits(whole), None
        if "xor" in _ENCODER_PARTS:  # the mask XOR a mask the decoder knows, when smaller
            size = _zstd3_size(mask.tobytes())
            others: list[tuple[np.ndarray | None, tuple[str, Any]]] = [
                (None if anchors is None else ~anchors.mask, ("xor_cars", True))
            ]
            if key != _MASK_XOR_REF:
                others.append((context.masks.get(_MASK_XOR_REF), ("xor", _MASK_XOR_REF)))
            for other, choice in others:
                if other is None or other.size != whole.size:
                    continue
                xored = np.packbits(whole ^ other)
                xored_size = _zstd3_size(xored.tobytes())
                if xored_size < size:
                    mask, field, size = xored, choice, xored_size
        if field is not None:
            descriptor[field[0]] = field[1]
        residuals = _narrow_unsigned(_residuals(values[targets], predicted))
        if key in _PAD_AXES and context.pads is not None:  # the pad rows, when smaller
            pads = context.pad_points({"pad": True, "key": key}, decoded[refs["time"]])
            if pads is not None and (pads[0].any() or pads[3].any()):
                padded = _spline_predict(dates, values, whole, targets, rows, pads)
                padded = _narrow_unsigned(_residuals(values[targets], padded))
                if _zstd3_size(_shuffle(padded)) < _zstd3_size(_shuffle(residuals)):
                    residuals = padded
                    descriptor["pad"] = True
        descriptor["mask"] = body.add(mask)
        descriptor["ints"] = body.add(_narrow(values[whole].astype(np.int64)), deltas=True)
        descriptor["res"] = body.add(residuals)
    elif enc in ("integ", "integs"):
        if anchors is None or (enc == "integs" and context.starts is None):
            return None
        integ_rows, prev, increments = _integ_increments(
            decoded[refs["speed"]], decoded[refs["time"]], anchors
        )
        predicted = _integ_predict_sequential(values, integ_rows, prev, increments)
        rest = np.ones(rows.total, dtype=bool)
        rest[integ_rows] = False
        if enc == "integs":  # the position rows: fastf1's quadratic spline over the car rows
            rest[~anchors.mask] = False
            targets = np.flatnonzero(~anchors.mask)
            time = decoded[refs["time"]]
            dates = context.dates(time)
            between = _spline_predict(dates, values, anchors.mask, targets, rows)
            spl = _narrow_unsigned(_residuals(values[targets], between))
            if context.pads is not None:  # the car pad rows, when smaller
                pads = context.pad_points({"pad": True}, time, values)
                if pads is not None and (pads[0].any() or pads[3].any()):
                    padded = _spline_predict(dates, values, anchors.mask, targets, rows, pads)
                    padded = _narrow_unsigned(_residuals(values[targets], padded))
                    if _zstd3_size(_shuffle(padded)) < _zstd3_size(_shuffle(spl)):
                        spl = padded
                        descriptor["pad"] = True
            descriptor["spl"] = body.add(spl)
        descriptor["rest"] = _encode_float(values[rest], body)
        descriptor["res"] = body.add(_narrow_unsigned(_residuals(values[integ_rows], predicted)))
    elif enc == "ratio":
        numerator = decoded[refs["of"]]
        divisors = np.array(
            [
                _best_divisor(numerator[start : start + size], values[start : start + size])
                for start, size in zip(rows.starts.tolist(), rows.sizes.tolist(), strict=True)
            ],
            dtype=np.float64,
        )
        predicted = _ratio_predict(numerator, divisors, rows)
        descriptor["div"] = body.add(divisors)
        descriptor["res"] = body.add(_narrow_unsigned(_residuals(values, predicted)))
    elif enc == "accx":
        predicted = _accx_predict(decoded[refs["speed"]], decoded[refs["time"]], rows)
        descriptor["res"] = body.add(_narrow_unsigned(_residuals(values, predicted)))
    elif enc == "lat":
        predicted = _lateral_predict(
            decoded[refs["speed"]],
            decoded[refs["x"]],
            decoded[refs["other"]],
            decoded[refs["distance"]],
            rows,
        )
        descriptor["res"] = body.add(_narrow_unsigned(_residuals(values, predicted)))
    else:  # pragma: no cover - _PREDICTED names known encodings only
        return None
    return descriptor


def _encode_smallest(
    key: str, values: np.ndarray, context: _DecodeContext, body: _Body, predict: bool
) -> dict[str, Any]:
    """The smallest of the channel's candidate encodings (zstd -3 of each one's buffers)."""
    candidates: list[tuple[str, dict[str, str]] | None] = [None]
    if predict:
        candidates = [*_PREDICTED[key], None]
    best: tuple[int, _Body, dict[str, Any]] | None = None
    if len(candidates) > 1:
        for candidate in candidates:
            trial = _Body()
            if candidate is None:
                descriptor = _encode_float(values, trial)
            else:
                descriptor = _encode_predicted(*candidate, values, context, trial, key)
                if descriptor is None:
                    continue
            size = len(_zstd_compress_level(b"".join(trial.chunks), 3))
            if best is None or size < best[0]:
                best = (size, trial, descriptor)
    if best is not None:  # the winner's buffers as they are: no second prediction
        return body.adopt(best[1], best[2])
    return _encode_float(values, body)


def _best_divisor(numerator: np.ndarray, values: np.ndarray) -> float:
    """The ``D`` for which ``numerator / D`` lands on most samples of ``values`` exactly."""
    usable = np.isfinite(numerator) & np.isfinite(values) & (values != 0) & (numerator != 0)
    if not usable.any():
        return 1.0
    centre = float(np.median(numerator[usable] / values[usable]))
    if not np.isfinite(centre) or centre == 0:
        return 1.0
    candidates = [centre]
    lo = hi = centre
    for _ in range(4):
        lo = float(np.nextafter(lo, -np.inf))
        hi = float(np.nextafter(hi, np.inf))
        candidates += [lo, hi]
    best, best_score = centre, -1
    for candidate in candidates:
        score = int(np.count_nonzero((numerator / candidate) == values))
        if score > best_score:
            best, best_score = candidate, score
    return best


# Car rows a false one may hide: when ``distance`` integrates from the last car
# row to a later candidate exactly, the candidates between are position rows.
_CAR_ROW_LOOKAHEAD = 4


def _drop_false_car_rows(
    mask: np.ndarray, time: np.ndarray, speed: np.ndarray, distance: np.ndarray, rows: _Rows
) -> np.ndarray:
    """Encoder: ``mask`` without the position rows whose car channels are whole by chance.

    fastf1 interpolates ``rpm``/``speed``/``throttle`` at the position rows; where
    all three are flat (a steady speed at full throttle), the interpolated
    values are whole and the row looks like a car row. Such a row breaks the
    ``integ`` chain of ``distance`` (fastf1 integrated over the car rows only)
    and adds a wrong point to the ``integs`` spline. A candidate is dropped when
    ``distance`` integrates exactly from the last kept car row to one of the
    next :data:`_CAR_ROW_LOOKAHEAD` candidates, skipping it. The mask is stored
    in the file and both decoders read it, so any mask decodes exactly; this
    only makes the predictions fit (format unchanged).
    """
    out = mask.copy()
    t, v, d = time.tolist(), speed.tolist(), distance.tolist()

    def integrates(j: int, i: int) -> bool:
        # the ``integ`` prediction, in its order of operations (IEEE doubles)
        return d[j] + v[i] / 3.6 * (t[i] - t[j]) == d[i]

    for start, stop in zip(rows.starts.tolist(), rows.ends.tolist(), strict=True):
        candidates = (start + np.flatnonzero(mask[start:stop])).tolist()
        if len(candidates) < 3:
            continue
        last, k = candidates[0], 1
        while k < len(candidates):
            row = candidates[k]
            if not integrates(last, row):
                ahead = candidates[k + 1 : k + 1 + _CAR_ROW_LOOKAHEAD]
                skip = next((m for m, later in enumerate(ahead) if integrates(last, later)), None)
                if skip is not None:
                    out[candidates[k : k + skip + 1]] = False
                    k += skip + 1
                    row = candidates[k]
            last = row
            k += 1
    return out


def _column_layout(
    lap_entries: list[dict[str, Any]], columns: dict[tuple[str, str], list[np.ndarray]]
) -> tuple[_Rows | None, set[str]]:
    """The row layout (every lap's ``time`` samples) and the float64 channels aligned to it."""
    sizes: list[int] = []
    for entry in lap_entries:
        spec = entry["arrays"].get("time")
        if spec is None or spec[0] != "f8":
            return None, set()
        sizes.append(spec[1])
    aligned = {
        key
        for (key, kind) in columns
        if kind == "f8"
        and all(entry["arrays"].get(key) == ["f8", size] for entry, size in zip(lap_entries, sizes))
    }
    return _Rows(sizes), aligned


def _aligned_codes(
    lap_entries: list[dict[str, Any]],
    columns: dict[tuple[str, str], list[np.ndarray]],
    rows: _Rows | None,
) -> set[str]:
    """The ``dict`` channels (``DriverAhead`` codes) with every lap's length equal to its ``time``."""
    if rows is None:
        return set()
    sizes = rows.sizes.tolist()
    return {
        key
        for (key, kind) in columns
        if kind == "dict"
        and all(
            entry["arrays"].get(key) == ["dict", size] for entry, size in zip(lap_entries, sizes)
        )
    }


def encode_driver_file(
    laps: dict[int, dict[str, Any]],
    *,
    level: int = 19,
    neighbours: dict[int, dict[str, Any]] | None = None,
) -> bytes:
    """Encode one driver's laps into a ``tel.v3.bin`` file.

    Args:
        laps: Lap number -> the lap's ``tel`` mapping as
            :func:`~tif1.core_utils.json_utils.decode_telemetry_payload`
            returns it (numpy arrays, ``DictionaryChannel``, lists, scalars).
        level: zstd compression level.
        neighbours: Other laps of the driver (lap number -> ``tel``), for the
            pad rows of the laps at the file's borders: the lap before the
            first and the lap after the last (other laps are ignored). The
            header records which of the two were given (``neighbours``), so
            a resumed run can tell whether a file is still what a fresh run
            writes.

    Returns:
        The file bytes. Decoding them gives back ``laps`` exactly (verified per
        column; a column that would not round-trip is stored raw).
    """
    lap_entries: list[dict[str, Any]] = []
    # (channel, dtype) -> list of (lap index, array)
    columns: dict[tuple[str, str], list[np.ndarray]] = {}
    for lap_num in sorted(laps):
        tel = laps[lap_num]
        entry: dict[str, Any] = {"lap": int(lap_num), "keys": list(tel)}
        json_values: dict[str, Any] = {}
        categories: dict[str, list[str]] = {}
        arrays: dict[str, list[Any]] = {}
        for key, value in tel.items():
            if isinstance(value, np.ndarray) and value.ndim == 1 and value.dtype.kind in "if":
                kind = "i8" if value.dtype.kind == "i" else "f8"
                if value.dtype not in (np.dtype(np.int64), np.dtype(np.float64)):
                    json_values[key] = value.tolist()  # pragma: no cover - not a decoder dtype
                    continue
                columns.setdefault((key, kind), []).append(value)
                arrays[key] = [kind, int(value.size)]
            elif isinstance(value, DictionaryChannel):
                codes = np.asarray(value.codes)
                columns.setdefault((key, "dict"), []).append(codes.astype(np.int64))
                arrays[key] = ["dict", int(codes.size)]
                categories[key] = list(value.categories)
            else:
                json_values[key] = value
        entry["arrays"] = arrays
        if json_values:
            entry["json"] = json_values
        if categories:
            entry["cats"] = categories
        lap_entries.append(entry)

    concatenated = {
        ref: np.concatenate(parts) if parts else np.empty(0) for ref, parts in columns.items()
    }
    rows, aligned = _column_layout(lap_entries, columns)
    aligned_ints = _aligned_codes(lap_entries, columns, rows)
    body = _Body()
    header: dict[str, Any] = {"version": FORMAT_VERSION, "laps": lap_entries}
    anchors: _Anchors | None = None
    starts: np.ndarray | None = None
    pads: _Pads | None = None
    if neighbours is not None and lap_entries:
        first, last = lap_entries[0]["lap"], lap_entries[-1]["lap"]
        header["neighbours"] = [
            first - 1 if first - 1 in neighbours else None,
            last + 1 if last + 1 in neighbours else None,
        ]
    if rows is not None and all(name in aligned for name in _ANCHOR_CHANNELS):
        mask = np.ones(rows.total, dtype=bool)
        for name in _ANCHOR_CHANNELS:
            mask &= _whole(concatenated[(name, "f8")])
        if all(name in aligned for name in ("time", "speed", "distance")):
            mask = _drop_false_car_rows(
                mask,
                concatenated[("time", "f8")],
                concatenated[("speed", "f8")],
                concatenated[("distance", "f8")],
                rows,
            )
        anchors = _Anchors(mask, rows)
        header["anchors"] = body.add(np.packbits(mask))
        if "time" in aligned:
            time, rpm = concatenated[("time", "f8")], concatenated[("rpm", "f8")]
            ties = _lap_start_ties(time, rpm, anchors, rows)
            if all(name in aligned for name in _PAD_CHANNELS):
                numbers = [entry["lap"] for entry in lap_entries]
                if "pads" in _ENCODER_PARTS:
                    around = {int(lap): tel for lap, tel in (neighbours or {}).items()}
                    around.update({int(lap): tel for lap, tel in laps.items()})
                    pads = _find_pads(numbers, around)
                if "start_tie" not in _ENCODER_PARTS:
                    ties = [tied[:1] for tied in ties]
                channels = {name: concatenated[(name, "f8")] for name in _PAD_CHANNELS}
                starts = _choose_lap_starts(ties, channels, anchors, rows, pads)
            else:
                starts = np.array([_DATE_BASE + int(t[0]) for t in ties], dtype=np.int64)
            header["dates"] = body.add(starts)

    predicted_keys = [
        key for key in _PREDICTED if rows is not None and key in aligned and key not in ("time",)
    ]
    order = [ref for ref in concatenated if not (ref[1] == "f8" and ref[0] in predicted_keys)]
    order += [(key, "f8") for key in predicted_keys]
    context = _DecodeContext(rows, anchors, {}, starts)
    if pads is not None and pads.flags.any():
        context.pads = pads
    column_entries: list[dict[str, Any]] = []
    for key, kind in order:
        values = concatenated[(key, kind)]
        descriptor: dict[str, Any]
        if kind == "f8":
            descriptor = _encode_smallest(key, values, context, body, key in predicted_keys)
            descriptor["key"] = key  # the decoder keeps a ``spline`` column's mask by its key
            if not np.array_equal(
                _decode_column(descriptor, body.view(), values.size, context).view(np.int64),
                values.view(np.int64),
            ):  # pragma: no cover - the encodings are exact by construction
                descriptor = {"enc": "f64", "buf": body.add(values)}
                context.masks.pop(key, None)
            if key in aligned:
                context.decoded[key] = values
        else:
            descriptor = {"enc": "int", "buf": body.add(_narrow(values), deltas=True)}
            if key in aligned_ints:
                context.ints[key] = values
        descriptor["key"] = key
        descriptor["kind"] = kind
        column_entries.append(descriptor)
    header["columns"] = column_entries
    if context.pads is not None:  # only the sides a column takes
        padded = {column["key"] for column in column_entries if column.get("pad") is True}
        sides = (_PAD_POS_BEFORE, _PAD_POS_AFTER) if padded & set(_PAD_AXES) else ()
        if "distance" in padded:
            sides += (_PAD_CAR_BEFORE, _PAD_CAR_AFTER)
        context.pads.keep(sides)
        if context.pads.flags.any():
            flags, vals = context.pads.write()
            header["pads"] = {"flags": body.add(flags), "vals": body.add(_narrow(vals))}

    head_bytes = codec.dumps(header)
    head = _HEADER_SIZE.pack(len(head_bytes)) + head_bytes
    head += b"\0" * (-len(head) % 8)
    raw = head + b"".join(body.chunks)
    compressed = _zstd_compress_level(raw, level)
    return MAGIC + _RAW_SIZE.pack(len(raw)) + compressed


def _zstd_compress_level(raw: bytes, level: int) -> bytes:
    """``raw`` as one zstd frame at ``level`` (stdlib ``compression.zstd`` or ``zstandard``)."""
    if sys.version_info >= (3, 14):  # pragma: no cover - interpreter dependent
        try:
            from compression import zstd

            return zstd.compress(raw, level=level)
        except ImportError:  # interpreter built without libzstd
            pass
    try:
        import zstandard
    except ImportError as e:  # pragma: no cover - zstd is a dependency
        raise ColumnarFormatError("no zstd binding available") from e
    return zstandard.ZstdCompressor(level=level).compress(raw)


# -- decoder -----------------------------------------------------------------------


class _DecodeContext:
    """What a predicted column reads: the row layout, the anchors, the decoded channels.

    ``starts`` are the laps' start dates (int64 ns) of ``interp``; the rows'
    float64 dates are computed once from the decoded ``time``. ``ints`` holds
    the row-aligned ``dict`` codes (``ahead``), ``masks`` the whole-sample
    mask of each decoded ``spline`` column (``xor``).
    """

    def __init__(
        self,
        rows: _Rows | None,
        anchors: _Anchors | None,
        decoded: dict[str, np.ndarray],
        starts: np.ndarray | None = None,
    ) -> None:
        self.rows = rows
        self.anchors = anchors
        self.decoded = decoded
        self.starts = starts
        self.ints: dict[str, np.ndarray] = {}
        self.masks: dict[str, np.ndarray] = {}
        self.pads: _Pads | None = None
        self._dates: tuple[np.ndarray, np.ndarray] | None = None

    def dates(self, time: np.ndarray) -> np.ndarray:
        """float64 nanosecond date per row (see :func:`_row_dates`)."""
        if self.starts is None or self.rows is None:
            raise ColumnarFormatError("'interp' column without the lap start dates")
        if self._dates is None or self._dates[0] is not time:
            self._dates = (time, _row_dates(time, self.starts, self.rows))
        return self._dates[1]

    def pad_points(
        self, descriptor: dict[str, Any], time: np.ndarray, distance: np.ndarray | None = None
    ) -> _PadPoints | None:
        """The pad points a ``spline``/``integs`` column takes (``"pad": true``), else None.

        ``distance`` given: the car pads of ``integs``; otherwise the position
        pads of the column's key (``x``, ``y`` or ``z``).
        """
        flag = descriptor.get("pad")
        if flag is None or flag is False:
            return None
        if flag is not True:
            raise ColumnarFormatError("'pad' is not a boolean")
        if self.pads is None or self.starts is None or self.rows is None:
            raise ColumnarFormatError("'pad' column without the pad rows")
        if distance is not None:
            if self.anchors is None:
                raise ColumnarFormatError("'pad' column without the car rows")
            return self.pads.car_points(self.starts, time, distance, self.anchors, self.rows)
        key = descriptor.get("key")
        if key not in _PAD_AXES:
            raise ColumnarFormatError(f"'pad' on the column {key!r}")
        return self.pads.position_points(_PAD_AXES.index(key), self.starts, time, self.rows)

    def channel(self, descriptor: dict[str, Any], role: str, total: int) -> np.ndarray:
        """The decoded reference channel ``descriptor[role]`` (row-aligned)."""
        name = descriptor.get(role)
        values = self.decoded.get(name) if isinstance(name, str) else None
        if values is None or values.size != total:
            raise ColumnarFormatError(f"predicted column without its reference {name!r}")
        return values


def _buffer(descriptor: list[Any], body: memoryview) -> np.ndarray:
    """The array a ``[dtype, offset, count(, order)]`` descriptor names (unshuffled, writable).

    A fourth element is the zigzag delta order (1 or 2) of an integer or
    float64 buffer (:func:`_delta_encode`).
    """
    if len(descriptor) == 4:
        dtype_str, offset, count, order = descriptor
        if type(order) is not int or order not in _DELTA_ORDERS:
            raise ColumnarFormatError(f"unknown delta order {order!r}")
    else:
        dtype_str, offset, count = descriptor
        order = 0
    dtype = np.dtype(dtype_str)
    width = dtype.itemsize
    nbytes = count * width
    if offset < 0 or count < 0 or offset + nbytes > len(body):
        raise ColumnarFormatError("buffer outside the body")
    if order and not (dtype.kind in "iu" or dtype == np.float64):
        raise ColumnarFormatError(f"delta order on a {dtype_str!r} buffer")
    planes = np.frombuffer(body, dtype=np.uint8, count=nbytes, offset=offset)
    stored = _unsigned_twins(width)[0] if order else dtype
    if width == 1:
        values = planes.view(stored).copy()
    else:
        values = planes.reshape(width, count).T.copy().view(stored).reshape(count)
    return _delta_decode(values, dtype, order) if order else values


def _decode_values(descriptor: dict[str, Any], body: memoryview, total: int) -> np.ndarray:
    """A value-encoded column (``int``, ``f64``, ``dec``, ``split``)."""
    enc = descriptor["enc"]
    if enc == "int":
        out = _buffer(descriptor["buf"], body).astype(np.int64)
    elif enc == "f64":
        out = _buffer(descriptor["buf"], body).astype(np.float64, copy=False)
    elif enc == "dec":
        ints = _buffer(descriptor["buf"], body).astype(np.int64)
        if descriptor.get("delta"):
            ints = np.cumsum(ints)
        out = ints / (10.0 ** int(descriptor["k"]))
    elif enc == "split":
        whole = np.unpackbits(_buffer(descriptor["mask"], body), count=total).view(bool)
        out = np.empty(total, dtype=np.float64)
        out[whole] = _buffer(descriptor["ints"], body)
        out[~whole] = _buffer(descriptor["rest"], body)
    else:
        raise ColumnarFormatError(f"unknown column encoding {enc!r}")
    if out.size != total:
        raise ColumnarFormatError("column length does not match its laps")
    return out


def _decode_anchor_part(
    descriptor: dict[str, Any],
    body: memoryview,
    out: np.ndarray,
    anchors: _Anchors,
    context: _DecodeContext,
) -> None:
    """The car rows of an ``interp``/``lerp`` column into ``out``: values or ``ahead``."""
    if descriptor.get("enc") != "ahead":
        out[anchors.mask] = _decode_values(descriptor, body, anchors.count)
        return
    total = out.size
    name = descriptor.get("codes")
    codes = context.ints.get(name) if isinstance(name, str) else None
    if codes is None or codes.size != total:
        raise ColumnarFormatError(f"'ahead' column without its codes {name!r}")
    distance = context.channel(descriptor, "distance", total)
    time = context.channel(descriptor, "time", total)
    rows, prev = _ahead_pairs(codes, time, distance, anchors)
    rest = anchors.mask.copy()
    rest[rows] = False
    out[rest] = _decode_values(descriptor["rest"], body, int(np.count_nonzero(rest)))
    speeds = _buffer(descriptor["v"], body)
    if speeds.size != rows.size or speeds.dtype.kind not in "iu":
        raise ColumnarFormatError("'ahead' speeds do not match their rows")
    zigzag = _residual_buffer(descriptor, body, rows.size)
    increments = _ahead_increments(speeds, time, rows, prev)
    _ahead_decode(out, rows, prev, increments, distance, zigzag)


def _f64(values: np.ndarray) -> np.ndarray:
    """``values`` as a contiguous float64 array (what the native kernels take)."""
    return np.ascontiguousarray(values, dtype=np.float64)


def _lap_sizes(rows: _Rows) -> np.ndarray:
    return np.ascontiguousarray(rows.sizes, dtype=np.int64)


def _residual_buffer(descriptor: dict[str, Any], body: memoryview, count: int) -> np.ndarray:
    zigzag = _buffer(descriptor["res"], body)
    if zigzag.size != count or zigzag.dtype.kind != "u":
        raise ColumnarFormatError("residuals do not match their rows")
    return zigzag


def _decode_column(
    descriptor: dict[str, Any], body: memoryview, total: int, context: _DecodeContext
) -> np.ndarray:
    """One (channel, dtype) column of every lap, concatenated (int64 or float64)."""
    enc = descriptor["enc"]
    if enc in ("int", "f64", "dec", "split"):
        return _decode_values(descriptor, body, total)
    rows = context.rows
    if rows is None or rows.total != total:
        raise ColumnarFormatError(f"{enc!r} column without the row layout")
    anchors = context.anchors
    if enc in ("lerp", "interp"):
        if anchors is None:
            raise ColumnarFormatError(f"{enc!r} column without anchors")
        if enc == "lerp":
            ref = context.channel(descriptor, "ref", total)
            predicted_rows, j0, j1 = _lerp_rows(ref, anchors)
            rest = ~anchors.mask
            rest[predicted_rows] = False
        else:
            dates = context.dates(context.channel(descriptor, "time", total))
            predicted_rows, j0, j1, rest = anchors.between()
        out = np.empty(total, dtype=np.float64)
        _decode_anchor_part(descriptor["anchor"], body, out, anchors, context)
        out[rest] = _decode_values(descriptor["rest"], body, int(np.count_nonzero(rest)))
        zigzag = _residual_buffer(descriptor, body, predicted_rows.size)
        native = _json_utils.NATIVE_TEL_INTERP
        if enc == "interp" and native is not None:
            native(
                out,
                _f64(dates),
                np.ascontiguousarray(predicted_rows, dtype=np.int64),
                np.ascontiguousarray(j0, dtype=np.int64),
                np.ascontiguousarray(j1, dtype=np.int64),
                np.ascontiguousarray(zigzag, dtype=np.uint64),
            )
            return out
        if enc == "lerp":
            predicted = _lerp_predict(ref, out, predicted_rows, j0, j1)
        else:
            predicted = _interp_predict(dates, out, predicted_rows, j0, j1)
        out[predicted_rows] = _apply_residuals(predicted, zigzag)
        return out
    if enc == "spline":
        dates = context.dates(context.channel(descriptor, "time", total))
        whole = np.unpackbits(_buffer(descriptor["mask"], body), count=total).view(bool)
        reference = descriptor.get("xor")
        if reference is not None:
            other = context.masks.get(reference) if isinstance(reference, str) else None
            if other is None or other.size != total:
                raise ColumnarFormatError(f"'spline' mask without its reference {reference!r}")
            whole = whole ^ other
        cars = descriptor.get("xor_cars")
        if cars is not None and cars is not False:
            if cars is not True or anchors is None:
                raise ColumnarFormatError("'spline' mask without the car rows")
            whole = whole ^ ~anchors.mask
        key = descriptor.get("key")
        if isinstance(key, str):
            context.masks[key] = whole
        out = np.empty(total, dtype=np.float64)
        out[whole] = _buffer(descriptor["ints"], body)
        targets = np.flatnonzero(~whole)
        zigzag = _residual_buffer(descriptor, body, targets.size)
        pads = context.pad_points(descriptor, context.channel(descriptor, "time", total))
        predicted = _spline_predict(dates, out, whole, targets, rows, pads)
        out[targets] = _apply_residuals(predicted, zigzag)
        return out
    if enc in ("integ", "integs"):
        if anchors is None:
            raise ColumnarFormatError(f"{enc!r} column without anchors")
        speed = context.channel(descriptor, "speed", total)
        time = context.channel(descriptor, "time", total)
        integ_rows, prev, increments = _integ_increments(speed, time, anchors)
        rest = np.ones(total, dtype=bool)
        rest[integ_rows] = False
        if enc == "integs":
            rest[~anchors.mask] = False
        out = np.empty(total, dtype=np.float64)
        out[rest] = _decode_values(descriptor["rest"], body, int(np.count_nonzero(rest)))
        zigzag = _residual_buffer(descriptor, body, integ_rows.size)
        _integ_decode(out, integ_rows, prev, increments, zigzag)
        if enc == "integs":
            targets = np.flatnonzero(~anchors.mask)
            spl = _buffer(descriptor["spl"], body)
            if spl.size != targets.size or spl.dtype.kind != "u":
                raise ColumnarFormatError("residuals do not match their rows")
            pads = context.pad_points(descriptor, time, out)
            between = _spline_predict(context.dates(time), out, anchors.mask, targets, rows, pads)
            out[targets] = _apply_residuals(between, spl)
        return out
    if enc == "ratio":
        numerator = context.channel(descriptor, "of", total)
        divisors = _buffer(descriptor["div"], body)
        if divisors.dtype != np.float64 or divisors.size != rows.sizes.size:
            raise ColumnarFormatError("'ratio' divisors do not match the laps")
        zigzag = _residual_buffer(descriptor, body, total)
        return _apply_residuals(_ratio_predict(numerator, divisors, rows), zigzag)
    if enc == "accx":
        speed = context.channel(descriptor, "speed", total)
        time = context.channel(descriptor, "time", total)
        zigzag = _residual_buffer(descriptor, body, total)
        native = _json_utils.NATIVE_TEL_ACCX
        if native is not None:
            predicted = native(_f64(speed), _f64(time), _lap_sizes(rows))
        else:
            predicted = _accx_predict(speed, time, rows)
        return _apply_residuals(predicted, zigzag)
    if enc == "lat":
        speed, x, other, distance = (
            context.channel(descriptor, role, total) for role in ("speed", "x", "other", "distance")
        )
        native = _json_utils.NATIVE_TEL_LATERAL
        if native is not None:
            predicted = native(_f64(speed), _f64(x), _f64(other), _f64(distance), _lap_sizes(rows))
        else:
            predicted = _lateral_predict(speed, x, other, distance, rows)
        return _apply_residuals(predicted, _residual_buffer(descriptor, body, total))
    raise ColumnarFormatError(f"unknown column encoding {enc!r}")


def _decompress(blob: bytes | bytearray | memoryview) -> memoryview:
    """The body of a driver file (checks the magic and the size)."""
    data = memoryview(blob)
    head = len(MAGIC) + _RAW_SIZE.size
    if len(data) < head or bytes(data[: len(MAGIC)]) != MAGIC:
        raise ColumnarFormatError("not a tif1 columnar telemetry file (bad magic)")
    (raw_size,) = _RAW_SIZE.unpack_from(data, len(MAGIC))
    from tif1 import cache as _cache  # the zstd binding the cache already selected

    # The per-thread decompressor: files are decoded in several fetch threads
    # at once, and a zstandard decompressor must not be shared (Pergamon Q15).
    decompress = _cache._zstd_decompress_mt
    if decompress is None:  # pragma: no cover - zstd is a dependency
        raise ColumnarFormatError("no zstd binding available")
    try:
        raw = decompress(bytes(data[head:]))
    except Exception as e:
        raise ColumnarFormatError(f"corrupt zstd frame: {e}") from e
    if len(raw) != raw_size:
        raise ColumnarFormatError("decompressed size does not match the header")
    return memoryview(raw)


def decode_driver_file(blob: bytes | bytearray | memoryview) -> dict[int, dict[str, Any]]:
    """Decode a ``tel.v3.bin`` file into lap number -> ``tel`` mapping.

    Each lap's mapping equals what the native telemetry decoder returns for
    that lap's ``_tel.json`` (see the module docstring). With
    ``tif1_native.tel_decode_file`` the whole body is decoded in one call
    with the GIL released, one array per lap and channel; it declines
    (``ValueError``) anything it does not take, and so does a build without
    it: the column-by-column decoder below then runs, where arrays of one
    channel are slices of one per-driver array (disjoint per lap). Both give
    the same values.

    Raises:
        ColumnarFormatError: The bytes are not a valid version-3 file.
    """
    body = _decompress(blob)
    native = _json_utils.NATIVE_TEL_DECODE_FILE
    if native is not None:
        try:
            return native(body, DictionaryChannel)
        except ValueError:
            pass  # a layout the native decoder does not take: the decoder below decides
    try:
        (header_len,) = _HEADER_SIZE.unpack_from(body, 0)
        header = codec.loads(bytes(body[_HEADER_SIZE.size : _HEADER_SIZE.size + header_len]))
        start = _HEADER_SIZE.size + header_len
        start += -start % 8
        buffers = body[start:]
        laps_meta: list[dict[str, Any]] = header["laps"]
        if header.get("version") != FORMAT_VERSION:
            raise ColumnarFormatError(f"unsupported version {header.get('version')!r}")
        if unknown := header.keys() - HEADER_FIELDS:
            raise ColumnarFormatError(f"unknown header fields {sorted(unknown)}")

        # Concatenated columns, then per-lap slices in lap order.
        totals: dict[tuple[str, str], int] = {}
        for entry in laps_meta:
            for key, (kind, size) in entry["arrays"].items():
                totals[(key, kind)] = totals.get((key, kind), 0) + size
        rows = _layout_of(laps_meta)
        anchors = None
        starts = None
        if rows is not None and header.get("anchors") is not None:
            packed = _buffer(header["anchors"], buffers)
            anchors = _Anchors(np.unpackbits(packed, count=rows.total).view(bool), rows)
        if rows is not None and header.get("dates") is not None:
            starts = _buffer(header["dates"], buffers)
            if starts.dtype != np.int64 or starts.size != rows.sizes.size:
                raise ColumnarFormatError("lap start dates do not match the laps")
        context = _DecodeContext(rows, anchors, {}, starts)
        if header.get("pads") is not None:
            if rows is None:
                raise ColumnarFormatError("pad rows without the row layout")
            pad_header = header["pads"]
            context.pads = _Pads.read(
                _buffer(pad_header["flags"], buffers),
                _buffer(pad_header["vals"], buffers),
                int(rows.sizes.size),
            )
        columns: dict[tuple[str, str], np.ndarray] = {}
        for descriptor in header["columns"]:
            ref = (descriptor["key"], descriptor["kind"])
            values = _decode_column(descriptor, buffers, totals.get(ref, 0), context)
            columns[ref] = values
            if ref[1] == "f8" and rows is not None and values.size == rows.total:
                context.decoded[ref[0]] = values
            elif ref[1] == "dict" and rows is not None and values.size == rows.total:
                context.ints[ref[0]] = values
        if columns.keys() != totals.keys():
            raise ColumnarFormatError("columns do not match the laps")

        cursors = dict.fromkeys(columns, 0)
        out: dict[int, dict[str, Any]] = {}
        for entry in laps_meta:
            arrays = entry["arrays"]
            json_values = entry.get("json") or {}
            categories = entry.get("cats") or {}
            tel: dict[str, Any] = {}
            for key in entry["keys"]:
                spec = arrays.get(key)
                if spec is None:
                    tel[key] = json_values[key]
                    continue
                kind, size = spec
                ref = (key, kind)
                pos = cursors[ref]
                cursors[ref] = pos + size
                values = columns[ref][pos : pos + size]
                if kind == "dict":
                    tel[key] = DictionaryChannel(values.astype(np.int32), categories[key])
                else:
                    tel[key] = values
            out[int(entry["lap"])] = tel
    except ColumnarFormatError:
        raise
    except (KeyError, TypeError, ValueError, IndexError, struct.error) as e:
        raise ColumnarFormatError(f"malformed driver file: {e}") from e
    return out


def _layout_of(laps_meta: list[dict[str, Any]]) -> _Rows | None:
    """The row layout of a file (every lap's ``time`` samples), or None without ``time``."""
    sizes: list[int] = []
    for entry in laps_meta:
        spec = entry["arrays"].get("time")
        if spec is None or spec[0] != "f8":
            return None
        sizes.append(int(spec[1]))
    return _Rows(sizes)
