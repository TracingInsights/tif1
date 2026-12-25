"""Paros P11: the ``tel.v3`` parts (``ahead``, buffer deltas, mask XOR) and their decoders."""

from __future__ import annotations

from typing import Any

import meteorjson as orjson
import numpy as np
import pytest

from tif1 import cache as cache_module
from tif1.core_utils import columnar_telemetry as ct
from tif1.core_utils import json_utils
from tif1.core_utils.constants import COLUMNAR_FORMAT_VERSION, columnar_file_name
from tif1.core_utils.json_utils import DictionaryChannel

from .test_columnar_telemetry import _LAP_START_NS, _assert_same_tel, _merged_lap

_KERNELS = [name for name in dir(json_utils) if name.startswith("NATIVE_TEL_")]
_V3_NATIVE = pytest.mark.skipif(
    json_utils.NATIVE_TEL_DECODE_FILE is None or json_utils.NATIVE_TEL_AHEAD is None,
    reason="the installed tif1-native does not read tel.v3",
)


def _ahead_lap(seed: int, n_car: int = 160) -> dict[str, Any]:
    """A merged lap whose ``DistanceToDriverAhead`` follows a car ahead at whole km/h.

    The driver ahead changes mid-lap and is null for a few rows; a NaN
    ``distance``, a repeated ``time`` and an integer channel that grows
    quadratically (a delta of order 2 is the smallest) are in there too.
    """
    lap = _merged_lap(seed, n_car)
    rng = np.random.default_rng(seed + 1000)
    t, distance = lap["time"], lap["distance"]
    n = t.size
    car = ct._whole(lap["rpm"]) & ct._whole(lap["speed"]) & ct._whole(lap["throttle"])
    car_rows = np.flatnonzero(car)
    codes = np.zeros(n, dtype=np.int32)
    codes[n // 2 :] = 1
    codes[car_rows[10] : car_rows[13]] = -1
    covered = np.empty(car_rows.size)
    s = 40.0 + distance[car_rows[0]]
    for k, row in enumerate(car_rows):
        if k:
            s = s + float(rng.integers(150, 320)) / 3.6 * (t[row] - t[car_rows[k - 1]])
        covered[k] = s
    ahead_car = covered - distance[car_rows]
    ahead_car[car_rows.size // 2 :] += 500.0  # the new car ahead is further away
    ms = np.rint(t * 1000).astype(np.int64)
    dates = (_LAP_START_NS + ms * 1_000_000).astype(np.float64)
    ahead = np.interp(dates, dates[car], ahead_car)
    ahead[car] = ahead_car
    lap["DistanceToDriverAhead"] = ahead
    lap["DriverAhead"] = DictionaryChannel(codes, ["1", "44"])
    lap["quad"] = (np.arange(n, dtype=np.int64) ** 2) * 7 + 3
    return lap


def _laps() -> dict[int, dict[str, Any]]:
    laps = {lap: _ahead_lap(lap + 300) for lap in (1, 2, 3)}
    car = np.flatnonzero(ct._whole(laps[2]["rpm"]) & ct._whole(laps[2]["speed"]))
    laps[2]["distance"][car[20]] = np.nan  # a pair without finite distance
    laps[3]["time"][car[30]] = laps[3]["time"][car[30] - 1]  # time does not grow there
    return laps


def _header_and_buffers(blob: bytes) -> tuple[dict[str, Any], bytes]:
    body = ct._decompress(blob)
    (size,) = ct._HEADER_SIZE.unpack_from(body, 0)
    start = 4 + size + (-(4 + size) % 8)
    return orjson.loads(bytes(body[4 : 4 + size])), bytes(body[start:])


def _file_of(header: dict[str, Any], buffers: bytes) -> tuple[bytes, bytes]:
    head = orjson.dumps(header)
    body = ct._HEADER_SIZE.pack(len(head)) + head
    body += b"\0" * (-len(body) % 8) + buffers
    return body, ct.MAGIC + ct._RAW_SIZE.pack(len(body)) + ct._zstd_compress_level(body, 3)


def _column(header: dict[str, Any], key: str, kind: str = "f8") -> dict[str, Any]:
    return next(c for c in header["columns"] if c["key"] == key and c["kind"] == kind)


def _buffers(node: Any) -> list[list[Any]]:
    if isinstance(node, dict):
        return [b for value in node.values() for b in _buffers(value)]
    if isinstance(node, list) and node and isinstance(node[0], str):
        return [node]
    if isinstance(node, list):
        return [b for value in node for b in _buffers(value)]
    return []


def _numpy_decode(blob: bytes, monkeypatch: pytest.MonkeyPatch) -> dict[int, dict[str, Any]]:
    with monkeypatch.context() as patch:
        for name in _KERNELS:
            patch.setattr(json_utils, name, None)
        return ct.decode_driver_file(blob)


def test_version_three_names_and_magic():
    assert COLUMNAR_FORMAT_VERSION == 3
    assert ct.MAGIC == b"TIF1TEL\x03"
    assert columnar_file_name(21) == "tel.v3.21.bin"
    assert ct.driver_file_path("VER", 1) == "VER/tel.v3.1.bin"


def test_every_part_is_chosen_and_decodes_exactly(monkeypatch):
    laps = _laps()
    blob = ct.encode_driver_file(laps, level=3)
    header, _ = _header_and_buffers(blob)
    assert header["version"] == 3
    ahead = _column(header, "DistanceToDriverAhead")
    assert ahead["enc"] in ("interp", "lerp")
    assert ahead["anchor"]["enc"] == "ahead"
    assert ahead["anchor"]["codes"] == "DriverAhead"
    keys = [c["key"] for c in header["columns"]]
    assert keys.index("DistanceToDriverAhead") > keys.index("distance")
    assert _column(header, "x")["enc"] == "spline"
    assert _column(header, "x").get("xor_cars") is True
    for key in ("y", "z"):
        column = _column(header, key)
        assert column["enc"] == "spline"
        assert column.get("xor") == "x" or column.get("xor_cars") is True
    orders = {len(b) == 4 and b[3] for b in _buffers(header["columns"])}
    assert {1, 2} <= orders
    assert _column(header, "quad", "i8")["buf"][3] == 2
    for decoded in (ct.decode_driver_file(blob), _numpy_decode(blob, monkeypatch)):
        assert sorted(decoded) == sorted(laps)
        for lap, tel in laps.items():
            _assert_same_tel(tel, decoded[lap])


@_V3_NATIVE
def test_three_decoders_agree(monkeypatch):
    laps = _laps()
    blob = ct.encode_driver_file(laps, level=3)
    decode = json_utils.NATIVE_TEL_DECODE_FILE  # directly: decode_driver_file has a fallback
    assert decode is not None
    native = decode(ct._decompress(blob), json_utils.DictionaryChannel)
    with monkeypatch.context() as patch:
        patch.setattr(json_utils, "NATIVE_TEL_DECODE_FILE", None)
        columns = ct.decode_driver_file(blob)
    twins = _numpy_decode(blob, monkeypatch)
    for lap, tel in laps.items():
        for decoded in (native, columns, twins):
            _assert_same_tel(tel, decoded[lap])


def test_parts_off_still_decode(monkeypatch):
    """Each part is chosen by size: a file without any part decodes the same laps."""
    laps = _laps()
    monkeypatch.setattr(ct, "_ENCODER_PARTS", frozenset())
    blob = ct.encode_driver_file(laps, level=3)
    header, _ = _header_and_buffers(blob)
    assert all(len(b) == 3 for b in _buffers(header["columns"]))
    assert _column(header, "DistanceToDriverAhead")["anchor"]["enc"] != "ahead"
    assert "xor" not in _column(header, "y")
    monkeypatch.undo()
    for lap, tel in laps.items():
        _assert_same_tel(tel, ct.decode_driver_file(blob)[lap])


@pytest.mark.parametrize("order", [1, 2])
@pytest.mark.parametrize("dtype", ["i1", "i2", "i4", "i8", "u1", "u2", "u8", "f8"])
def test_delta_buffers_round_trip_every_bit(dtype, order):
    rng = np.random.default_rng(7)
    if dtype == "f8":
        values = rng.normal(size=257) * 1e3
        values[[3, 4, 5, 6]] = [np.nan, -0.0, np.inf, -np.inf]
        values[7] = np.frombuffer(b"\x01\x00\x00\x00\x00\x00\xf8\x7f", dtype=np.float64)[0]
    else:
        info = np.iinfo(np.dtype(dtype))
        values = rng.integers(info.min, info.max, 257, dtype=np.dtype(dtype), endpoint=True)
    body = ct._Body()
    descriptor = body.put(values, ct._shuffle(ct._delta_encode(values, order)), order)
    assert descriptor[3] == order
    back = ct._buffer(descriptor, body.view())
    assert back.dtype == values.dtype
    assert back.view(np.uint8).tobytes() == values.view(np.uint8).tobytes()


def test_ahead_kernel_equals_the_numpy_twin(monkeypatch):
    if json_utils.NATIVE_TEL_AHEAD is None:
        pytest.skip("the installed tif1-native has no tel_ahead")
    rng = np.random.default_rng(3)
    n = 200
    distance = np.cumsum(rng.random(n) * 10)
    rows = np.arange(5, n, 2, dtype=np.int64)
    prev = rows - 2
    increments = rng.random(rows.size) * 30
    increments[4] = np.nan  # a NaN prediction is 0.0
    zigzag = rng.integers(0, 2**20, rows.size).astype(np.uint64)
    zigzag[::3] = 0
    start = rng.random(n) * 100
    native = start.copy()
    ct._ahead_decode(native, rows, prev, increments, distance, zigzag)
    with monkeypatch.context() as patch:
        patch.setattr(json_utils, "NATIVE_TEL_AHEAD", None)
        twin = start.copy()
        ct._ahead_decode(twin, rows, prev, increments, distance, zigzag)
    assert native.view(np.int64).tolist() == twin.view(np.int64).tolist()
    with pytest.raises(ValueError, match="outside"):
        json_utils.NATIVE_TEL_AHEAD(native, rows + n, prev, increments, distance, zigzag)
    with pytest.raises(ValueError, match="length"):
        json_utils.NATIVE_TEL_AHEAD(native, rows, prev[:-1], increments, distance, zigzag)


def _bad_order(header: dict[str, Any]) -> dict[str, Any]:
    _column(header, "quad", "i8")["buf"][3] = 3
    return header


def _speeds_count(header: dict[str, Any]) -> dict[str, Any]:
    _column(header, "DistanceToDriverAhead")["anchor"]["v"][2] -= 1
    return header


def _residuals_count(header: dict[str, Any]) -> dict[str, Any]:
    _column(header, "DistanceToDriverAhead")["anchor"]["res"][2] -= 1
    return header


def _rest_count(header: dict[str, Any]) -> dict[str, Any]:
    rest = _column(header, "DistanceToDriverAhead")["anchor"]["rest"]
    _buffers(rest)[-1][2] += 1
    return header


def _missing_codes(header: dict[str, Any]) -> dict[str, Any]:
    _column(header, "DistanceToDriverAhead")["anchor"]["codes"] = "nope"
    return header


def _missing_xor(header: dict[str, Any]) -> dict[str, Any]:
    column = _column(header, "z")
    column.pop("xor_cars", None)
    column["xor"] = "nope"
    return header


def _xor_cars_not_bool(header: dict[str, Any]) -> dict[str, Any]:
    _column(header, "x")["xor_cars"] = 1
    return header


@pytest.mark.parametrize(
    "edit",
    [
        _bad_order,
        _speeds_count,
        _residuals_count,
        _rest_count,
        _missing_codes,
        _missing_xor,
        _xor_cars_not_bool,
    ],
)
def test_damaged_v3_headers_are_rejected(monkeypatch, edit):
    header, buffers = _header_and_buffers(ct.encode_driver_file(_laps(), level=3))
    body, blob = _file_of(edit(header), buffers)
    native = json_utils.NATIVE_TEL_DECODE_FILE
    if native is not None and json_utils.NATIVE_TEL_AHEAD is not None:
        with pytest.raises(ValueError, match=r"\w"):
            native(body, DictionaryChannel)
    with pytest.raises(ct.ColumnarFormatError):
        ct.decode_driver_file(blob)
    with pytest.raises(ct.ColumnarFormatError):
        _numpy_decode(blob, monkeypatch)


def test_a_v2_file_is_rejected():
    blob = ct.encode_driver_file({1: _merged_lap(5)}, level=3)
    v2 = b"TIF1TEL\x02" + blob[8:]
    with pytest.raises(ct.ColumnarFormatError, match="magic"):
        ct.decode_driver_file(v2)
    header, buffers = _header_and_buffers(blob)
    header["version"] = 2
    _body, relabelled = _file_of(header, buffers)
    with pytest.raises(ct.ColumnarFormatError, match="version"):
        ct.decode_driver_file(relabelled)


def test_a_stored_body_of_another_version_is_a_cache_miss():
    """``telemetry_files`` rows written by a v2 reader read as a miss (the lap is fetched again)."""
    blob = ct.encode_driver_file({1: _merged_lap(6)}, level=3)
    assert cache_module._decode_telemetry_file(b"TIF1TEL\x02" + blob[8:]) is None
    assert sorted(cache_module._decode_telemetry_file(blob)) == [1]


def test_old_native_builds_count_as_no_decoder(monkeypatch):
    """A tif1-native without ``tel_ahead`` (0.3.0 reads ``tel.v2`` only) is no columnar decoder."""
    for name in _KERNELS:
        monkeypatch.setattr(json_utils, name, object())
    assert json_utils.native_columnar_decoder_available()
    monkeypatch.setattr(json_utils, "NATIVE_TEL_AHEAD", None)
    assert not json_utils.native_columnar_decoder_available()
