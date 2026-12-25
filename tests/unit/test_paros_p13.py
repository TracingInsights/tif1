"""Paros P13: the lap start tie-break (A) and the pad rows (B) of ``tel.v3``.

fastf1 builds a lap's telemetry from ``get_pos_data(pad=1)`` and
``get_car_data(pad=1)``: the ``x``/``y``/``z`` spline also runs through the
position row before and after the lap, the ``distance`` spline through the car
row before and after it. The laps here are cut from one session timeline the
same way, so the pad rows make those splines exact. Every decoder (numpy twins,
the column decoder around the native kernels, the native whole-file decoder)
must give the laps back bit for bit, and reject malformed pad rows with a
``ValueError``.
"""

from __future__ import annotations

import gzip
import importlib
import sys
from pathlib import Path
from typing import Any

import meteorjson as orjson
import numpy as np
import pytest

from tif1.core_utils import columnar_telemetry as ct
from tif1.core_utils import json_utils
from tif1.core_utils.constants import COLUMNAR_CHUNK_LAPS, columnar_file_name
from tif1.core_utils.json_utils import DictionaryChannel, decode_telemetry_payload

_TOOLS = Path(__file__).resolve().parents[2] / "tools" / "data"
_D0 = 1_744_556_400_123_000_000
_KERNELS = [name for name in dir(json_utils) if name.startswith("NATIVE_TEL_")]
_WHOLE_FILE = pytest.mark.skipif(
    json_utils.NATIVE_TEL_DECODE_FILE is None or json_utils.NATIVE_TEL_AHEAD is None,
    reason="the installed tif1-native does not read tel.v3",
)
_NATIVE = pytest.mark.skipif(
    not json_utils.native_columnar_decoder_available(), reason="needs the tif1-native kernels"
)


def _session_laps(seed: int, laps: int = 4, n_car: int = 60) -> dict[int, dict[str, Any]]:
    """Consecutive laps of one driver cut from one timeline, with fastf1's pad rows.

    Car rows hold whole ``rpm``/``speed``/``throttle``, interpolated over the
    float64 nanosecond dates at the other rows. Position rows hold whole
    ``x``/``y``/``z``; at a lap's other rows they come from the quadratic spline
    through the lap's position rows and the position row before and after the
    lap. ``distance`` integrates ``speed`` from the car row before the lap and
    is the spline through the car rows (pads included) at the other rows. Every
    lap has an edge row at its start and its end (``time`` 0 and the lap time).
    """
    rng = np.random.default_rng(seed)
    car_ms = np.cumsum(rng.integers(200, 300, n_car * laps))
    bounds = [0] + [int(car_ms[k * n_car]) - 7 for k in range(1, laps)] + [int(car_ms[-1]) + 3]
    pos_ms = np.sort(rng.choice(int(car_ms[-1]), n_car * laps, replace=False))
    pos_ms = np.setdiff1d(np.setdiff1d(pos_ms, car_ms), bounds)
    all_ms = np.union1d(np.union1d(car_ms, pos_ms), bounds)
    car = np.isin(all_ms, car_ms)
    pos = np.isin(all_ms, pos_ms)
    dates = (_D0 + all_ms * 1_000_000).astype(np.float64)

    def car_channel(values: np.ndarray) -> np.ndarray:
        out = np.interp(dates, dates[car], values)
        out[car] = values
        return out

    speed = car_channel(rng.integers(150, 320, car.sum()).astype(float))
    rpm = car_channel(rng.integers(8000, 12000, car.sum()).astype(float))
    throttle = car_channel(rng.integers(0, 101, car.sum()).astype(float))
    axes = {
        "x": np.cumsum(rng.integers(-40, 41, pos.sum())).astype(float),
        "y": np.cumsum(rng.integers(-40, 41, pos.sum())).astype(float),
        "z": rng.integers(-170, -150, pos.sum()).astype(float),
    }
    pos_rows, car_rows = np.flatnonzero(pos), np.flatnonzero(car)
    out: dict[int, dict[str, Any]] = {}
    for k in range(laps):
        lo, hi = bounds[k], bounds[k + 1]
        rows = np.flatnonzero((all_ms >= lo) & (all_ms <= hi))
        t = (all_ms[rows] - lo) / 1000.0
        lap_pos = rows[pos[rows]]
        before = pos_rows[all_ms[pos_rows] < lo][-1:]
        after = pos_rows[all_ms[pos_rows] > hi][:1]
        points = np.concatenate([before, lap_pos, after])
        targets = rows[~pos[rows]]
        tel: dict[str, Any] = {"time": t, "rpm": rpm[rows], "speed": speed[rows]}
        tel["throttle"] = throttle[rows]
        # distance: fastf1's integrate_distance over the padded car rows
        lap_car = rows[car[rows]]
        car_before = car_rows[all_ms[car_rows] < lo][-1:]
        car_after = car_rows[all_ms[car_rows] > hi][:1]
        seconds = (all_ms - lo) / 1000.0
        chain = np.concatenate([car_before, lap_car])
        d = np.empty(chain.size)
        d[0] = speed[chain[0]] / 3.6 * seconds[chain[0]]
        for i in range(1, chain.size):
            d[i] = d[i - 1] + speed[chain[i]] / 3.6 * (seconds[chain[i]] - seconds[chain[i - 1]])
        car_points, car_values = chain, d
        if car_after.size:
            last = lap_car[-1]
            pad = d[-1] + speed[car_after[0]] / 3.6 * (seconds[car_after[0]] - seconds[last])
            car_points = np.concatenate([chain, car_after])
            car_values = np.concatenate([d, [pad]])
        distance = np.empty(rows.size)
        distance[car[rows]] = d[car_before.size :]
        distance[~car[rows]] = ct._spline_lap(
            dates[car_points], car_values, dates[rows[~car[rows]]]
        )
        tel["distance"] = distance
        for name, values in axes.items():
            channel = np.empty(all_ms.size)
            channel[pos] = values
            channel[targets] = ct._spline_lap(dates[points], channel[points], dates[targets])
            tel[name] = channel[rows]
        tel["gear"] = rng.integers(1, 9, rows.size)
        tel["DriverAhead"] = DictionaryChannel(np.zeros(rows.size, dtype=np.int32), ["1"])
        tel["dataKey"] = f"2025-Test-Race-VER-{k + 1}"
        out[k + 1] = tel
    return out


def _split(blob: bytes) -> tuple[dict[str, Any], bytes]:
    body = ct._decompress(blob)
    (size,) = ct._HEADER_SIZE.unpack_from(body, 0)
    start = 4 + size + (-(4 + size) % 8)
    return orjson.loads(bytes(body[4 : 4 + size])), bytes(body[start:])


def _join(header: dict[str, Any], buffers: bytes) -> bytes:
    head = orjson.dumps(header)
    body = ct._HEADER_SIZE.pack(len(head)) + head
    body += b"\0" * (-len(body) % 8) + buffers
    return ct.MAGIC + ct._RAW_SIZE.pack(len(body)) + ct._zstd_compress_level(body, 3)


def _columns(header: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {column["key"]: column for column in header["columns"]}


def _assert_same(want: dict[int, dict[str, Any]], got: dict[int, dict[str, Any]]) -> None:
    assert sorted(got) == sorted(want)
    for lap, tel in want.items():
        assert list(got[lap]) == list(tel)
        for key, value in tel.items():
            if isinstance(value, np.ndarray):
                assert got[lap][key].dtype == value.dtype, key
                assert got[lap][key].tobytes() == value.tobytes(), (lap, key)
            elif isinstance(value, DictionaryChannel):
                assert got[lap][key].tolist() == value.tolist(), key
            else:
                assert got[lap][key] == value, key


def _decode_twins(monkeypatch: pytest.MonkeyPatch, blob: bytes) -> dict[int, dict[str, Any]]:
    with monkeypatch.context() as patch:
        for name in _KERNELS:
            patch.setattr(json_utils, name, None)
        return ct.decode_driver_file(blob)


def _decode_columns(monkeypatch: pytest.MonkeyPatch, blob: bytes) -> dict[int, dict[str, Any]]:
    with monkeypatch.context() as patch:
        patch.setattr(json_utils, "NATIVE_TEL_DECODE_FILE", None)
        return ct.decode_driver_file(blob)


def _residuals(header: dict[str, Any], buffers: bytes, key: str, part: str) -> np.ndarray:
    return ct._buffer(_columns(header)[key][part], memoryview(buffers))


# -- the encoder and the Python decoders --------------------------------------------


def test_the_pad_rows_make_the_splines_exact_and_round_trip(monkeypatch):
    laps = _session_laps(1)
    blob = ct.encode_driver_files(laps)[columnar_file_name(1)]
    header, buffers = _split(blob)
    columns = _columns(header)
    assert header["neighbours"] == [None, None]
    assert "pads" in header
    for key in ("x", "y", "z"):
        assert columns[key]["enc"] == "spline"
        assert columns[key]["pad"] is True
        assert not _residuals(header, buffers, key, "res").any(), key
    assert columns["distance"]["enc"] == "integs"
    assert columns["distance"]["pad"] is True
    # the inner laps (the first lap's start and the last lap's end are clamped
    # here, so their edge rows look like car rows)
    sizes = [tel["time"].size for tel in laps.values()]
    cars = np.unpackbits(ct._buffer(header["anchors"], memoryview(buffers)), count=sum(sizes))
    lap_of = np.repeat(np.arange(len(sizes)), sizes)[~cars.view(bool)]
    spl = _residuals(header, buffers, "distance", "spl")
    assert not spl[(lap_of > 0) & (lap_of < len(sizes) - 1)].any()
    # the first lap has no row before it, the last none after it
    flags = ct._buffer(header["pads"]["flags"], memoryview(buffers)).tolist()
    assert flags == [2 | 8, 15, 15, 1 | 4]
    _assert_same(laps, _decode_twins(monkeypatch, blob))
    _assert_same(laps, _decode_columns(monkeypatch, blob))


def test_the_pads_and_the_tie_break_save_bytes(monkeypatch):
    laps = _session_laps(2)
    with_pads = ct.encode_driver_files(laps)[columnar_file_name(1)]
    monkeypatch.setattr(ct, "_ENCODER_PARTS", ct._ENCODER_PARTS - {"pads"})
    without = ct.encode_driver_files(laps)[columnar_file_name(1)]
    header, _buffers = _split(without)
    assert "pads" not in header
    assert all("pad" not in column for column in header["columns"])
    assert len(with_pads) < len(without)
    _assert_same(laps, _decode_twins(monkeypatch, without))


def test_find_lap_starts_is_the_first_of_the_tied_starts():
    laps = _session_laps(3, laps=3)
    time = np.concatenate([tel["time"] for tel in laps.values()])
    rpm = np.concatenate([tel["rpm"] for tel in laps.values()])
    rows = ct._Rows([tel["time"].size for tel in laps.values()])
    car = ct._whole(rpm)
    for tel_key in ("speed", "throttle"):
        car &= ct._whole(np.concatenate([tel[tel_key] for tel in laps.values()]))
    anchors = ct._Anchors(car, rows)
    ties = ct._lap_start_ties(time, rpm, anchors, rows)
    starts = ct._find_lap_starts(time, rpm, anchors, rows)
    assert starts.tolist() == [ct._DATE_BASE + int(tied[0]) for tied in ties]
    assert all(np.all(np.diff(tied) > 0) for tied in ties)


def test_a_lap_with_its_neighbours_missing_has_no_pad_rows(monkeypatch):
    laps = _session_laps(4)
    del laps[2]  # laps 1 and 3 lose a side
    blob = ct.encode_driver_files(laps)[columnar_file_name(1)]
    header, buffers = _split(blob)
    flags = ct._buffer(header["pads"]["flags"], memoryview(buffers)).tolist()
    assert flags == [0, 2 | 8, 1 | 4]
    _assert_same(laps, _decode_twins(monkeypatch, blob))


def test_a_lap_without_car_rows_gets_no_car_pad_rows(monkeypatch):
    laps = _session_laps(9, laps=3)
    laps[2]["rpm"] = laps[2]["rpm"] + 0.5  # no row of lap 2 is a car row any more
    blob = ct.encode_driver_files(laps)[columnar_file_name(1)]
    header, buffers = _split(blob)
    flags = ct._buffer(header["pads"]["flags"], memoryview(buffers)).tolist()
    # lap 2 has no car row: no car pad, no ``rpm`` interp row to pick its start,
    # so every start ties and the splines pick it; its position pads then help
    assert flags[1] & (4 | 8) == 0
    assert flags[1] & (1 | 2)
    _assert_same(laps, _decode_twins(monkeypatch, blob))
    _assert_same(laps, _decode_columns(monkeypatch, blob))


def test_pad_rows_that_do_not_help_are_not_written(monkeypatch):
    # independent laps: the rows of the neighbours are not on the laps' timeline
    from .test_columnar_telemetry import _merged_lap

    laps = {lap: _merged_lap(lap + 70) for lap in (1, 2, 3)}
    blob = ct.encode_driver_files(laps)[columnar_file_name(1)]
    header, _buffers = _split(blob)
    assert "pads" not in header
    monkeypatch.setattr(ct, "_ENCODER_PARTS", ct._ENCODER_PARTS - {"pads"})
    plain = ct.encode_driver_files(laps)[columnar_file_name(1)]
    assert len(blob) <= len(plain)


def test_the_files_at_a_border_take_the_neighbouring_laps(monkeypatch):
    laps = _session_laps(5, laps=COLUMNAR_CHUNK_LAPS + 2, n_car=24)
    files = ct.encode_driver_files(laps)
    first, second = columnar_file_name(1), columnar_file_name(COLUMNAR_CHUNK_LAPS + 1)
    assert sorted(files) == sorted([first, second])
    head_1, buf_1 = _split(files[first])
    head_2, buf_2 = _split(files[second])
    assert head_1["neighbours"] == [None, COLUMNAR_CHUNK_LAPS + 1]
    assert head_2["neighbours"] == [COLUMNAR_CHUNK_LAPS, None]
    flags_1 = ct._buffer(head_1["pads"]["flags"], memoryview(buf_1)).tolist()
    flags_2 = ct._buffer(head_2["pads"]["flags"], memoryview(buf_2)).tolist()
    assert flags_1[-1] == 15  # the last lap of the first file has its row after
    assert flags_2[0] == 15  # the first lap of the second file has its row before
    # each file decodes alone
    for name, blob in files.items():
        start = int(name.split(".")[2])
        want = {lap: tel for lap, tel in laps.items() if start <= lap < start + COLUMNAR_CHUNK_LAPS}
        _assert_same(want, _decode_twins(monkeypatch, blob))
    # the same group with its neighbours gives the same bytes; without them, no row outside
    group = {lap: laps[lap] for lap in range(1, COLUMNAR_CHUNK_LAPS + 1)}
    border = {COLUMNAR_CHUNK_LAPS + 1: laps[COLUMNAR_CHUNK_LAPS + 1]}
    assert ct.encode_driver_file(group, neighbours=border) == files[first]
    alone_head, alone_buf = _split(ct.encode_driver_file(group))
    assert "neighbours" not in alone_head
    assert ct._buffer(alone_head["pads"]["flags"], memoryview(alone_buf)).tolist()[-1] == 1 | 4


# -- malformed pad rows: a ValueError in every decoder ------------------------------


def _append(buffers: bytes, values: np.ndarray) -> tuple[bytes, list[Any]]:
    """``buffers`` with ``values`` appended as a shuffled buffer, and its descriptor."""
    padded = buffers + b"\0" * (-len(buffers) % 8)
    return padded + ct._shuffle(values), [values.dtype.str, len(padded), int(values.size)]


def _pad_values(header: dict[str, Any], buffers: bytes) -> list[int]:
    return ct._buffer(header["pads"]["vals"], memoryview(buffers)).astype(np.int64).tolist()


def _malformed(case: str) -> bytes:
    laps = _session_laps(6, laps=3, n_car=30)
    header, buffers = _split(ct.encode_driver_files(laps)[columnar_file_name(1)])
    pads = header["pads"]
    values = _pad_values(header, buffers)
    flags = ct._buffer(pads["flags"], memoryview(buffers)).tolist()
    if case == "flags-length":
        pads["flags"][2] -= 1
    elif case in ("flag-16", "flag-missing", "flags-signed"):
        changed = list(flags)
        if case == "flag-16":
            changed[1] = 16
        elif case == "flag-missing":
            changed[1] &= ~1
        dtype = np.int8 if case == "flags-signed" else np.uint8
        buffers, pads["flags"] = _append(buffers, np.asarray(changed, dtype=dtype))
    elif case in ("vals-short", "vals-long", "d-zero", "d-negative", "d-limit", "vals-unsigned"):
        changed = list(values)
        if case == "vals-short":
            changed = changed[:-1]
        elif case == "vals-long":
            changed.append(1)
        elif case == "d-zero":
            changed[0] = 0
        elif case == "d-negative":
            changed[0] = -3
        elif case == "d-limit":
            changed[0] = 2**40
        if case == "vals-unsigned":
            array = np.abs(np.asarray(changed, dtype=np.int64)).astype(np.uint64)
        else:
            array = np.asarray(changed, dtype=np.int64)
        buffers, pads["vals"] = _append(buffers, array)
    elif case == "pad-not-bool":
        _columns(header)["x"]["pad"] = 1
    elif case == "pad-without-pads":
        del header["pads"]
    elif case == "pad-on-other-column":
        _columns(header)["x"]["key"] = "rpm"
    elif case == "pads-not-object":
        header["pads"] = [1, 2]
    elif case == "pads-without-layout":
        for entry in header["laps"]:
            entry["arrays"]["time"][0] = "i8"
    else:  # pragma: no cover - the cases below
        raise AssertionError(case)
    return _join(header, buffers)


_MALFORMED = [
    "flags-length",
    "flag-16",
    "flag-missing",
    "flags-signed",
    "vals-short",
    "vals-long",
    "d-zero",
    "d-negative",
    "d-limit",
    "vals-unsigned",
    "pad-not-bool",
    "pad-without-pads",
    "pad-on-other-column",
    "pads-not-object",
    "pads-without-layout",
]


@pytest.mark.parametrize("case", _MALFORMED)
def test_malformed_pad_rows_are_rejected_by_the_python_decoders(monkeypatch, case):
    blob = _malformed(case)
    with pytest.raises(ct.ColumnarFormatError):
        _decode_twins(monkeypatch, blob)
    with pytest.raises(ct.ColumnarFormatError):
        _decode_columns(monkeypatch, blob)


@_WHOLE_FILE
@pytest.mark.parametrize("case", _MALFORMED)
def test_malformed_pad_rows_are_a_value_error_of_the_native_decoder(case):
    blob = _malformed(case)
    native = json_utils.NATIVE_TEL_DECODE_FILE
    assert native is not None
    with pytest.raises(ValueError, match=r"\w"):  # a panic is a BaseException: not caught
        native(ct._decompress(blob), DictionaryChannel)
    with pytest.raises(ct.ColumnarFormatError):
        ct.decode_driver_file(blob)


def _with_unknown_field() -> bytes:
    header, buffers = _split(ct.encode_driver_file(_session_laps(21)))
    return _join({**header, "later": [1]}, buffers)


def test_the_python_decoders_refuse_a_header_field_they_do_not_know(monkeypatch):
    blob = _with_unknown_field()
    with pytest.raises(ct.ColumnarFormatError, match="later"):
        _decode_twins(monkeypatch, blob)
    with pytest.raises(ct.ColumnarFormatError, match="later"):
        _decode_columns(monkeypatch, blob)


@_WHOLE_FILE
def test_the_native_decoder_refuses_a_header_field_it_does_not_know():
    native = json_utils.NATIVE_TEL_DECODE_FILE
    assert native is not None
    with pytest.raises(ValueError, match="later"):
        native(ct._decompress(_with_unknown_field()), DictionaryChannel)


@_WHOLE_FILE
def test_the_native_whole_file_decoder_reads_the_pad_rows():
    """Fails with a tif1-native 0.4.0 built before the pad rows: rebuild it from ``native/``."""
    laps = _session_laps(7, laps=COLUMNAR_CHUNK_LAPS + 2, n_car=24)
    native = json_utils.NATIVE_TEL_DECODE_FILE
    assert native is not None
    for name, blob in ct.encode_driver_files(laps).items():
        start = int(name.split(".")[2])
        want = {lap: tel for lap, tel in laps.items() if start <= lap < start + COLUMNAR_CHUNK_LAPS}
        _assert_same(want, native(ct._decompress(blob), DictionaryChannel))


# -- the encoder tool: neighbours on every entry point, resumed runs --------------------


@pytest.fixture
def tool(monkeypatch):
    monkeypatch.syspath_prepend(str(_TOOLS))
    sys.modules.pop("encode_driver_telemetry", None)
    module = importlib.import_module("encode_driver_telemetry")
    yield module
    sys.modules.pop("encode_driver_telemetry", None)


def _write_laps(folder: Path, laps: dict[int, dict[str, Any]], numbers: list[int]) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for lap in numbers:
        tel = {
            key: value.tolist() if isinstance(value, np.ndarray | DictionaryChannel) else value
            for key, value in laps[lap].items()
        }
        raw = orjson.dumps({"tel": tel})
        if lap == numbers[-1]:
            (folder / f"{lap}_tel.json.gz").write_bytes(gzip.compress(raw))
        else:
            (folder / f"{lap}_tel.json").write_bytes(raw)


def _decoded_laps(laps: dict[int, dict[str, Any]]) -> dict[int, dict[str, Any]]:
    """The laps as the JSON decoder returns them (what the tool encodes)."""
    out = {}
    for lap, tel in laps.items():
        plain = {
            key: value.tolist() if isinstance(value, np.ndarray | DictionaryChannel) else value
            for key, value in tel.items()
        }
        out[lap] = decode_telemetry_payload(orjson.dumps({"tel": plain}))["tel"]
    return out


@_NATIVE
def test_a_resumed_run_writes_what_a_fresh_run_writes(tool, tmp_path, capsys):
    total = COLUMNAR_CHUNK_LAPS + 2
    laps = _session_laps(8, laps=total, n_car=24)
    repo = tmp_path / "2025"
    folder = repo / "Test Grand Prix" / "Race" / "VER"
    _write_laps(folder, laps, list(range(1, COLUMNAR_CHUNK_LAPS + 1)))
    assert tool.main(["--repo-dir", str(repo), "--verify"]) == 0
    first = folder / columnar_file_name(1)
    assert tool.file_neighbours(first.read_bytes()) == [None, None]
    # the next lap arrives: the first file loses its "no lap after" and is written again
    _write_laps(folder, laps, [COLUMNAR_CHUNK_LAPS + 1])
    capsys.readouterr()
    assert tool.main(["--repo-dir", str(repo), "--verify"]) == 0
    assert "2 files written, 0 skipped" in capsys.readouterr().out
    fresh = ct.encode_driver_files(_decoded_laps({n: laps[n] for n in range(1, total)}))
    assert first.read_bytes() == fresh[columnar_file_name(1)]
    # a deleted file is written again with the same bytes, the other one is skipped
    second = folder / columnar_file_name(COLUMNAR_CHUNK_LAPS + 1)
    kept = second.read_bytes()
    first.unlink()
    assert tool.main(["--repo-dir", str(repo)]) == 0
    assert "1 files written, 1 skipped" in capsys.readouterr().out
    assert first.read_bytes() == fresh[columnar_file_name(1)]
    assert second.read_bytes() == kept == fresh[columnar_file_name(COLUMNAR_CHUNK_LAPS + 1)]
    # the cache source has the neighbours too: --json-dir writes the same bytes
    out = tmp_path / "out"
    assert tool.main(["--json-dir", str(folder.parent), "--out-dir", str(out)]) == 0
    assert (out / "VER" / columnar_file_name(1)).read_bytes() == fresh[columnar_file_name(1)]
