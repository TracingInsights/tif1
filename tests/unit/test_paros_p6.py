"""Paros P6: the two encoders of the data pipeline (``tools/data``), offline."""

from __future__ import annotations

import gzip
import importlib
import sys
from pathlib import Path
from typing import Any

import meteorjson as orjson
import numpy as np
import pytest

from tif1.core_utils import json_utils
from tif1.core_utils.columnar_telemetry import decode_driver_file, encode_driver_files
from tif1.core_utils.session_bundle import BUNDLE_FILE, decode_bundle

TOOLS = Path(__file__).resolve().parents[2] / "tools" / "data"

needs_native = pytest.mark.skipif(
    not json_utils.native_columnar_decoder_available(),
    reason="the telemetry encoder's --verify needs tif1-native >= 0.4.0",
)


def _tool(monkeypatch: pytest.MonkeyPatch, name: str) -> Any:
    monkeypatch.syspath_prepend(str(TOOLS))
    return importlib.import_module(name)


def _lap_json(seed: int, n: int = 30) -> bytes:
    """A lap file as the data repositories publish it (``{"tel": {...}}``)."""
    rng = np.random.default_rng(seed)
    time = np.cumsum(rng.integers(40, 300, n)) / 1000.0
    rpm = rng.integers(4000, 12000, n).astype(float)
    rpm[1::2] += 0.25
    tel = {
        "time": time.tolist(),
        "rpm": rpm.tolist(),
        "speed": (rpm // 40).tolist(),
        "gear": rng.integers(1, 9, n).tolist(),
        "throttle": rng.integers(0, 101, n).astype(float).tolist(),
        "distance": np.cumsum(rng.random(n) * 10).tolist(),
        "DriverAhead": ["None", "44"] * (n // 2),
        "dataKey": f"2025-Test Grand Prix-Race-VER-{seed}",
    }
    return orjson.dumps({"tel": tel})


def _laps(tool: Any, numbers: range) -> dict[int, dict[str, Any]]:
    return {lap: tool._tel_of(_lap_json(lap)) for lap in numbers}


# -- encode_driver_telemetry.py -------------------------------------------------------


@needs_native
def test_verify_fails_when_a_decoder_loses_a_lap(monkeypatch):
    tool = _tool(monkeypatch, "encode_driver_telemetry")
    tels = _laps(tool, range(1, 6))
    blob = encode_driver_files(tels)["tel.v3.1.bin"]
    tool.verify_file("VER", blob, tels)

    def drops_lap_3(body: bytes) -> dict[int, dict[str, Any]]:
        return {lap: tel for lap, tel in decode_driver_file(body).items() if lap != 3}

    monkeypatch.setattr(tool, "_DECODERS", (drops_lap_3,))
    with pytest.raises(AssertionError, match="laps"):
        tool.verify_file("VER", blob, tels)


@needs_native
def test_verify_fails_for_a_changed_value(monkeypatch):
    tool = _tool(monkeypatch, "encode_driver_telemetry")
    tels = _laps(tool, range(1, 3))
    blob = encode_driver_files(tels)["tel.v3.1.bin"]
    tels[2]["rpm"] = tels[2]["rpm"].copy()
    tels[2]["rpm"][5] = np.nextafter(tels[2]["rpm"][5], np.inf)
    with pytest.raises(AssertionError, match="VER lap 2: rpm: values"):
        tool.verify_file("VER", blob, tels)


@needs_native
def test_the_tool_encodes_a_session_folder(monkeypatch, tmp_path, capsys):
    tool = _tool(monkeypatch, "encode_driver_telemetry")
    source = tmp_path / "Race"
    for driver, laps in (("VER", range(1, 12)), ("HAM", (1, 2, 25))):
        (source / driver).mkdir(parents=True)
        for lap in laps:
            (source / driver / f"{lap}_tel.json").write_bytes(_lap_json(lap))
    (source / "HAM" / "2_tel.json").unlink()
    (source / "HAM" / "2_tel.json.gz").write_bytes(gzip.compress(_lap_json(2)))
    (source / "HAM" / "laptimes.json").write_bytes(b"{}")
    out = tmp_path / "out"
    argv = ["encode", "--json-dir", str(source), "--out-dir", str(out), "--verify"]
    monkeypatch.setattr(sys, "argv", argv)
    assert tool.main() == 0
    assert "2 drivers, 14 laps -> 4 files" in capsys.readouterr().out
    assert sorted(p.relative_to(out).as_posix() for p in out.rglob("*.bin")) == [
        "HAM/tel.v3.1.bin",
        "HAM/tel.v3.21.bin",
        "VER/tel.v3.1.bin",
        "VER/tel.v3.11.bin",
    ]
    assert sorted(decode_driver_file((out / "HAM" / "tel.v3.1.bin").read_bytes())) == [1, 2]


# -- encode_session_bundle.py ---------------------------------------------------------

EVENTS = {
    "MRData": {
        "RaceTable": {
            "season": "2025",
            "Races": [
                {"round": "1", "raceName": "Australian Grand Prix"},
                {"round": "4", "raceName": "Bahrain Grand Prix"},
            ],
        }
    }
}


def _session_folder(root: Path, gp: str, session: str, members: tuple[str, ...]) -> Path:
    folder = root / gp / session
    folder.mkdir(parents=True)
    for name in members:
        (folder / name).write_bytes(orjson.dumps({"file": name, "session": session}))
    return folder


def _stats(root: Path, files: tuple[str, ...]) -> Path:
    (root / "2025").mkdir(parents=True)
    (root / "2025" / "events.json").write_bytes(orjson.dumps(EVENTS))
    for relative in files:
        target = root / "2025" / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(orjson.dumps({"file": relative}))
    return root


@pytest.mark.parametrize(
    ("session", "classification"),
    [
        ("Race", "results.json"),
        ("Qualifying", "quali_results.json"),
        ("Sprint", "sprint_results.json"),
        ("Sprint Qualifying", "results.json"),
        ("Practice 2", "results.json"),
    ],
)
def test_the_bundle_carries_the_classification_tif1_reads(
    monkeypatch, tmp_path, session, classification
):
    tool = _tool(monkeypatch, "encode_session_bundle")
    folder = _session_folder(
        tmp_path / "2025", "Bahrain Grand Prix", session, ("drivers.json", "session_laptimes.json")
    )
    files = tuple(
        f"bahrain-grand-prix/{name}"
        for name in ("results.json", "quali_results.json", "sprint_results.json")
    )
    stats = _stats(tmp_path / "Stats", files)
    entries, absent = tool.from_session_dir(2025, folder, stats)
    assert list(entries) == [
        "drivers.json",
        "session_laptimes.json",
        "stats/2025/events.json",
        f"stats/2025/bahrain-grand-prix/{classification}",
    ]
    assert absent == ["session_info.json", "weather.json", "rcm.json"]


def test_a_session_without_a_classification_file_keeps_the_season_index(monkeypatch, tmp_path):
    tool = _tool(monkeypatch, "encode_session_bundle")
    folder = _session_folder(tmp_path / "2025", "Bahrain Grand Prix", "Sprint", ("drivers.json",))
    stats = _stats(tmp_path / "Stats", ("bahrain-grand-prix/results.json",))
    entries, _absent = tool.from_session_dir(2025, folder, stats)
    assert list(entries) == ["drivers.json", "stats/2025/events.json"]


def test_a_testing_event_gets_no_classification(monkeypatch, tmp_path):
    tool = _tool(monkeypatch, "encode_session_bundle")
    folder = _session_folder(
        tmp_path / "2025", "Pre-Season Testing", "Practice 1", ("drivers.json",)
    )
    stats = _stats(tmp_path / "Stats", ("australian-grand-prix/results.json",))
    entries, _absent = tool.from_session_dir(2025, folder, stats)
    assert list(entries) == ["drivers.json", "stats/2025/events.json"]


def test_the_tool_writes_and_verifies_every_session_of_a_checkout(monkeypatch, tmp_path, capsys):
    tool = _tool(monkeypatch, "encode_session_bundle")
    repo = tmp_path / "2025"
    race = _session_folder(repo, "Bahrain Grand Prix", "Race", ("drivers.json", "weather.json"))
    _session_folder(repo, "Bahrain Grand Prix", "Qualifying", ("drivers.json",))
    (race / "weather.json").unlink()
    (race / "weather.json.gz").write_bytes(gzip.compress(b'{"wT": [0.0]}'))
    stats = _stats(tmp_path / "Stats", ("bahrain-grand-prix/results.json",))
    argv = ["encode", "--year", "2025", "--repo-dir", str(repo), "--stats-dir", str(stats)]
    monkeypatch.setattr(sys, "argv", [*argv, "--verify", "--built-at", "1750000000"])
    assert tool.main() == 0
    assert capsys.readouterr().out.count("verified") == 2
    bundle = decode_bundle((race / BUNDLE_FILE).read_bytes())
    assert bundle.entries["weather.json"] == b'{"wT": [0.0]}'
    assert bundle.absent == frozenset({"session_laptimes.json", "session_info.json", "rcm.json"})
    assert bundle.built_at == 1750000000.0
    assert "stats/2025/bahrain-grand-prix/results.json" in bundle.entries
    quali = decode_bundle((repo / "Bahrain Grand Prix" / "Qualifying" / BUNDLE_FILE).read_bytes())
    assert list(quali.entries) == ["drivers.json", "stats/2025/events.json"]


def test_out_dir_keeps_the_seasons_apart(monkeypatch, tmp_path):
    tool = _tool(monkeypatch, "encode_session_bundle")
    out = tmp_path / "out"
    for year in ("2024", "2025"):
        folder = _session_folder(tmp_path / year, "Bahrain Grand Prix", "Race", ("drivers.json",))
        (folder / "drivers.json").write_bytes(orjson.dumps({"season": year}))
        argv = ["encode", "--year", year, "--session-dir", str(folder), "--out-dir", str(out)]
        monkeypatch.setattr(sys, "argv", argv)
        assert tool.main() == 0
        assert not (folder / BUNDLE_FILE).exists()
    for year in ("2024", "2025"):
        blob = (out / year / "Bahrain Grand Prix" / "Race" / BUNDLE_FILE).read_bytes()
        assert decode_bundle(blob).entries["drivers.json"] == orjson.dumps({"season": year})


# -- the encoder's car rows ------------------------------------------------------------


def _merged_lap(flat_from: int, flat_to: int) -> tuple[dict[str, Any], np.ndarray]:
    """A lap shaped like fastf1's merge: car rows, then interpolated position rows between them.

    ``distance`` integrates ``speed`` over the car rows (fastf1's
    ``integrate_distance``) and is interpolated at the position rows. Between
    car rows ``flat_from`` and ``flat_to`` the car channels are flat, so the
    position rows there carry whole ``rpm``/``speed``/``throttle``, as on a
    straight at full throttle.
    """
    rng = np.random.default_rng(7)
    car_t = np.cumsum(rng.integers(200, 280, 40)) / 1000.0
    rpm = rng.integers(9000, 12000, 40).astype(float)
    speed = rng.integers(150, 320, 40).astype(float)
    throttle = rng.integers(0, 101, 40).astype(float)
    rpm[flat_from:flat_to] = rpm[flat_from]
    speed[flat_from:flat_to] = speed[flat_from]
    throttle[flat_from:flat_to] = 100.0
    dist = np.zeros(40)
    for i in range(1, 40):
        dist[i] = dist[i - 1] + speed[i] / 3.6 * (car_t[i] - car_t[i - 1])
    # a position row after every car row (but the last), 37% of the way to the next one
    pos_t = np.round((car_t[:-1] + (car_t[1:] - car_t[:-1]) * 0.37) * 1000) / 1000
    t = np.concatenate([car_t, pos_t])
    order = np.argsort(t, kind="stable")
    car = np.concatenate([np.ones(40, bool), np.zeros(39, bool)])[order]
    t = t[order]

    def merged(values: np.ndarray) -> np.ndarray:
        out = np.interp(t, car_t, values)  # fractional at the position rows unless flat
        out[car] = values
        return out

    distance = merged(dist)
    distance[~car] += 0.123  # not on the integration: the spline of the real merge
    return {
        "time": t,
        "rpm": merged(rpm),
        "speed": merged(speed),
        "throttle": merged(throttle),
        "distance": distance,
        "dataKey": "2026-Test Grand Prix-Race-VER-1",
    }, car


def _stored(blob: bytes) -> tuple[dict[str, Any], memoryview]:
    """The header and the buffers area of a ``tel.v3`` file."""
    from tif1.core_utils import columnar_telemetry as ct

    body = ct._decompress(blob)
    (head,) = ct._HEADER_SIZE.unpack_from(body, 0)
    header = orjson.loads(bytes(body[4 : 4 + head]))
    start = 4 + head
    start += -start % 8
    return header, body[start:]


def _distance_misses(blob: bytes) -> int:
    """Car rows whose ``distance`` the ``integ`` prediction does not hit exactly."""
    from tif1.core_utils import columnar_telemetry as ct

    header, buffers = _stored(blob)
    (column,) = [c for c in header["columns"] if c["key"] == "distance"]
    if column["enc"] not in ("integ", "integs"):  # the prediction lost to the plain values
        return sum(entry["arrays"]["time"][1] for entry in header["laps"])
    return int(np.count_nonzero(ct._buffer(column["res"], buffers)))


def _stored_car_rows(blob: bytes) -> np.ndarray:
    from tif1.core_utils import columnar_telemetry as ct

    header, buffers = _stored(blob)
    rows = sum(entry["arrays"]["time"][1] for entry in header["laps"])
    return np.unpackbits(ct._buffer(header["anchors"], buffers), count=rows).astype(bool)


def test_position_rows_with_whole_car_channels_are_not_car_rows(monkeypatch):
    from tif1.core_utils import columnar_telemetry as ct

    tel, car = _merged_lap(10, 20)
    looks_like_car = ct._whole(tel["rpm"]) & ct._whole(tel["speed"]) & ct._whole(tel["throttle"])
    assert int((looks_like_car & ~car).sum()) >= 8  # the flat stretch fools the whole-sample rule
    blob = ct.encode_driver_file({1: tel})
    assert np.array_equal(_stored_car_rows(blob), car)
    decoded = decode_driver_file(blob)[1]
    for key, values in tel.items():
        if isinstance(values, np.ndarray):
            assert decoded[key].view(np.int64).tobytes() == values.view(np.int64).tobytes(), key

    monkeypatch.setattr(ct, "_drop_false_car_rows", lambda mask, *_args: mask)
    before = ct.encode_driver_file({1: tel})
    assert np.array_equal(_stored_car_rows(before), looks_like_car)
    # every car row integrates again; with the false ones in the chain, the rows after them missed
    assert _distance_misses(blob) == 0
    assert _distance_misses(before) > 0


def test_a_true_car_row_that_misses_the_integration_stays():
    from tif1.core_utils import columnar_telemetry as ct

    tel, car = _merged_lap(10, 10)  # nothing flat
    rows = np.flatnonzero(car)
    tel["distance"][rows[5]] += 1.0  # the upstream sum went its own way at one car row
    mask = ct._whole(tel["rpm"]) & ct._whole(tel["speed"]) & ct._whole(tel["throttle"])
    kept = ct._drop_false_car_rows(
        mask, tel["time"], tel["speed"], tel["distance"], ct._Rows([tel["time"].size])
    )
    assert np.array_equal(kept, mask)


@needs_native
def test_files_written_before_the_filter_still_decode(monkeypatch):
    from tif1.core_utils import columnar_telemetry as ct

    tel, _car = _merged_lap(5, 25)
    monkeypatch.setattr(ct, "_drop_false_car_rows", lambda mask, *_args: mask)
    old = ct.encode_driver_file({1: tel})
    monkeypatch.undo()
    new = ct.encode_driver_file({1: tel})
    assert old != new
    a, b = decode_driver_file(old)[1], decode_driver_file(new)[1]
    for key, values in tel.items():
        if isinstance(values, np.ndarray):
            assert a[key].view(np.int64).tobytes() == values.view(np.int64).tobytes()
            assert b[key].view(np.int64).tobytes() == values.view(np.int64).tobytes()
