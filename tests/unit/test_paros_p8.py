"""Paros P8: the encoder of the columnar telemetry files in the data pipeline.

The faster encoder must write the bytes the earlier one wrote: the short
search for a lap's start date and the reuse of a candidate's buffers are
compared with the earlier code, kept here as the reference. The tool
``tools/data/encode_driver_telemetry.py`` is run on a small repository folder:
many sessions, skipped files, a stopped run, worker processes and a file that
fails its check.
"""

from __future__ import annotations

import gzip
import importlib
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import meteorjson as orjson
import numpy as np
import pytest

from tif1.core_utils import columnar_telemetry as ct
from tif1.core_utils import json_utils
from tif1.core_utils.json_utils import DictionaryChannel, decode_telemetry_payload

_TOOLS = Path(__file__).resolve().parents[2] / "tools" / "data"
_TOOL = _TOOLS / "encode_driver_telemetry.py"
_START_NS = 1_744_556_400_123_456_789

# -- the codec ---------------------------------------------------------------------


def _lap(seed: int, n_car: int = 120, start_ns: int = _START_NS, shift_ms: int = 0) -> dict:
    """A lap like fastf1's merge: whole car rows, ``numpy.interp`` over dates at the others."""
    rng = np.random.default_rng(seed)
    car_ms = np.cumsum(rng.integers(200, 300, n_car)) + shift_ms
    span = int(car_ms[-1] - shift_ms)
    pos_ms = np.setdiff1d(np.sort(rng.choice(span, n_car, replace=False)) + shift_ms, car_ms)
    t_ms = np.union1d(car_ms, pos_ms)
    car = np.isin(t_ms, car_ms)
    dates = (start_ns + t_ms * 1_000_000).astype(np.float64)

    def car_channel(values: np.ndarray) -> np.ndarray:
        out = np.interp(dates, dates[car], values)
        out[car] = values
        return out

    speed = car_channel(np.clip(np.cumsum(rng.integers(-8, 9, n_car)) + 200, 0, 340) * 1.0)
    distance = np.cumsum(np.diff(t_ms, prepend=t_ms[0]) / 1000.0 * speed / 3.6)
    pos = ~car
    x = np.empty(t_ms.size)
    x[pos] = np.cumsum(rng.integers(-40, 41, int(pos.sum())))
    x[car] = ct._spline_lap(dates[pos], x[pos], dates[car])
    return {
        "time": t_ms / 1000.0,
        "rpm": car_channel(rng.integers(8000, 12000, n_car) * 1.0),
        "speed": speed,
        "gear": rng.integers(1, 9, t_ms.size),
        "throttle": car_channel(rng.integers(0, 101, n_car) * 1.0),
        "distance": distance,
        "rel_distance": distance / 5412.3,
        "DriverAhead": DictionaryChannel(
            rng.integers(0, 2, t_ms.size).astype(np.int32), ["1", "None"]
        ),
        "DistanceToDriverAhead": car_channel(rng.random(n_car) * 300),
        "acc_x": ct._accx_predict(speed, t_ms / 1000.0, ct._Rows([t_ms.size])),
        "x": x,
        "dataKey": f"2025-Test-Race-VER-{seed}",
    }


def _find_lap_starts_reference(
    time: np.ndarray, rpm: np.ndarray, anchors: Any, rows: Any
) -> np.ndarray:
    """The search as it was: all 512 offsets of every lap."""
    starts = np.full(rows.sizes.size, ct._DATE_BASE, dtype=np.int64)
    predicted, j0, j1 = ct._interp_rows(anchors)
    lap_of = np.repeat(np.arange(rows.sizes.size), rows.sizes)
    with np.errstate(invalid="ignore"):
        ms = np.rint(time * 1000.0)
        usable = np.abs(ms) < ct._MS_LIMIT
    ns = np.where(usable, ms, 0.0).astype(np.int64) * np.int64(1_000_000)
    offsets = np.arange(ct._DATE_CANDIDATES, dtype=np.int64)[:, None]

    def dates_at(index: np.ndarray) -> np.ndarray:
        return (ct._DATE_BASE + offsets + ns[index][None, :]).astype(np.float64)

    for lap in range(rows.sizes.size):
        mine = lap_of[predicted] == lap
        if not mine.any():
            continue
        at, left, right = predicted[mine], j0[mine], j1[mine]
        if not (usable[at].all() and usable[left].all() and usable[right].all()):
            continue
        x, x0, x1 = dates_at(at), dates_at(left), dates_at(right)
        y0, y1 = rpm[left], rpm[right]
        with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
            guess = (y1 - y0) / (x1 - x0) * (x - x0) + y0
        hits = (guess.view(np.int64) == rpm[at].view(np.int64)).sum(axis=1)
        starts[lap] = ct._DATE_BASE + int(np.argmax(hits))
    return starts


def _encode_smallest_reference(
    key: str, values: np.ndarray, context: Any, body: Any, predict: bool
) -> dict[str, Any]:
    """The choice as it was: every candidate tried, the winner encoded a second time."""
    candidates: list[Any] = [None]
    if predict:
        candidates = [*ct._PREDICTED[key], None]
    best: tuple[int, Any] | None = None
    if len(candidates) > 1:
        for candidate in candidates:
            trial = ct._Body()
            if candidate is None:
                ct._encode_float(values, trial)
            elif ct._encode_predicted(*candidate, values, context, trial) is None:
                continue
            size = len(ct._zstd_compress_level(b"".join(trial.chunks), 3))
            if best is None or size < best[0]:
                best = (size, candidate)
    choice = None if best is None else best[1]
    if choice is not None:
        descriptor = ct._encode_predicted(*choice, values, context, body)
        if descriptor is not None:
            return descriptor
    return ct._encode_float(values, body)


def _search_inputs(laps: list[dict]) -> tuple[np.ndarray, np.ndarray, Any, Any]:
    time = np.concatenate([lap["time"] for lap in laps])
    rpm = np.concatenate([lap["rpm"] for lap in laps])
    whole = np.ones(time.size, dtype=bool)
    for name in ("rpm", "speed", "throttle"):
        whole &= ct._whole(np.concatenate([lap[name] for lap in laps]))
    rows = ct._Rows([lap["time"].size for lap in laps])
    return time, rpm, ct._Anchors(whole, rows), rows


def test_offsets_of_one_run_round_every_date_alike():
    starts = ct._date_offsets()
    assert starts[0] == 0
    assert 8 <= starts.size <= 32
    assert np.all(np.diff(starts) > 0)
    run_start = starts[np.searchsorted(starts, np.arange(512), side="right") - 1]
    rng = np.random.default_rng(1)
    ms = np.concatenate(
        [
            np.arange(16),
            rng.integers(0, 10_000_000, 4000),
            rng.integers(ct._DATE_NS_MIN // 10**6 + 1, ct._DATE_NS_MAX // 10**6, 4000),
            [ct._DATE_NS_MIN // 10**6 + 1, ct._DATE_NS_MAX // 10**6 - 1],
        ]
    )
    ns = ms.astype(np.int64) * 1_000_000
    assert ns.min() >= ct._DATE_NS_MIN
    assert ns.max() < ct._DATE_NS_MAX
    offsets = np.arange(512, dtype=np.int64)[:, None]
    every = (ct._DATE_BASE + offsets + ns[None, :]).astype(np.float64)
    first = (ct._DATE_BASE + run_start[:, None] + ns[None, :]).astype(np.float64)
    assert np.array_equal(every, first)
    # and two runs differ somewhere: no run could be dropped
    assert np.unique(every, axis=0).shape[0] == starts.size


@pytest.mark.parametrize(
    "shift_ms",
    [0, 3_600_000, -90_000, 600_000_000_000],
    ids=["a-lap", "an-hour", "before-zero", "outside-the-range"],
)
def test_the_short_search_finds_the_start_of_the_full_search(shift_ms):
    rng = np.random.default_rng(shift_ms % 1000)
    laps = [
        _lap(seed, start_ns=_START_NS + int(rng.integers(0, 512)), shift_ms=shift_ms)
        for seed in range(1, 9)
    ]
    time, rpm, anchors, rows = _search_inputs(laps)
    found = ct._find_lap_starts(time, rpm, anchors, rows)
    assert found.tolist() == _find_lap_starts_reference(time, rpm, anchors, rows).tolist()
    if shift_ms < 10**9:
        assert len(set(found.tolist())) > 1  # the laps do start at different offsets


def test_a_lap_without_rows_between_car_rows_keeps_the_base_date():
    lap = _lap(3)
    car_only = {key: value for key, value in lap.items() if key != "dataKey"}
    keep = ct._whole(lap["rpm"]) & ct._whole(lap["speed"]) & ct._whole(lap["throttle"])
    for key, value in car_only.items():
        car_only[key] = (
            DictionaryChannel(value.codes[keep], value.categories)
            if isinstance(value, DictionaryChannel)
            else value[keep]
        )
    time, rpm, anchors, rows = _search_inputs([car_only, _lap(4)])
    found = ct._find_lap_starts(time, rpm, anchors, rows)
    assert found[0] == ct._DATE_BASE
    assert found.tolist() == _find_lap_starts_reference(time, rpm, anchors, rows).tolist()


@pytest.mark.parametrize("odd_lap", [False, True], ids=["merged-laps", "with-an-odd-lap"])
@pytest.mark.parametrize("level", [3, 19])
def test_the_encoder_writes_the_bytes_of_the_two_pass_encoder(monkeypatch, level, odd_lap):
    laps = {lap: _lap(lap, start_ns=_START_NS + 37 * lap) for lap in range(1, 6)}
    if odd_lap:  # no car channels in one lap: the file has no predicted columns
        laps[6] = {"time": np.arange(4.0), "speed": np.array([1.5, 2.25, np.nan, 3.0])}
    blob = ct.encode_driver_file(laps, level=level)
    with monkeypatch.context() as patch:
        patch.setattr(ct, "_encode_smallest", _encode_smallest_reference)
        patch.setattr(
            ct,
            "_lap_start_ties",
            lambda *args: [
                np.array([start - ct._DATE_BASE]) for start in _find_lap_starts_reference(*args)
            ],
        )
        reference = ct.encode_driver_file(laps, level=level)
    assert blob == reference
    body = ct._decompress(blob)
    (size,) = ct._HEADER_SIZE.unpack_from(body, 0)
    encodings = {
        column["key"]: column["enc"]
        for column in orjson.loads(bytes(body[4 : 4 + size]))["columns"]
    }
    if not odd_lap:  # the adopted candidates cover the predicted encodings
        assert {"interp", "spline", "ratio", "accx"} <= set(encodings.values())
    decoded = ct.decode_driver_file(blob)
    assert sorted(decoded) == sorted(laps)
    for lap, tel in laps.items():
        for key, value in tel.items():
            if isinstance(value, np.ndarray):
                assert decoded[lap][key].tobytes() == value.tobytes(), key


def test_adopted_buffers_are_moved_behind_the_body():
    body, trial = ct._Body(), ct._Body()
    body.add(np.arange(3, dtype=np.int16))
    descriptor = {
        "enc": "interp",
        "time": "time",
        "anchor": {"enc": "split", "mask": trial.add(np.arange(5, dtype=np.uint8))},
        "rest": {"enc": "f64", "buf": trial.add(np.arange(2.0))},
        "res": trial.add(np.arange(7, dtype=np.uint16)),
    }
    direct = ct._Body()
    direct.add(np.arange(3, dtype=np.int16))
    want = {
        "enc": "interp",
        "time": "time",
        "anchor": {"enc": "split", "mask": direct.add(np.arange(5, dtype=np.uint8))},
        "rest": {"enc": "f64", "buf": direct.add(np.arange(2.0))},
        "res": direct.add(np.arange(7, dtype=np.uint16)),
    }
    assert body.adopt(trial, descriptor) == want
    assert b"".join(body.chunks) == b"".join(direct.chunks)
    assert body.size == direct.size


# -- the tool ----------------------------------------------------------------------

_native = pytest.mark.skipif(
    not json_utils.native_columnar_decoder_available(),
    reason="the tool's --verify needs tif1-native >= 0.4.0",
)


@pytest.fixture
def tool(monkeypatch):
    monkeypatch.syspath_prepend(str(_TOOLS))
    sys.modules.pop("encode_driver_telemetry", None)
    module = importlib.import_module("encode_driver_telemetry")
    yield module
    sys.modules.pop("encode_driver_telemetry", None)


def _payload(seed: int) -> bytes:
    lap = _lap(seed, 30)
    tel = {
        key: value.tolist() if isinstance(value, np.ndarray | DictionaryChannel) else value
        for key, value in lap.items()
    }
    return orjson.dumps({"tel": tel})


def _repository(root: Path, laps: int = 12) -> Path:
    """Two sessions of two drivers under ``root/2025``; one lap file is gzipped."""
    repo = root / "2025"
    seed = 0
    for gp, session in (("Test Grand Prix", "Qualifying"), ("Test Grand Prix", "Race")):
        for driver in ("NOR", "VER"):
            folder = repo / gp / session / driver
            folder.mkdir(parents=True)
            for lap in range(1, laps + 1):
                seed += 1
                (folder / f"{lap}_tel.json").write_bytes(_payload(seed))
            last = folder / f"{laps}_tel.json"
            (folder / f"{laps}_tel.json.gz").write_bytes(gzip.compress(last.read_bytes()))
            last.unlink()
    (repo / "Test Grand Prix" / "Race" / "drivers.json").write_bytes(b"{}")
    return repo


def _files(root: Path) -> dict[str, bytes]:
    return {
        path.relative_to(root).as_posix(): path.read_bytes() for path in sorted(root.rglob("*.bin"))
    }


def _assert_decodes_to_the_json(repo: Path) -> None:
    for path in repo.rglob("tel.v3.*.bin"):
        for lap, tel in ct.decode_driver_file(path.read_bytes()).items():
            source = path.with_name(f"{lap}_tel.json")
            if source.exists():
                raw = source.read_bytes()
            else:
                raw = gzip.decompress(source.with_name(source.name + ".gz").read_bytes())
            want = decode_telemetry_payload(raw)["tel"]
            assert list(tel) == list(want)
            for key, value in want.items():
                if isinstance(value, np.ndarray):
                    assert tel[key].tobytes() == value.tobytes(), key
                elif isinstance(value, DictionaryChannel):
                    assert tel[key].tolist() == value.tolist(), key
                else:
                    assert tel[key] == value, key


@_native
def test_a_repository_run_writes_every_session_and_then_skips(tool, tmp_path, capsys):
    repo = _repository(tmp_path)
    assert tool.main(["--repo-dir", str(repo), "--verify"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 2
    assert lines[0].startswith(
        "2025/Test Grand Prix/Qualifying: 2 drivers, 24 laps, 4 files written, 0 skipped, "
    )
    assert lines[0].endswith(" s")
    assert ", written files verified exact in " in lines[0]
    assert lines[1].startswith("2025/Test Grand Prix/Race: 2 drivers, 24 laps, 4 files written, ")
    written = _files(repo)
    assert sorted(written) == sorted(
        f"Test Grand Prix/{session}/{driver}/tel.v3.{first}.bin"
        for session in ("Qualifying", "Race")
        for driver in ("NOR", "VER")
        for first in (1, 11)
    )
    _assert_decodes_to_the_json(repo)
    assert not list(repo.rglob("*.tmp"))

    stamps = {path: path.stat().st_mtime_ns for path in repo.rglob("*.bin")}
    assert tool.main(["--repo-dir", str(repo), "--verify"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert all("0 files written, 4 skipped" in line for line in lines)
    assert {path: path.stat().st_mtime_ns for path in repo.rglob("*.bin")} == stamps


@_native
def test_a_stopped_run_goes_on_and_new_laps_encode_their_file_again(tool, tmp_path, capsys):
    repo = _repository(tmp_path)
    assert tool.main(["--repo-dir", str(repo)]) == 0
    whole = _files(repo)
    # a stop: one file was never written, one was cut off under its temporary name
    race = repo / "Test Grand Prix" / "Race"
    (race / "VER" / "tel.v3.11.bin").unlink()
    (race / "NOR" / "tel.v3.1.bin").rename(race / "NOR" / "tel.v3.1.bin.tmp")
    cut = whole["Test Grand Prix/Race/NOR/tel.v3.1.bin"][:99]
    (race / "NOR" / "tel.v3.1.bin.tmp").write_bytes(cut)
    # a file that is not a file is encoded again
    (race / "VER" / "tel.v3.1.bin").write_bytes(b"cut")
    capsys.readouterr()
    assert tool.main(["--repo-dir", str(repo)]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert "0 files written, 4 skipped" in lines[0]
    assert "3 files written, 1 skipped" in lines[1]
    assert _files(repo) == whole
    assert not list(repo.rglob("*.tmp"))

    # a lap arrives later: only its file is written again
    (race / "VER" / "13_tel.json").write_bytes(_payload(99))
    assert tool.main(["--repo-dir", str(repo)]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert "25 laps, 1 files written, 3 skipped" in lines[1]
    after = _files(repo)
    changed = [name for name in after if after[name] != whole[name]]
    assert changed == ["Test Grand Prix/Race/VER/tel.v3.11.bin"]
    assert sorted(ct.decode_driver_file(after[changed[0]])) == [11, 12, 13]

    # --force writes everything, with the same bytes
    assert tool.main(["--repo-dir", str(repo), "--force"]) == 0
    assert "4 files written, 0 skipped" in capsys.readouterr().out.splitlines()[0]
    assert _files(repo) == after


@_native
def test_an_output_folder_and_a_file_without_laps(tool, tmp_path, capsys):
    repo = _repository(tmp_path)
    out = tmp_path / "out"
    assert tool.main(["--repo-dir", str(repo), "--out-dir", str(out)]) == 0
    assert not list(repo.rglob("*.bin"))
    assert len(_files(out)) == 8
    for lap in (11, 12):
        next((repo / "Test Grand Prix" / "Race" / "VER").glob(f"{lap}_tel.json*")).unlink()
    capsys.readouterr()
    assert tool.main(["--repo-dir", str(repo), "--out-dir", str(out)]) == 0
    captured = capsys.readouterr()
    assert "2025/Test Grand Prix/Race/VER/tel.v3.11.bin: no laps in the source" in captured.err
    assert (out / "Test Grand Prix" / "Race" / "VER" / "tel.v3.11.bin").exists()  # left alone


@_native
def test_one_session_and_worker_processes_write_the_same_files(tool, tmp_path, capsys):
    repo = _repository(tmp_path)
    session = repo / "Test Grand Prix" / "Race"
    one = tmp_path / "one"
    assert tool.main(["--json-dir", str(session), "--out-dir", str(one), "--verify"]) == 0
    line = capsys.readouterr().out.strip()
    assert line.startswith("2 drivers, 24 laps -> 4 files, ")
    assert ", verified exact in " in line
    assert sorted(_files(one)) == [f"{d}/tel.v3.{f}.bin" for d in ("NOR", "VER") for f in (1, 11)]

    two = tmp_path / "two"
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(p for p in sys.path if p)}
    command = [sys.executable, str(_TOOL), "--json-dir", str(session), "--out-dir", str(two)]
    result = subprocess.run(
        [*command, "--jobs", "2"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        env=env,
        check=False,
        timeout=120,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.startswith("2 drivers, 24 laps -> 4 files, ")
    assert _files(two) == _files(one)


@_native
def test_a_file_that_fails_its_check_is_not_written(tool, tmp_path, monkeypatch, capsys):
    repo = _repository(tmp_path)

    def wrong(blob: bytes) -> dict[int, dict[str, Any]]:
        laps = ct.decode_driver_file(blob)
        if 11 in laps and laps[11]["dataKey"].endswith("-11"):  # Qualifying, NOR only
            speed = laps[11]["speed"].copy()
            speed[3] = np.nextafter(speed[3], np.inf)
            laps[11]["speed"] = speed
        return laps

    monkeypatch.setattr(tool, "_DECODERS", (*tool._DECODERS, wrong))
    assert tool.main(["--repo-dir", str(repo), "--verify"]) == 1
    captured = capsys.readouterr()
    assert "ERROR 2025/Test Grand Prix/Qualifying/NOR/tel.v3.11.bin: AssertionError" in captured.err
    assert "lap 11: speed: values" in captured.err
    assert captured.err.count("ERROR ") == 1
    assert "3 files written" in captured.out.splitlines()[0]
    assert ", FAILED in " in captured.out.splitlines()[0]
    assert "verified" not in captured.out.splitlines()[0]
    assert "4 files written" in captured.out.splitlines()[1]
    assert ", written files verified exact in " in captured.out.splitlines()[1]
    assert len(list(repo.rglob("*.bin"))) == 7
    assert not (repo / "Test Grand Prix" / "Qualifying" / "NOR" / "tel.v3.11.bin").exists()
    assert not list(repo.rglob("*.tmp"))

    def short(blob: bytes) -> dict[int, dict[str, Any]]:
        laps = ct.decode_driver_file(blob)
        laps.pop(12, None)
        return laps

    monkeypatch.setattr(tool, "_DECODERS", (short,))
    assert tool.main(["--repo-dir", str(repo), "--verify", "--force"]) == 1
    err = capsys.readouterr().err
    assert "laps [11] != [11, 12]" in err
    assert err.count("ERROR ") == 4  # every driver's second file, each reported


@_native
def test_a_short_lap_with_nine_accelerations_passes_the_check(tool, tmp_path, capsys):
    """2026: laps of under nine samples have nine ``acc_y`` and ``acc_z``, and no polars frame."""
    repo = _repository(tmp_path)
    path = repo / "Test Grand Prix" / "Race" / "VER" / "3_tel.json"
    tel = orjson.loads(path.read_bytes())["tel"]
    short = {key: value[:3] if isinstance(value, list) else value for key, value in tel.items()}
    short["acc_y"] = short["acc_z"] = [0.0] * 9
    path.write_bytes(orjson.dumps({"tel": short}))

    assert tool.main(["--repo-dir", str(repo), "--verify"]) == 0
    assert "ERROR" not in capsys.readouterr().err
    assert len(list(repo.rglob("*.bin"))) == 8
    _assert_decodes_to_the_json(repo)


@_native
def test_laps_that_left_the_source_write_no_file(tool, tmp_path, monkeypatch, capsys):
    repo = _repository(tmp_path, laps=3)
    read = tool._Source.read
    monkeypatch.setattr(
        tool._Source,
        "read",
        lambda self, laps: {k: v for k, v in read(self, laps).items() if k != 2},
    )
    assert tool.main(["--repo-dir", str(repo)]) == 1
    assert "laps [2] are gone" in capsys.readouterr().err
    assert not list(repo.rglob("*.bin"))


def test_file_laps_reads_the_header(tool):
    blob = ct.encode_driver_file({lap: _lap(lap, 20) for lap in (21, 22, 25)}, level=3)
    assert tool.file_laps(blob) == [21, 22, 25]
    assert tool.file_laps(blob[:40]) is None
    assert tool.file_laps(b"") is None


# -- the session bundle tool -------------------------------------------------------


@pytest.fixture
def bundle_tool(monkeypatch):
    monkeypatch.syspath_prepend(str(_TOOLS))
    sys.modules.pop("encode_session_bundle", None)
    module = importlib.import_module("encode_session_bundle")
    yield module
    sys.modules.pop("encode_session_bundle", None)


def test_an_unchanged_bundle_is_skipped_and_a_changed_one_is_written(bundle_tool, tmp_path, capsys):
    from tif1.core_utils.session_bundle import decode_bundle

    session = tmp_path / "2025" / "Test Grand Prix" / "Race"
    session.mkdir(parents=True)
    (session / "drivers.json").write_bytes(b'{"drivers": [{"driver": "VER"}]}')
    (session / "weather.json").write_bytes(b'{"wT": [1.5, 2.5]}')
    command = ["--year", "2025", "--session-dir", str(session), "--verify", "--skip-unchanged"]
    assert bundle_tool.main([*command, "--built-at", "1000"]) == 0
    target = session / "session.v1.bin"
    first = target.read_bytes()
    assert decode_bundle(first).built_at == 1000.0
    assert not list(session.glob("*.tmp"))
    assert ", verified" in capsys.readouterr().out

    assert bundle_tool.main([*command, "--built-at", "2000"]) == 0
    captured = capsys.readouterr()
    assert captured.out.strip().endswith("2 entries, unchanged, skipped")
    assert "0 bundles" in captured.err
    assert "1 unchanged" in captured.err
    assert target.read_bytes() == first

    # without the option the bundle gets the new time, as before
    assert bundle_tool.main([*command[:-1], "--built-at", "2000"]) == 0
    assert decode_bundle(target.read_bytes()).built_at == 2000.0

    # a member changes, a member arrives, the file is cut: each is written again
    for change in ("edit", "add", "cut"):
        if change == "edit":
            (session / "weather.json").write_bytes(b'{"wT": [1.5, 3.5]}')
        elif change == "add":
            (session / "rcm.json").write_bytes(b'{"m": []}')
        else:
            target.write_bytes(target.read_bytes()[:30])
        capsys.readouterr()
        assert bundle_tool.main([*command, "--built-at", "3000"]) == 0
        assert ", unchanged, skipped" not in capsys.readouterr().out, change
        bundle = decode_bundle(target.read_bytes())
        assert bundle.built_at == 3000.0
        assert bundle.entries["weather.json"] == b'{"wT": [1.5, 3.5]}'
    assert set(bundle.entries) == {"drivers.json", "weather.json", "rcm.json"}
    assert bundle.absent == frozenset({"session_laptimes.json", "session_info.json"})
