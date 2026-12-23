"""Mycenae M12: the polars frame-tier row written by polars' eager stream writer."""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pytest

import tif1.cache as cache_mod

# numpy before polars: polars imported first keeps a lazy numpy proxy, which breaks
# tests of the same worker that hide numpy (test_elis_e6_numpy_free_polars).
pytest.importorskip("numpy")
pl = pytest.importorskip("polars")
from polars.testing import assert_frame_equal  # noqa: E402

SRC = Path(cache_mod.__file__).resolve().parents[1]
REF = (2099, "Mock%20GP", "Race")
T0 = datetime.fromisoformat("2025-04-13T15:00:00")


def _frame(n: int = 300, *, ahead: bool = True, source: str = "car"):
    """A telemetry-shaped frame: every dtype the tier stores, with nulls."""
    clock = [timedelta(milliseconds=120 * i) for i in range(n)]
    return pl.DataFrame(
        {
            "Date": pl.Series([T0 + t for t in clock], dtype=pl.Datetime("ns")),
            "SessionTime": pl.Series(clock, dtype=pl.Duration("ns")),
            "DriverAhead": pl.Series(
                [None if i % 7 == 0 or not ahead else str(i % 20) for i in range(n)],
                dtype=pl.String,
            ),
            "Speed": pl.Series(
                [None if i % 11 == 0 else i / 3 for i in range(n)], dtype=pl.Float64
            ),
            "nGear": pl.Series([i % 9 for i in range(n)], dtype=pl.Int64),
            "Brake": pl.Series([i % 3 == 0 for i in range(n)], dtype=pl.Boolean),
            "Source": pl.Series([source] * n, dtype=pl.Categorical),
            "Status": pl.Series(["OnTrack"] * n, dtype=pl.Categorical),
        }
    )


FRAMES = {
    "telemetry": lambda: _frame(),
    "no_driver_ahead": lambda: _frame(40, ahead=False),
    "one_row": lambda: _frame(1),
    "empty": lambda: _frame(3).clear(),
    "long_strings": lambda: pl.DataFrame({"Driver": ["a driver name past twelve bytes", None]}),
    "no_dictionary": lambda: pl.DataFrame({"X": [1.5, None], "LapNumber": [1, 2]}),
}


def _written_without_pyarrow(frame) -> bytes:
    """The row of the new writer: its silent fallback fails the test."""

    def no_fallback(_frame):
        raise AssertionError("fell back to pyarrow's writer")

    with pytest.MonkeyPatch.context() as patched:
        patched.setattr(cache_mod, "_write_polars_ipc_arrow", no_fallback)
        return cache_mod._write_polars_ipc(frame)


@pytest.mark.parametrize("name", FRAMES)
def test_row_reads_as_the_pyarrow_row_through_every_reader(name):
    frame = FRAMES[name]()
    blob = _written_without_pyarrow(frame)
    arrow_blob = cache_mod._write_polars_ipc_arrow(frame)
    for read in (cache_mod._read_polars_ipc_row, cache_mod._read_polars_ipc, pl.read_ipc):
        got, expected = read(blob), read(arrow_blob)
        assert_frame_equal(got, frame)
        assert_frame_equal(got, expected)
        assert got.schema == expected.schema
        assert got.n_chunks("all") == expected.n_chunks("all")


def test_row_is_a_valid_arrow_file():
    pa = pytest.importorskip("pyarrow")
    from pyarrow import ipc

    frame = _frame()
    ours = ipc.open_file(pa.BufferReader(cache_mod._write_polars_ipc(frame)))
    theirs = ipc.open_file(pa.BufferReader(cache_mod._write_polars_ipc_arrow(frame)))
    assert ours.num_record_batches == theirs.num_record_batches == 1
    assert ours.schema.names == theirs.schema.names
    table = ours.read_all()
    table.validate(full=True)
    assert table.to_pydict() == theirs.read_all().to_pydict()


@pytest.mark.parametrize("writer", ["_write_polars_ipc", "_write_polars_ipc_arrow"])
def test_eager_stream_reader_takes_the_row(monkeypatch, writer):
    """The rows of this release, and those of earlier ones (pyarrow's writer)."""

    def no_fallback(*_args, **_kwargs):
        raise AssertionError("fell back to pl.read_ipc")

    monkeypatch.setattr(pl, "read_ipc", no_fallback)
    frame = _frame()
    blob = getattr(cache_mod, writer)(frame)
    assert_frame_equal(cache_mod._read_polars_ipc_row(blob), frame)


def _stream(frame) -> bytes:
    level = pl.CompatLevel.newest()
    return frame.write_ipc_stream(None, compression="lz4", compat_level=level).getvalue()


def test_other_layouts_are_refused():
    stream = _stream(_frame(20))
    damaged = [
        b"",
        b"not an arrow stream",
        stream[:100],
        stream[:-8],  # no end-of-stream marker
        stream + bytes(8),
        bytes(4) + stream[4:],
        stream[:-8] + stream,  # a second schema message
    ]
    assert cache_mod._ipc_file_from_stream(stream).startswith(b"ARROW1")
    for data in damaged:
        with pytest.raises(ValueError, match="Arrow IPC"):
            cache_mod._ipc_file_from_stream(data)


def test_row_carries_no_lz4_checksums():
    frame = _frame(20_000)
    stream, blob = _stream(frame), _written_without_pyarrow(frame)
    assert cache_mod._LZ4_CHECKSUM_HEADER in stream
    assert cache_mod._LZ4_CHECKSUM_HEADER not in blob
    assert cache_mod._LZ4_PLAIN_HEADER in blob
    for read in (cache_mod._read_polars_ipc_row, cache_mod._read_polars_ipc, pl.read_ipc):
        assert_frame_equal(read(blob), frame)


def test_other_buffers_are_stored_as_they_are():
    for buffer in (b"", b"\xff" * 8 + b"raw", bytes(8) + cache_mod._LZ4_PLAIN_HEADER + bytes(4)):
        assert cache_mod._lz4_without_checksums(buffer) == buffer
    header = bytes(8) + cache_mod._LZ4_CHECKSUM_HEADER + b"\0"
    with pytest.raises(ValueError, match="LZ4"):
        cache_mod._lz4_without_checksums(header + bytes(100))


def test_unusable_stream_falls_back_to_pyarrow(monkeypatch):
    frame = _frame()

    def refuse(_stream):
        raise ValueError("another layout")

    monkeypatch.setattr(cache_mod, "_ipc_file_from_stream", refuse)
    blob = cache_mod._write_polars_ipc(frame)
    assert blob == cache_mod._write_polars_ipc_arrow(frame)


@pytest.mark.parametrize("arrow_reader", [True, False])
@pytest.mark.parametrize("n_drivers", [1, 5])
def test_tier_round_trip_and_merge(tmp_path, monkeypatch, arrow_reader, n_drivers):
    monkeypatch.setattr(cache_mod, "_ipc_reader_prefers_arrow", lambda: arrow_reader)
    drivers = [f"D{i:02d}" for i in range(n_drivers)]
    first = [(d, lap, _frame(50 + lap)) for d in drivers for lap in (1, 3)]
    second = [(d, 2, _frame(70, source="pos")) for d in drivers]
    cache = cache_mod.Cache(tmp_path)
    try:
        assert cache.set_telemetry_frames_batch(*REF, first, lib="polars") == len(first)
        # A later wave of the same driver is merged with the stored laps.
        assert cache.set_telemetry_frames_batch(*REF, second, lib="polars") == len(second)
        stored = {(d, lap): f for d, lap, f in first + second}
        got = cache.get_telemetry_frames_batch(*REF, list(stored), lib="polars")
        assert got.keys() == stored.keys()
        for ref, frame in stored.items():
            assert_frame_equal(got[ref], frame)
    finally:
        cache.close()


_CHILD = """
import sys
from pathlib import Path
import polars as pl
from tif1.cache import Cache

frame = pl.DataFrame({"Speed": [1.0, None], "DriverAhead": ["1", None],
                      "Source": pl.Series(["car"] * 2, dtype=pl.Categorical)})
cache = Cache(Path(sys.argv[1]))
for lap in (1, 2):  # the second write merges the stored row
    assert cache.set_telemetry_frames_batch(2099, "G", "Race", [("VER", lap, frame)], lib="polars")
got = cache.get_telemetry_frames_batch(2099, "G", "Race", [("VER", 1), ("VER", 2)], lib="polars")
cache.close()
assert len(got) == 2 and all(f.equals(frame) for f in got.values())
print(sorted({"numpy", "pandas", "pyarrow"} & set(sys.modules)))
"""


def test_writing_a_row_imports_no_pyarrow(tmp_path):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("COV_", "COVERAGE_"))}
    env.update(PYTHONPATH=str(SRC), HOME=str(tmp_path), USERPROFILE=str(tmp_path))
    done = subprocess.run(
        [sys.executable, "-c", _CHILD, str(tmp_path / "cache")],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "[]"
