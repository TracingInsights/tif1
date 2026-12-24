"""Nemea NM1: the buffer a big pandas driver row is decompressed into.

Every row takes the pyarrow codec on pyarrow's system pool, on the caller's
thread and in the decompression workers; no buffer is advised for huge pages.
Offline.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest

from tif1 import cache
from tif1.core_utils import frame_narrow

MB = 1024 * 1024


def _content(n_bytes: int) -> bytes:
    rng = np.random.default_rng(5)
    return np.repeat(rng.normal(size=n_bytes // 64 + 1), 8).tobytes()[:n_bytes]


def _plain_row(size: int) -> tuple[bytes, bytes]:
    lz4_frame = pytest.importorskip("lz4.frame")  # Python 3.15 stores the rows with zstd
    content = _content(size)
    return content, lz4_frame.compress(content, compression_level=0)


def _narrowed_row(size: int, expanded: int) -> tuple[bytes, bytes]:
    content, frame = _plain_row(size)
    return content, frame_narrow.row_prefix((expanded, 0, 0, ())) + frame


@pytest.mark.parametrize("size", [MB, 3 * MB + 11])
@pytest.mark.parametrize("in_worker", [False, True])
def test_rows_decompress_to_their_content(size, in_worker) -> None:
    codec = cache._pa_lz4_codec()
    if in_worker and not cache._can_decompress_in_parallel(codec):
        pytest.skip("no pyarrow lz4 codec or one worker")

    def run(function, *args):
        if in_worker:
            return cache._decompress_pool().submit(function, *args).result()
        return function(*args)

    content, blob = _plain_row(size)
    driver, buffer = run(cache._decompress_row, ("VER", blob), codec)
    assert driver == "VER"
    assert not memoryview(buffer).readonly
    assert bytes(memoryview(buffer)) == content
    content, blob = _narrowed_row(size, size + MB)
    for used in (codec, None):
        buffer = memoryview(run(cache._expand_narrow_row, blob, used))
        assert not buffer.readonly
        assert len(buffer) == size + MB
        assert bytes(buffer[:size]) == content


@pytest.mark.parametrize("size", [MB, 3 * MB])
def test_a_corrupt_row_is_dropped(size) -> None:
    """A truncated row raised pyarrow's ``OSError`` through the read before NM1."""
    _full, blob = _plain_row(size)
    assert cache._decompress_row(("VER", blob[: len(blob) // 2]), cache._pa_lz4_codec()) is None


def test_a_header_with_an_impossible_size_is_dropped() -> None:
    _full, blob = _plain_row(MB)
    assert cache._lz4_frame_content_size(blob) == MB
    huge = blob[:6] + (2**63).to_bytes(8, "little") + blob[14:]
    assert cache._decompress_row(("VER", huge), cache._pa_lz4_codec()) is None


@pytest.mark.parametrize("narrowed", [False, True])
def test_a_cut_row_in_the_tier_is_a_cache_miss(tmp_path, narrowed) -> None:
    """The three reads of a driver row answer as if the row was not there."""
    pd = pytest.importorskip("pandas")
    from tif1.core_utils import frame_codec

    key = (2025, "Test", "Race")
    clock = pd.to_timedelta(np.arange(400) * 200, unit="ms").as_unit("ns")
    frame = pd.DataFrame({"SessionTime": clock, "Speed": np.random.default_rng(1).random(400)})
    store = cache.Cache(tmp_path)
    try:
        assert store._set_driver_frames(*key, [("VER", 1, frame)])[1] == 1
        if narrowed:
            row = store.conn.execute("SELECT frame FROM telemetry_frames_drv").fetchone()[0]
        else:
            content, _left = frame_codec.encode_driver_frames([(1, frame)])
            row = cache._compress_driver_row(None, content)
        assert (row[:4] == frame_narrow.NARROW_MAGIC) is narrowed
        for stored, readable in ((row, True), (row[: len(row) * 2 // 3], False)):
            store.conn.execute("UPDATE telemetry_frames_drv SET frame = ?", (stored,))
            store.conn.commit()
            merged = store.get_driver_merged_frame(*key, "VER", [1])
            batch = store.get_telemetry_frames_batch(*key, [("VER", 1)], lib="pandas")
            rows = store.get_telemetry_frame_rows(*key, ["VER"])
            assert (merged is not None, len(batch), len(rows)) == (readable, readable, readable)
    finally:
        store.close()


_FLAGS = """
import sys

import numpy as np

sys.path.insert(0, sys.argv[2])
from test_nemea_nm1 import MB, _narrowed_row, _plain_row

from tif1 import cache

if sys.argv[1] == "narrowed":
    buffer = cache._expand_narrow_row(_narrowed_row(40 * MB, 41 * MB)[1], cache._pa_lz4_codec())
else:
    buffer = cache._decompress_row(("VER", _plain_row(40 * MB)[1]), cache._pa_lz4_codec())[1]
middle = np.frombuffer(buffer, dtype=np.uint8).ctypes.data + 20 * MB
inside = False
for line in open("/proc/self/smaps", encoding="utf-8"):
    head = line.split(" ", 1)[0]
    if "-" in head and not head.endswith(":"):
        low, high = (int(part, 16) for part in head.split("-"))
        inside = low <= middle < high
    elif inside and line.startswith("VmFlags:"):
        print(line)
"""


@pytest.mark.skipif(not Path("/proc/self/smaps").exists(), reason="needs Linux' /proc")
@pytest.mark.parametrize("row", ["plain", "narrowed"])
def test_no_row_buffer_is_advised_for_huge_pages(row) -> None:
    """The memory a big row lands in carries no ``hg`` (``MADV_HUGEPAGE``) flag.

    In a process of its own and without numpy's advice for its arrays: the C
    library can give freed memory of an array, still flagged, to the buffer.
    """
    pytest.importorskip("lz4.frame")  # the child process cannot skip
    done = subprocess.run(
        [sys.executable, "-W", "ignore", "-c", _FLAGS, row, str(Path(__file__).parent)],
        env={**os.environ, "NUMPY_MADVISE_HUGEPAGE": "0"},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr[-2000:]
    flags = done.stdout.split()
    assert flags[0] == "VmFlags:"
    assert "hg" not in flags


def test_decoded_frames_keep_views_of_the_row_buffer() -> None:
    """Why the buffers are not pooled: a lap frame outlives the read and shares its memory."""
    pytest.importorskip("lz4.frame")  # a zstd row (Python 3.15) is read-only and copied
    pd = pytest.importorskip("pandas")
    from tif1.core_utils import frame_codec

    frames = [
        (lap, pd.DataFrame({"Speed": np.arange(50.0) + lap, "X": np.arange(50.0)}))
        for lap in (1, 2)
    ]
    prefix, content, leftovers = frame_codec.encode_driver_row(frames)
    assert leftovers == []
    raw = cache._decompress_frame_blob(cache._compress_driver_row(prefix, content))
    held = frame_codec.DriverFrameSource(raw).frame(2)
    assert np.shares_memory(held["Speed"].to_numpy(), np.frombuffer(raw, dtype=np.uint8))
