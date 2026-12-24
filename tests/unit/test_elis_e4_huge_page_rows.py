"""Elis E4: ``tif1_native.lz4_frame_decompress_into`` (tif1-native >= 0.2.1).

It decodes a python-lz4 frame into a caller-owned buffer. Which buffer the
frame-tier rows use is covered by ``test_nemea_nm1.py``. Every test is
offline and skips without the extension.
"""

from __future__ import annotations

import numpy as np
import pytest

from tif1.core_utils import json_utils

lz4_frame = pytest.importorskip("lz4.frame")

native_into = json_utils.NATIVE_LZ4_DECOMPRESS_INTO
needs_native = pytest.mark.skipif(
    native_into is None, reason="tif1-native >= 0.2.1 (lz4_frame_decompress_into) not installed"
)


def _telemetry_like(n_bytes: int, seed: int = 0) -> bytes:
    """Compressible float64 columns with runs and noise (like a driver row body)."""
    rng = np.random.default_rng(seed)
    n = n_bytes // 8
    steps = np.repeat(rng.normal(size=n // 16 + 1), 16)[:n]
    noise = rng.normal(size=n) * (rng.random(n) < 0.3)
    return (np.cumsum(steps) + noise).astype("float64").tobytes()[:n_bytes]


def _frame(content: bytes, **kwargs) -> bytes:
    return lz4_frame.compress(content, compression_level=0, **kwargs)


@needs_native
@pytest.mark.parametrize(
    "kwargs",
    [
        {},  # python-lz4's defaults: linked 64 KB blocks, content size stored
        {"block_linked": False},
        {"block_size": lz4_frame.BLOCKSIZE_MAX256KB},
        {"block_size": lz4_frame.BLOCKSIZE_MAX1MB},
        {"block_size": lz4_frame.BLOCKSIZE_MAX4MB},
        {"store_size": False},
    ],
)
def test_decompress_into_matches_python_lz4(kwargs) -> None:
    content = _telemetry_like(3 * 1024 * 1024 + 123)
    blob = _frame(content, **kwargs)
    dst = bytearray(len(content))
    assert native_into(blob, dst) == len(content)
    assert bytes(dst) == content == lz4_frame.decompress(blob)


@needs_native
def test_decompress_into_matches_pyarrow_codec_bytes() -> None:
    pa = pytest.importorskip("pyarrow")
    content = _telemetry_like(2 * 1024 * 1024 + 7, seed=3)
    blob = _frame(content)
    expected = pa.Codec("lz4").decompress(blob, decompressed_size=len(content)).to_pybytes()
    dst = bytearray(len(content))
    native_into(memoryview(blob), memoryview(dst))
    assert bytes(dst) == expected


@needs_native
def test_incompressible_blocks_are_stored_raw_and_decode() -> None:
    content = np.random.default_rng(1).bytes(300_000)
    blob = _frame(content)
    dst = bytearray(len(content))
    assert native_into(blob, dst) == len(content)
    assert bytes(dst) == content


@needs_native
def test_larger_destination_keeps_its_tail_untouched() -> None:
    content = _telemetry_like(200_000)
    dst = bytearray(b"\xaa" * (len(content) + 5000))
    assert native_into(_frame(content), dst) == len(content)
    assert bytes(dst[: len(content)]) == content
    assert dst[len(content) :] == b"\xaa" * 5000


@needs_native
@pytest.mark.parametrize("store_size", [True, False])
def test_too_small_destination_raises(store_size: bool) -> None:
    content = _telemetry_like(200_000)
    with pytest.raises(ValueError, match="too small"):
        native_into(_frame(content, store_size=store_size), bytearray(len(content) - 1))


@needs_native
def test_read_only_destination_raises() -> None:
    content = _telemetry_like(10_000)
    with pytest.raises(ValueError, match="read-only"):
        native_into(_frame(content), bytes(len(content)))


@needs_native
@pytest.mark.parametrize(
    "kwargs", [{"content_checksum": True}, {"block_checksum": True}], ids=["content", "block"]
)
def test_checksummed_frames_are_unsupported(kwargs) -> None:
    content = _telemetry_like(10_000)
    with pytest.raises(ValueError, match="unsupported"):
        native_into(_frame(content, **kwargs), bytearray(len(content)))


@needs_native
def test_corrupt_frames_raise() -> None:
    content = _telemetry_like(300_000)
    blob = bytearray(_frame(content))
    with pytest.raises(ValueError, match="corrupt lz4 frame"):
        native_into(bytes(blob[: len(blob) // 2]), bytearray(len(content)))  # truncated
    with pytest.raises(ValueError, match="not an lz4 frame"):
        native_into(b"not an lz4 frame", bytearray(100))
    rng = np.random.default_rng(7)
    for _ in range(50):  # scrambled bodies: an error, never a crash
        damaged = bytearray(blob)
        for at in rng.integers(15, len(damaged), size=20):
            damaged[at] ^= 0xFF
        try:
            native_into(bytes(damaged), bytearray(len(content)))
        except ValueError:
            pass
