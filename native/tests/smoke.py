"""Smoke test for an installed tif1-native wheel (needs only numpy).

Run by ``.github/workflows/native.yml`` on every built wheel: the decoder
types the channels, dictionary-encodes ``DriverAhead``, keeps the 0.1 list
shape without ``dict_channels``, and decodes from several threads (a
free-threaded interpreter must keep the GIL disabled after the import); the
liblz4 frame decoder decodes a linked frame into a caller-owned buffer; and the
columnar telemetry decoder gives every channel of three real laps bit for bit
(``make_tel_fixture.py`` writes the two fixture files).
"""

from __future__ import annotations

import hashlib
import json
import lzma
import sys
import sysconfig
import threading
import warnings
from pathlib import Path
from typing import Any, NamedTuple

import numpy as np

warnings.simplefilter("error", RuntimeWarning)  # a GIL re-enabled on import raises
import tif1_native  # noqa: E402

PAYLOAD = (
    b'{"tel":{"time":[0,0.25,0.5],"gear":[1,2,3],"speed":[1,2,"None"],'
    b'"DriverAhead":["None","44",null],"dataKey":"x"}}'
)
# Hand-built lz4 frames (python-lz4 accepts both): linked 64 KB blocks, no
# checksums; block 1 is "abcd" + a 12-byte match at offset 4 + "XXXXX", block 2
# a 12-byte match 21 bytes back (into block 1) + "YYYYY".
LZ4_CONTENT = b"abcdabcdabcdabcdXXXXX" + b"abcdabcdabcdYYYYY"
_LZ4_BLOCKS = bytes.fromhex("0d000000486162636404005058585858580900000008150050595959595900000000")
LZ4_FRAME_SIZED = bytes.fromhex("04224d1848402600000000000000" + "3f") + _LZ4_BLOCKS
LZ4_FRAME_UNSIZED = bytes.fromhex("04224d184040" + "c0") + _LZ4_BLOCKS

# A block and a much shorter one without the content size: decoding the first in place
# writes past the end of the second (0.4.0 left one changed byte there).
LZ4_FRAME_SHORT_LAST = bytes.fromhex(
    "04224d184040c019000000fe00a8eee28c22753c3373b5f1dd8cbbb4070053c4596a7f80010000000000000000"
)

FIXTURE = Path(__file__).with_name("tel_v3")
TEL_KERNELS = ("accx", "ahead", "apply", "decode_file", "integ", "interp", "lateral", "spline")


class Codes(NamedTuple):
    """What tif1 passes as ``dict_factory``: int32 codes into a category list."""

    codes: Any
    categories: list[str]


def checksums(laps: dict[int, dict[str, Any]]) -> dict[str, dict[str, str]]:
    """Lap -> channel -> dtype, length and SHA-256 of the values (any NaN counts as the same)."""
    out: dict[str, dict[str, str]] = {}
    for lap, tel in laps.items():
        sums = out[str(int(lap))] = {}
        for channel, value in tel.items():
            if isinstance(value, np.ndarray):
                array, extra = value, ""
            elif hasattr(value, "codes"):
                array, extra = np.asarray(value.codes), json.dumps(list(value.categories))
            else:
                sums[channel] = json.dumps(value)
                continue
            if array.dtype.kind == "f":
                array = np.where(np.isnan(array), np.nan, array)
            digest = hashlib.sha256(array.astype(array.dtype.newbyteorder("<")).tobytes())
            digest.update(extra.encode())
            sums[channel] = f"{array.dtype.name} {array.size} {digest.hexdigest()}"
    return out


def check_columnar_telemetry() -> None:
    missing = [name for name in TEL_KERNELS if not hasattr(tif1_native, f"tel_{name}")]
    assert not missing, f"the wheel lacks tel_* functions: {missing}"
    body = lzma.decompress(FIXTURE.with_suffix(".body.xz").read_bytes())
    expected = json.loads(FIXTURE.with_suffix(".json").read_text(encoding="utf-8"))
    decoded = checksums(tif1_native.tel_decode_file(body, Codes))
    wrong = [
        f"lap {lap} {channel}"
        for lap, sums in expected.items()
        for channel, digest in sums.items()
        if decoded.get(lap, {}).get(channel) != digest
    ]
    assert not wrong, f"decoded values differ from the lap JSON: {wrong}"
    assert {k: list(v) for k, v in decoded.items()} == {k: list(v) for k, v in expected.items()}
    try:
        tif1_native.tel_decode_file(body[: len(body) // 2], Codes)
    except ValueError:
        pass
    else:  # pragma: no cover - contract violation
        raise AssertionError("a truncated file must raise ValueError")


def main() -> None:
    tel = tif1_native.decode_telemetry(PAYLOAD, ["speed"], ["DriverAhead"])["tel"]
    assert tel["time"].dtype == np.float64
    assert tel["gear"].dtype == np.int64
    assert tel["speed"].dtype == np.float64
    assert np.isnan(tel["speed"][2])
    codes, categories = tel["DriverAhead"]
    assert codes.dtype == np.int32
    assert codes.tolist() == [0, 1, -1]
    assert categories == ["None", "44"]
    assert tel["dataKey"] == "x"
    legacy = tif1_native.decode_telemetry(PAYLOAD, ["speed"])["tel"]["DriverAhead"]
    assert legacy == ["None", "44", None]
    try:
        tif1_native.decode_telemetry(b'{"a":[1,"x"]}')
    except ValueError:
        pass
    else:  # pragma: no cover - contract violation
        raise AssertionError("mixed numeric/string channel must raise ValueError")
    # Objects nested without end are refused (0.4.0 ran out of stack and ended the process).
    for depth in (100, 1_000_000):
        try:
            tif1_native.decode_telemetry(b'{"a":' * depth + b"1" + b"}" * depth)
        except ValueError:
            pass
        else:  # pragma: no cover - contract violation
            raise AssertionError("deeply nested objects must raise ValueError")

    results: list[object] = []
    threads = [
        threading.Thread(target=lambda: results.append(tif1_native.decode_telemetry(PAYLOAD)))
        for _ in range(8)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(results) == 8

    # liblz4 (built by cc into the wheel): a two-block linked frame, the second
    # block's match reaching into the first (the in-place dictionary), with and
    # without the content size; the destination's tail stays untouched.
    for frame in (LZ4_FRAME_SIZED, LZ4_FRAME_UNSIZED):
        dst = bytearray(b"\xaa" * (len(LZ4_CONTENT) + 16))
        assert tif1_native.lz4_frame_decompress_into(frame, dst) == len(LZ4_CONTENT)
        assert bytes(dst) == LZ4_CONTENT + b"\xaa" * 16
    dst = bytearray(b"\xaa" * 4096)
    size = tif1_native.lz4_frame_decompress_into(LZ4_FRAME_SHORT_LAST, dst)
    assert bytes(dst[size:]) == b"\xaa" * (4096 - size)
    try:
        tif1_native.lz4_frame_decompress_into(LZ4_FRAME_SIZED, bytearray(len(LZ4_CONTENT) - 1))
    except ValueError:
        pass
    else:  # pragma: no cover - contract violation
        raise AssertionError("a too-small destination must raise ValueError")

    check_columnar_telemetry()

    free_threaded = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
    if free_threaded:
        assert not sys._is_gil_enabled(), "importing tif1_native re-enabled the GIL"
    print(
        f"tif1-native {tif1_native.__version__} OK on {sys.version.split()[0]}"
        f"{' (free-threaded)' if free_threaded else ''}"
    )


if __name__ == "__main__":
    main()
