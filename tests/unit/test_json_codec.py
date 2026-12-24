"""The JSON library of ``core_utils/json_codec.py`` and the faults of orjson 3.13.0.

The overflow cases and the key case fail with orjson 3.13.0; all tests pass with
meteorjson 3.13.0. The overflow cases run in a child process with
``PYTHONMALLOC=debug``: it puts guard bytes behind each block and aborts when a
write passed the end, so a small overflow cannot stay unnoticed.
``TIF1_TEST_JSON_CODEC=orjson`` runs them against another installed library.
"""

from __future__ import annotations

import importlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest

from tif1.core_utils.json_codec import codec as _tif1_codec

CODEC = os.environ.get("TIF1_TEST_JSON_CODEC") or _tif1_codec.__name__
codec = importlib.import_module(CODEC)
ROOT = Path(__file__).resolve().parents[2]

_CHILD = """
import importlib, json, sys
import numpy as np

codec = importlib.import_module(sys.argv[1])


def numbers_after_strings():  # CVE-2026-111186
    for strings in range(290, 660):
        yield ["x" * 200] * strings + [2**64 - 1] * 80


def nested_lists():  # CVE-2026-120506
    nested = 1
    for _ in range(250):
        nested = [nested]
    for strings in (*range(305, 322), *range(628, 645)):
        for short in range(0, 150, 2):
            yield ["x" * 200] * strings + ["x" * 10] * short + [nested]


def float_arrays():  # CERT VU#691395
    for size in (*range(1, 400), *(2**k // 24 - back for k in range(10, 18) for back in range(12))):
        yield np.full(size, -1.2345678901234567e-300)


for value in globals()[sys.argv[2]]():
    out = codec.dumps(value, option=codec.OPT_SERIALIZE_NUMPY)
    expected = value.tolist() if isinstance(value, np.ndarray) else value
    assert json.loads(out) == expected
"""


@pytest.mark.parametrize("shape", ["numbers_after_strings", "nested_lists", "float_arrays"])
def test_dumps_stays_inside_its_buffer(shape: str) -> None:
    done = subprocess.run(
        [sys.executable, "-c", _CHILD, CODEC, shape],
        env={**os.environ, "PYTHONMALLOC": "debug"},
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr[:600]


def test_keys_with_equal_hashes_stay_apart() -> None:
    """CVE-2026-111182: two keys with one xxh3 hash; the second came back as the first."""
    tail = "6162636465666768696a6b6c6d6e6f70"
    first = bytes.fromhex("e8beac3920044b3e2d41412cf481ad9c" + tail).decode()
    second = bytes.fromhex("e9beac3920044b3e2c41412cf481ad9c" + tail).decode()
    assert codec.loads(json.dumps({first: 1, second: 2}).encode()) == {first: 1, second: 2}
    assert codec.loads(json.dumps({second: 2}).encode()) == {second: 2}


def test_released_memoryview_is_refused() -> None:
    """CVE-2026-111189."""
    view = memoryview(bytearray(b'{"a": 1}'))
    view.release()
    with pytest.raises(codec.JSONDecodeError):
        codec.loads(view)


def test_output_tif1_relies_on() -> None:
    dumps = codec.dumps
    option = codec.OPT_SERIALIZE_NUMPY
    assert (
        dumps({"b": [1, 2.5, None, True], "a": "é"}) == '{"b":[1,2.5,null,true],"a":"é"}'.encode()
    )
    assert dumps(np.array([1.0, np.nan, np.inf, 1e16, 1e-7]), option=option) == (
        b"[1.0,null,null,1e+16,1e-7]"
    )
    assert dumps(np.array([1, -2], dtype=np.int64), option=option) == b"[1,-2]"
    assert dumps({"x": {1}}, default=sorted) == b'{"x":[1]}'
    with pytest.raises(TypeError):
        dumps({1})
    with pytest.raises(codec.JSONDecodeError):
        codec.loads(b'{"a": NaN}')


def test_the_library_is_named_in_one_module() -> None:
    pattern = re.compile(r"^\s*(?:import|from)\s+(?:orjson|meteorjson)\b", re.MULTILINE)
    named = [
        path.relative_to(ROOT).as_posix()
        for path in sorted((ROOT / "src" / "tif1").rglob("*.py"))
        if pattern.search(path.read_text(encoding="utf-8"))
    ]
    assert named == ["src/tif1/core_utils/json_codec.py"]


def test_import_without_orjson() -> None:
    code = (
        "import sys; sys.modules['orjson'] = None; "
        "import tif1.events, tif1.core_utils.columnar_telemetry, tif1.core_utils.session_bundle"
    )
    done = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, encoding="utf-8", check=False
    )
    assert done.returncode == 0, done.stderr[-600:]
