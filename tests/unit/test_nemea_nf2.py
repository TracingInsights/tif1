"""Nemea NF2: what a warm polars ``laps`` / ``results`` read no longer loads.

A fresh interpreter reads a polars laps row from the cache and lists the modules
tif1 added to a process that already has polars: not ``tif1.models_shared``. The names ``tif1.core``
re-exports from it still resolve, from several threads at once too.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import pytest

from tif1 import cache as cache_mod
from tif1 import events
from tif1.core_utils import lazy_import
from tif1.core_utils.lazy_import import LazyPattern

pl = pytest.importorskip("polars")

_KEY = (2025, "Bahrain%20Grand%20Prix", "Race")
_CHILD = r"""
import json
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import polars

before = set(sys.modules)
import tif1
from tif1 import cache, core, events, models_polars

key = (2025, "Bahrain%20Grand%20Prix", "Race")
frame = cache.get_cache().get_laps_frame(*key, lib="polars")
event = tif1.get_session(2025, "Bahrain Grand Prix", "Race", lib="polars").event_name
added = sorted(set(sys.modules) - before)
sys.setswitchinterval(1e-6)  # the first read of the name, from eight threads at once
barrier = threading.Barrier(8)


def read(_):
    barrier.wait()
    return core.CircuitInfo.__name__


with ThreadPoolExecutor(8) as pool:
    threads = list(pool.map(read, range(8)))
circuit_info = core.CircuitInfo.__module__
print(
    json.dumps(
        {
            "rows": frame.rows(),
            "event": event,
            "added": added,
            "circuit_info": circuit_info,
            "same_class": core.CircuitInfo is sys.modules["tif1.models_shared"].CircuitInfo,
            "threads": threads,
        }
    )
)
"""


def test_polars_laps_read_loads_no_shared_models(tmp_path) -> None:
    frame = pl.DataFrame({"Driver": ["VER", "NOR"], "LapNumber": [1.0, 2.0]})
    writer = cache_mod.Cache(tmp_path)
    try:
        assert writer.set_laps_frame(*_KEY, frame, lib="polars") == 1
    finally:
        writer.close()
    env = {
        **os.environ,
        "TIF1_CACHE_DIR": str(tmp_path),
        "TIF1_OFFLINE_MODE": "true",
        "HOME": str(tmp_path),
        "PYTHONPATH": os.pathsep.join(p for p in sys.path if p),
    }
    result = subprocess.run(
        [sys.executable, "-c", _CHILD],
        capture_output=True,
        text=True,
        encoding="utf-8",
        env=env,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    assert report["rows"] == [["VER", 1.0], ["NOR", 2.0]]
    assert report["event"] == "Bahrain Grand Prix"
    assert "tif1.models_shared" not in report["added"]
    assert report["circuit_info"] == "tif1.models_shared"
    assert report["same_class"]
    assert report["threads"] == ["CircuitInfo"] * 8


def test_year_schedule_records_own_their_memos() -> None:
    first = events._YearSchedule({}, ("A",), 1.0)
    second = events._YearSchedule({}, ("B",), 2.0, generation=3)
    first.sessions["A"] = ("Race",)
    first.resolutions["a", False] = ("A", None)
    assert second.sessions == {}
    assert second.resolutions == {}
    assert (first.generation, second.generation) == (0, 3)


def test_polars_model_patterns_compile_on_first_use() -> None:
    from tif1 import models_polars

    pattern = models_polars._TIME_STRING_RE
    match = pattern.match("1 days 02:03:04.5")
    assert match is not None
    assert match.groupdict() == {"sign": "", "days": "1", "h": "02", "m": "03", "s": "04.5"}
    assert not isinstance(models_polars._TIME_STRING_RE, LazyPattern)
    assert models_polars._to_ns("1:30.250") == 90_250_000_000


def test_import_promoted_waits_for_another_threads_import(tmp_path, monkeypatch) -> None:
    """A second thread got the half loaded module from ``sys.modules``."""
    gate = threading.Event()  # the module stays half loaded until it is set
    monkeypatch.setattr(sys, "_nf2_gate", gate, raising=False)
    source = "import sys\nsys._nf2_gate.wait(10)\nLAST = 1\n"
    (tmp_path / "nf2_slow_module.py").write_text(source, encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, "nf2_slow_module", raising=False)
    with ThreadPoolExecutor(4) as pool:
        first = pool.submit(lazy_import.import_promoted, "nf2_slow_module")
        while "nf2_slow_module" not in sys.modules and not first.done():
            time.sleep(0.005)
        # ``lazy_module`` handed out the half loaded module too (``tif1.utils`` in a notebook).
        namespace: dict = {}
        namespace["slow"] = lazy_import.lazy_module("nf2_slow_module", namespace, "slow")
        waits = isinstance(namespace["slow"], lazy_import.LazyModule)
        gate.set()
        assert waits
        assert namespace["slow"].LAST == 1
        assert namespace["slow"] is sys.modules["nf2_slow_module"]
        rest = [pool.submit(lazy_import.import_promoted, "nf2_slow_module") for _ in range(3)]
        assert [getattr(f.result(), "LAST", None) for f in [first, *rest]] == [1] * 4
    sys.modules.pop("nf2_slow_module", None)


@pytest.mark.parametrize("lib", ["pandas", "polars"])
def test_a_damaged_laps_row_is_a_miss(tmp_path, lib) -> None:
    """Half an lz4 row raised ``RuntimeError`` out of the read."""
    data = {"LapNumber": list(range(5000)), "Driver": ["VER"] * 5000}
    frame = pl.DataFrame(data) if lib == "polars" else pd.DataFrame(data)
    store = cache_mod.Cache(tmp_path)
    try:
        assert store.set_laps_frame(*_KEY, frame, lib=lib) == 1
        assert store.get_laps_frame(*_KEY, lib=lib) is not None
        table = cache_mod._LAPS_FRAME_TABLES[lib]
        blob = store.conn.execute(f"SELECT frame FROM {table}").fetchone()[0]
        for damaged in (blob[: len(blob) // 2], blob[:20], blob[:4], b""):
            store.conn.execute(f"UPDATE {table} SET frame = ?", (damaged,))
            assert store.get_laps_frame(*_KEY, lib=lib) is None
    finally:
        store.close()
