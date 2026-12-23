"""Behaviour fixed while the Mycenae changes were combined."""

from __future__ import annotations

import sys
from types import ModuleType, SimpleNamespace

import polars as pl
import pytest

from tif1 import cache as cache_module
from tif1 import core
from tif1.core_utils import ergast_results, lazy_import
from tif1.ergast import interface


@pytest.mark.parametrize("enable_cache", [True, False])
def test_frames_reach_the_writer_only_with_the_cache_on(monkeypatch, enable_cache) -> None:
    writes = []
    monkeypatch.setattr(core, "register_frame_writer", writes.append)
    session = SimpleNamespace(
        enable_cache=enable_cache, year=2025, gp="Bahrain_Grand_Prix", session="Race", lib="pandas"
    )
    core.Session._schedule_frame_materialization(session, [("VER", 1, object())])
    assert len(writes) == int(enable_cache)


@pytest.mark.parametrize("rows", [None, []])
def test_a_null_row_list_gives_an_empty_polars_answer(rows) -> None:
    answer = interface.ErgastMultiResponse(
        response_headers={},
        query_filters={},
        metadata={},
        selectors={},
        response_description=[],
        response_data=[rows],
        category=interface.structure.RaceResults,
        subcategory=interface.structure.RaceResults,
        auto_cast=True,
        lib="polars",
    )
    assert isinstance(answer.content[0], pl.DataFrame)
    assert answer.content[0].is_empty()


def test_the_decode_pool_starts_after_the_native_arguments(monkeypatch) -> None:
    from concurrent import futures

    from tif1.core_utils import json_utils

    order = []
    pool = futures.ThreadPoolExecutor
    monkeypatch.setattr(cache_module, "NATIVE_TELEMETRY_DECODER_AVAILABLE", True)
    monkeypatch.setattr(json_utils, "_native_decode_args", lambda: order.append("args") or ())
    monkeypatch.setattr(cache_module, "decode_telemetry_payload", lambda raw: raw)
    monkeypatch.setattr(cache_module, "_decode_sqlite_value", lambda data: data)
    monkeypatch.setattr(
        futures, "ThreadPoolExecutor", lambda **kw: order.append("pool") or pool(**kw)
    )
    rows = [("VER", lap, b"{}") for lap in range(1, 65)]
    chunks = cache_module._decode_payload_rows(rows, workers=2, min_parallel=1)
    assert sorted(row[1] for chunk in chunks for row in chunk) == list(range(1, 65))
    assert order[:2] == ["args", "pool"]


@pytest.mark.parametrize(
    ("numpy_free", "laps", "lap_by_lap"),
    [(True, 24, True), (True, 25, False), (False, 24, False)],
)
def test_only_the_fastest_laps_call_reads_lap_by_lap(
    monkeypatch, numpy_free, laps, lap_by_lap
) -> None:
    """The numpy-free read is opt-in: every other caller keeps the one batch query."""
    calls = []

    class _Tier:
        def get_telemetry(self, *_key):
            calls.append("one")

        def get_telemetry_batch(self, *_key):
            calls.append("batch")
            return {}

    session = core.Session(2025, "Bahrain Grand Prix", "Race", lib="polars")
    monkeypatch.setattr(session, "_session_cache_available", lambda: True)
    monkeypatch.setattr(core, "get_cache", _Tier)
    refs = [("VER", lap) for lap in range(1, laps + 1)]
    with monkeypatch.context() as patched:
        patched.delitem(sys.modules, "numpy")
        requests, _, tels = session._fetch_telemetry_batch_from_refs(refs, numpy_free=numpy_free)
    assert calls == (["one"] * laps if lap_by_lap else ["batch"])
    assert len(requests) == laps
    assert tels == []


def test_a_null_row_list_from_the_server_gives_an_empty_simple_answer(monkeypatch) -> None:
    payload = {"MRData": {"total": "0", "DriverTable": {"Drivers": None}}}
    monkeypatch.setattr(
        interface,
        "_execute_overlapped",
        lambda _plan, _result_type: SimpleNamespace(payload=payload, source="jolpica"),
    )
    answer = interface.Ergast(result_type="polars").get_driver_info()
    assert isinstance(answer, pl.DataFrame)
    assert answer.is_empty()


def test_a_half_imported_pandas_is_not_read(monkeypatch) -> None:
    """A notebook's preload thread leaves an unfinished module in ``sys.modules``."""
    monkeypatch.setitem(sys.modules, "pandas", ModuleType("pandas"))
    frame = pl.DataFrame({"a": [1]})
    assert not lazy_import.is_pandas_frame(frame)
    assert not lazy_import.is_pandas_series(frame["a"])
    assert not ergast_results._is_missing("x")
    assert ergast_results._is_missing(None)
    assert ergast_results._is_missing(float("nan"))
    assert not core._is_empty_df(frame, "polars")


@pytest.mark.parametrize("enable_cache", [True, False])
def test_a_telemetry_wave_uses_the_cache_only_when_it_is_on(monkeypatch, enable_cache) -> None:
    seen = []

    async def fetch(requests, **kwargs):
        seen.append((kwargs["use_cache"], kwargs["write_cache"]))
        return [None for _ in requests]

    session = core.Session(2025, "Bahrain Grand Prix", "Race", enable_cache=enable_cache)
    monkeypatch.setattr(core, "fetch_multiple_async", fetch)
    monkeypatch.setattr(session, "_session_cache_available", lambda: False)
    monkeypatch.setattr(session, "_should_skip_telemetry_fetch", lambda _driver: False)
    monkeypatch.setattr(session, "_all_known_missing", lambda _refs: False)
    session._prefetch_telemetry_payloads([("VER", 1)], ultra_cold=False)
    assert seen == [(enable_cache, enable_cache)]
