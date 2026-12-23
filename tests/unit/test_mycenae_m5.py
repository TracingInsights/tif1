"""Polars Ergast answers built without pandas (Mycenae M5), offline.

The reference everywhere is the route the native build replaces:
``pandas_to_polars(pd.DataFrame(columns))``.
"""

from __future__ import annotations

import datetime as dt
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

import tif1
from tif1.ergast import Ergast, interface, polars_frames, standings

pl = pytest.importorskip("polars")
pd = pytest.importorskip("pandas")

NAN = float("nan")
FIXTURES = Path(__file__).resolve().parent.parent / "fixtures" / "ergast" / "stats"


def _reference(columns: dict[str, list]) -> Any:
    from tif1.core_utils.backend_conversion import pandas_to_polars

    return pandas_to_polars(pd.DataFrame(columns))


def _assert_identical(frame: Any, reference: Any) -> None:
    assert type(frame) is type(reference)
    assert frame.schema == reference.schema
    assert frame.shape == reference.shape
    assert frame.n_chunks() == reference.n_chunks()
    assert repr(frame.to_dict(as_series=False)) == repr(reference.to_dict(as_series=False))


def _outcome(build: Any, columns: dict[str, list]) -> tuple[Any, str | None]:
    """The frame ``build`` returns, or the message of its ``ValueError``."""
    try:
        return build(columns), None
    except ValueError as exc:
        return None, str(exc)


BIRTH = dt.datetime(1899, 10, 13)  # noqa: DTZ001 - Ergast dates are naive
RACE_DAY = dt.datetime(2024, 3, 2)  # noqa: DTZ001
_COLUMNS = {
    "ints": [3, -1, 7],
    "ints with a gap": [3, NAN, 7],
    "leading gap": [NAN, 3, 7],
    "floats": [25.0, NAN, -0.5],
    "only nan": [NAN, NAN],
    "strings": ["ferrari", "", "Kimi Räikkönen"],
    "strings with a gap": ["ferrari", NAN, "mclaren"],
    "strings with none": ["ferrari", None, NAN],
    "dates": [RACE_DAY, BIRTH],
    "dates with gaps": [None, RACE_DAY, NAN, BIRTH],
    "durations": [dt.timedelta(seconds=91, microseconds=123456), -dt.timedelta(milliseconds=5)],
    "durations with gaps": [NAN, dt.timedelta(hours=2), None],
    "utc times": [dt.time(14, 0, tzinfo=dt.UTC), dt.time(23, 59, 59, 999999, tzinfo=dt.UTC)],
    "offset times": [dt.time(14, 0, tzinfo=dt.timezone(dt.timedelta(hours=5, minutes=30)))],
    "naive times with gaps": [None, dt.time(15, 5, 40, 250000), NAN],
    "string lists": [["a", "b"], ["c"], []],
    "string lists with a gap": [["a"], NAN, ["b", "c"]],
    "only none": [None, None],
    "none and nan": [None, NAN],
}


@pytest.mark.parametrize("values", _COLUMNS.values(), ids=_COLUMNS.keys())
def test_native_columns_match_the_pandas_route(values) -> None:
    frame = polars_frames.native_frame({"x": values})
    assert frame is not None
    _assert_identical(frame, _reference({"x": values}))


def test_empty_frame_matches() -> None:
    frame = polars_frames.native_frame({})
    assert frame is not None
    _assert_identical(frame, _reference({}))


@pytest.mark.parametrize(
    "values",
    [
        [1, 1.5],
        [1, None],
        [True, False],
        [1 << 63, 1],
        [["a"], [1]],
        [[], []],
        ["a", 1],
        [dt.datetime(2024, 3, 2, tzinfo=dt.UTC)],
        [{"a": 1}],
    ],
    ids=repr,
)
def test_unclean_columns_go_through_pandas(values) -> None:
    columns = {"ok": list(range(len(values))), "x": values}
    assert polars_frames.native_frame(columns) is None
    frame, error = _outcome(polars_frames.columns_to_polars, columns)
    reference, expected_error = _outcome(_reference, columns)
    assert error == expected_error
    if expected_error is None:
        _assert_identical(frame, reference)


def test_unequal_columns_raise_as_pandas_does() -> None:
    with pytest.raises(ValueError, match="same length"):
        polars_frames.columns_to_polars({"a": [1, 2], "b": [1]})


def test_missing_polars_raises_as_before(monkeypatch) -> None:
    from tif1.core_utils import backend_conversion

    monkeypatch.setattr(polars_frames, "_polars", None)
    monkeypatch.setattr(polars_frames, "import_supported_polars", lambda: None)
    monkeypatch.setattr(backend_conversion, "_ensure_polars_bound", lambda: False)
    with pytest.raises(ImportError, match="polars is not installed"):
        polars_frames.columns_to_polars({"a": [1]})


_QUERIES: list[tuple[str, dict]] = [
    ("get_race_results", {"season": 2025, "round": 2}),
    ("get_race_results", {"season": 2025, "round": 2, "limit": 5, "offset": 3}),
    ("get_race_results", {"season": 1950, "round": 1}),
    ("get_qualifying_results", {"season": 2025, "round": 2}),
    ("get_sprint_results", {"season": 2025, "round": 2}),
    ("get_lap_times", {"season": 2025, "round": 2, "lap_number": 1}),
    ("get_pit_stops", {"season": 2025, "round": 2}),
    ("get_driver_standings", {"season": 2025, "round": 2}),
    ("get_driver_standings", {"season": 1950, "round": 1}),
    ("get_constructor_standings", {"season": 2025, "round": 2}),
    ("get_race_schedule", {"season": 1950}),
    ("get_race_schedule", {"season": 2024}),
    ("get_race_schedule", {"season": 2026}),
    ("get_circuits", {"season": 2025}),
    ("get_constructor_info", {"season": 2025, "round": 2}),
    ("get_seasons", {"limit": 5}),
    ("get_driver_info", {"season": 2024, "limit": 30}),
    ("get_finishing_status", {"season": 2024}),
]


@pytest.mark.usefixtures("ergast_offline")
@pytest.mark.parametrize("auto_cast", [True, False])
@pytest.mark.parametrize(("name", "kwargs"), _QUERIES)
def test_endpoints_match_the_pandas_route(monkeypatch, name, kwargs, auto_cast) -> None:
    ergast = Ergast(result_type="polars", auto_cast=auto_cast)
    answer = getattr(ergast, name)(**kwargs)
    with monkeypatch.context() as patched:
        patched.setattr(polars_frames, "native_frame", lambda _columns: None)
        reference = getattr(ergast, name)(**kwargs)
        # Every column of the real answers is one the native build types.
        patched.setattr(polars_frames, "columns_to_polars", _native_only)
        getattr(ergast, name)(**kwargs)
    assert type(answer) is type(reference)
    assert answer.source == reference.source
    assert answer.total_results == reference.total_results
    if isinstance(answer, interface.ErgastMultiResponse):
        _assert_identical(answer.description, reference.description)
        assert len(answer.content) == len(reference.content)
        for frame, expected in zip(answer.content, reference.content, strict=True):
            _assert_identical(frame, expected)
    else:
        _assert_identical(answer, reference)


_NATIVE_FRAME = polars_frames.native_frame


def _native_only(columns: dict[str, list]) -> Any:
    frame = _NATIVE_FRAME(columns)
    assert frame is not None
    return frame


@pytest.mark.usefixtures("ergast_offline")
@pytest.mark.parametrize(("season", "round_number"), [(1950, 1), (2025, 2)])
def test_standings_match_the_pandas_route(monkeypatch, season, round_number) -> None:
    frame = tif1.get_driver_standings(season, round_number, lib="polars")
    monkeypatch.setattr(standings, "_native_polars_frame", lambda *_args: None)
    _assert_identical(frame, tif1.get_driver_standings(season, round_number, lib="polars"))


@pytest.mark.usefixtures("ergast_offline")
def test_constructor_standings_match_the_pandas_route(monkeypatch) -> None:
    frame = tif1.get_constructor_standings(2025, 2, lib="polars")
    monkeypatch.setattr(standings, "_native_polars_frame", lambda *_args: None)
    _assert_identical(frame, tif1.get_constructor_standings(2025, 2, lib="polars"))


def _standings_payload(*rows: dict) -> dict:
    return {"MRData": {"StandingsTable": {"StandingsLists": [{"DriverStandings": list(rows)}]}}}


@pytest.mark.parametrize(
    "payload",
    [
        _standings_payload(),
        _standings_payload({"position": "1", "points": "9", "wins": "1"}),
        _standings_payload(
            {"points": "x", "Driver": {"dateOfBirth": "1911-06-24"}, "Constructors": []},
            {"position": "2", "Driver": {}, "Constructors": [{"constructorId": "alfa"}]},
        ),
    ],
    ids=["no rows", "no birth dates", "gaps"],
)
def test_odd_standings_match_the_pandas_route(monkeypatch, payload) -> None:
    from tif1.core_utils.backend_conversion import pandas_to_polars
    from tif1.core_utils.ergast_results import build_standings_frame

    monkeypatch.setattr(standings, "_standings_payload", lambda *_args: payload)
    frame = tif1.get_driver_standings(1950, lib="polars")
    _assert_identical(frame, pandas_to_polars(build_standings_frame(payload, "driver")))


_CHILD = r"""
import json
import sys
from pathlib import Path

import tif1
from tif1.config import get_config
from tif1.ergast import Ergast, payloads
from tif1.payload_loader import InMemoryTransport

root = Path(sys.argv[1])
files = {
    InMemoryTransport.key_for(path, root): json.loads(path.read_text(encoding="utf-8"))
    for path in root.rglob("*.json")
}
transport = InMemoryTransport(files)
payloads.default_transport = lambda: transport
get_config()._config["enable_cache"] = False

ergast = Ergast(result_type="polars")
print(ergast.get_race_results(2025, 2).content[0].height, ergast.get_race_schedule(2025).height)
print(tif1.get_driver_standings(2025, 2, lib="polars").height)
print([name for name in ("pandas", "pyarrow", "numpy") if name in sys.modules])
"""


def test_polars_queries_import_no_pandas(tmp_path: Path) -> None:
    env = dict(os.environ)
    package_root = str(Path(tif1.__file__).resolve().parent.parent)
    env["PYTHONPATH"] = os.pathsep.join([package_root, *filter(None, [env.get("PYTHONPATH")])])
    env["HOME"] = env["USERPROFILE"] = str(tmp_path)
    env["TIF1_CACHE_DIR"] = str(tmp_path / "cache")
    completed = subprocess.run(
        [sys.executable, "-c", _CHILD, str(FIXTURES)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        env=env,
        cwd=tmp_path,
        timeout=120,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.splitlines() == ["20 24", "20", "[]"]
