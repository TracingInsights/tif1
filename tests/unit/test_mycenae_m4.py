"""Mycenae M4: lazy ``tif1.charts`` and the G-G diagram's hull without scipy."""

from __future__ import annotations

import os
import subprocess
import sys

import matplotlib as mpl

mpl.use("Agg")

import numpy as np
import pytest
from scipy.spatial import ConvexHull

import tif1
from tif1 import charts
from tif1.charts import _hull, telemetry


def _run(code: str) -> str:
    env = dict(os.environ, MPLBACKEND="Agg")
    result = subprocess.run(
        [sys.executable, "-c", code], check=True, capture_output=True, text=True, env=env
    )
    return result.stdout.strip()


def test_importing_charts_imports_no_chart_module():
    out = _run(
        "import sys, tif1.charts; "
        "print(sorted(m for m in sys.modules if m in ('numpy', 'pandas', 'matplotlib') "
        "or m.startswith('tif1.charts.')))"
    )
    assert out == "[]"


@pytest.mark.parametrize(
    "statement",
    [
        "from tif1.charts import plot_top_speeds as f",
        "import tif1; f = tif1.plot_top_speeds",
        "import tif1.charts; f = tif1.charts.plot_top_speeds",
        "import tif1.charts; f = tif1.charts.top_speeds.plot_top_speeds",
        "from tif1.charts import top_speeds; f = top_speeds.plot_top_speeds",
        "from tif1.charts import *; f = plot_top_speeds",
    ],
)
def test_every_import_form_works_in_a_fresh_process(statement):
    assert _run(f"{statement}; print(f.__module__, f.__name__)") == (
        "tif1.charts.top_speeds plot_top_speeds"
    )


def test_one_chart_loads_only_its_module():
    out = _run(
        "import sys; from tif1.charts import plot_top_speeds; "
        "print(sorted(m for m in sys.modules if m.startswith('tif1.charts.')))"
    )
    assert out == "['tif1.charts._common', 'tif1.charts.top_speeds']"


def test_exports_match_the_modules():
    assert sorted(charts._EXPORTS) == sorted(charts.__all__)
    assert set(charts.__all__) <= set(dir(charts))
    for name, module in charts._EXPORTS.items():
        value = getattr(charts, name)
        assert value is getattr(getattr(charts, module), name)
        assert value is getattr(tif1, name)
    with pytest.raises(AttributeError, match="no attribute 'plot_nothing'"):
        _ = charts.plot_nothing


def _ring(rng, n):
    angle = rng.uniform(0, 2 * np.pi, n)
    return np.column_stack([np.cos(angle), np.sin(angle)]) * rng.uniform(0.9, 1, (n, 1))


CLOUDS = {
    "normal": lambda rng, n: rng.normal(size=(n, 2)),
    "uniform": lambda rng, n: rng.uniform(-5, 5, (n, 2)),
    "heavy_tails": lambda rng, n: rng.standard_t(2, (n, 2)),
    "ring": _ring,
    "repeated": lambda rng, n: np.repeat(rng.normal(size=(n, 2)), 3, axis=0),
    "offset": lambda rng, n: rng.normal(size=(n, 2)) * (4, 0.5) + (100, -30),
    # Real points come from whole km/h: many equal coordinates.
    "rounded": lambda rng, n: np.round(rng.normal(size=(n, 2)) * 3, 2),
}


@pytest.mark.parametrize("cloud", CLOUDS)
def test_hull_edges_equal_qhull_in_order(cloud):
    rng = np.random.default_rng(4)
    answered = 0
    for n in [4, 5, 7, 12, 40, 200, 700] * 12:
        points = CLOUDS[cloud](rng, n)
        edges = _hull.hull_edges(points)
        if edges is None:
            continue
        answered += 1
        # Rows of a repeated point may differ; the drawn coordinates may not.
        assert np.array_equal(points[edges], points[ConvexHull(points).simplices])
    assert answered >= 60


def test_hull_edges_of_a_square_equal_qhull():
    points = np.array([[0, 0], [1, 0], [0, 1], [1, 1]], dtype=float)
    assert np.array_equal(_hull.hull_edges(points), ConvexHull(points).simplices)


@pytest.mark.parametrize(
    "points",
    [
        [[0, 0], [1, 1], [2, 2], [3, 3]],
        [[0, 0], [2, 0], [1, 0], [1, 5], [1, 1]],
        [[1, 1], [1, 1], [1, 1], [1, 1]],
        [[0, 0], [4, 0], [2, 1e-9], [1, -1e-9]],
        [[0, 0], [1, 0], [0, 1], [np.inf, 1]],
    ],
    ids=["collinear", "edge_point", "one_point", "flat", "infinite"],
)
def test_hull_edges_leave_degenerate_input_to_scipy(points):
    assert _hull.hull_edges(np.array(points, dtype=float)) is None


@pytest.fixture
def gg_points(monkeypatch):
    """Make ``plot_gg_diagram`` draw one driver with the returned points."""
    points = np.random.default_rng(9).normal(size=(300, 2))
    points[7] = np.nan

    class _Lap:
        def get_telemetry(self):
            return self

        def add_distance(self):
            return self

    class _Session:
        laps = None
        name = "Race"

        class event(dict):  # noqa: N801
            year = 2025

        event = event(EventName="Test Grand Prix")

    monkeypatch.setattr(telemetry._common, "load_session", lambda *_a, **_k: _Session())
    monkeypatch.setattr(telemetry._common, "resolve_drivers", lambda *_a: ["VER"])
    monkeypatch.setattr(telemetry._common, "fastest_lap", lambda *_a: _Lap())
    monkeypatch.setattr(telemetry, "_driver_team_color", lambda *_a: "#123456")
    monkeypatch.setattr(
        telemetry._acceleration, "compute_accelerations", lambda _tel: (points[:, 1], points[:, 0])
    )
    return points[~np.isnan(points).any(axis=1)]


def _hull_lines(ax):
    return [line.get_xydata().tolist() for line in ax.get_lines()[:-2]]


def test_gg_diagram_draws_qhulls_edges_without_scipy(gg_points, monkeypatch):
    expected = gg_points[ConvexHull(gg_points).simplices].tolist()
    monkeypatch.setitem(sys.modules, "scipy.spatial", None)
    _, ax = telemetry.plot_gg_diagram(2025, 4, "R")
    assert _hull_lines(ax) == expected


def test_gg_diagram_reports_a_missing_scipy(gg_points, monkeypatch):
    monkeypatch.setattr(telemetry._hull, "hull_edges", lambda _points: None)
    monkeypatch.setitem(sys.modules, "scipy.spatial", None)
    with pytest.raises(ImportError):
        telemetry.plot_gg_diagram(2025, 4, "R")


def test_gg_diagram_asks_scipy_when_the_hull_declines(gg_points, monkeypatch):
    monkeypatch.setattr(telemetry._hull, "hull_edges", lambda _points: None)
    _, ax = telemetry.plot_gg_diagram(2025, 4, "R")
    assert _hull_lines(ax) == gg_points[ConvexHull(gg_points).simplices].tolist()
