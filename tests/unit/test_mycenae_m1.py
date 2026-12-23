"""The race-launch chart fits labels without drawing and batches its lap-1 reads (Mycenae M1).

``plot_race_launch_ratings`` drew its 2000x2000 px canvas up to 18 times to
measure text (~0.45 s each). The extents need no draw, so the fit now runs on
the transforms alone. The reference below is the drawing version it replaced;
the limits must stay bit-identical and the pixels equal.
"""

from __future__ import annotations

import hashlib
from types import SimpleNamespace
from typing import Any
from unittest import mock

import matplotlib as mpl

mpl.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pytest

from tif1 import core
from tif1.cache import Cache
from tif1.charts import _common, performance

from .test_polars_session_wiring import _Cdn

TEAMS = ["Red Bull Racing", "Ferrari", "Mercedes", "McLaren", "Aston Martin", "Williams"]
DRIVERS = ["VER", "LEC", "HAM", "NOR", "ALO", "ALB", "TSU", "SAI", "RUS", "PIA", "STR", "COL"]


@pytest.fixture(autouse=True)
def _close_figures():
    yield
    plt.close("all")
    mpl.rcdefaults()
    mpl.use("Agg")


def _reference_fit(ax: Any, labels: Any, *, padding: float) -> None:
    """The drawing fit of the control: expand, flip, expand."""

    def expand() -> None:
        expanded = False
        for _ in range(8):
            ax.figure.canvas.draw()
            rightmost = float(ax.get_xlim()[1])
            for label in labels:
                extent = label.get_window_extent()
                data_x = float(ax.transData.inverted().transform((extent.x1, extent.y0))[0])
                rightmost = max(rightmost, data_x)
            if rightmost <= float(ax.get_xlim()[1]) + 1e-6:
                break
            ax.set_xlim(right=rightmost)
            expanded = True
        if expanded:
            ax.set_xlim(right=float(ax.get_xlim()[1]) + 0.05)

    expand()
    if padding < 0:
        ax.figure.canvas.draw()
        renderer = ax.figure.canvas.get_renderer()
        axes_left = ax.get_window_extent(renderer).x0
        for label in labels:
            if label.get_window_extent(renderer).x0 < axes_left:
                label.xyann = (min(abs(padding), 20.0), 0.0)
                label.set_horizontalalignment("left")
    expand()


def _bars(figsize: tuple[float, float], padding: float, size: float) -> tuple[Any, Any, list[Any]]:
    fig, ax = plt.subplots(figsize=figsize)
    values = [10.0, 7.31, 4.2, 0.4, 0.0]
    bars = ax.barh([f"D{i}" for i in range(len(values))], values, height=0.8)
    labels = ax.bar_label(
        bars, labels=[f"{v} (2.345s)" for v in values], padding=padding, fontsize=size
    )
    if padding < 0:
        for label in labels:
            label.set_horizontalalignment("right")
    _common.set_tight_barh_ylim(ax, len(values))
    ax.invert_yaxis()
    ax.set_xticklabels([])
    fig.subplots_adjust(left=0.15, right=0.97)
    return fig, ax, labels


def _state(fig: Any, ax: Any, labels: Any) -> dict[str, Any]:
    fig.canvas.draw()
    return {
        "xlim": [float(v).hex() for v in ax.get_xlim()],
        "labels": [(t.xyann, t.get_ha(), t.get_window_extent().bounds) for t in labels],
        "pixels": hashlib.sha1(bytes(fig.canvas.buffer_rgba())).hexdigest(),
    }


@pytest.mark.parametrize("padding", [20, -60, -330])
@pytest.mark.parametrize(("figsize", "size"), [((8, 8), 14), ((5, 4), 22), ((12, 4), 6)])
def test_fit_matches_the_drawing_fit(figsize, size, padding):
    states = []
    for fit in (_reference_fit, performance._fit_bar_labels):
        fig, ax, labels = _bars(figsize, padding, size)
        fit(ax, labels, padding=padding)
        states.append(_state(fig, ax, labels))
    assert states[0] == states[1]


def test_layout_engine_keeps_the_drawing_fit():
    """A layout engine moves the axes in a draw, so those figures still draw."""
    states = []
    for fit in (_reference_fit, performance._fit_bar_labels):
        fig, ax, labels = _bars((6, 5), 20, 16)
        fig.set_layout_engine("constrained")
        fit(ax, labels, padding=20)
        states.append(_state(fig, ax, labels))
    assert states[0] == states[1]


def test_canvas_without_a_renderer_keeps_the_drawing_fit():
    from matplotlib.backends.backend_svg import FigureCanvasSVG

    fig, ax, labels = _bars((6, 5), 20, 16)
    FigureCanvasSVG(fig)
    assert not performance._measures_without_draw(fig)
    performance._fit_bar_labels(ax, labels, padding=20)
    svg_limits = ax.get_xlim()
    fig, ax, labels = _bars((6, 5), 20, 16)
    FigureCanvasSVG(fig)
    _reference_fit(ax, labels, padding=20)
    assert svg_limits == ax.get_xlim()


class _Event:
    year = 2024

    def __getitem__(self, key: str) -> str:
        assert key == "EventName"
        return "Italian Grand Prix"


class _Laps(pd.DataFrame):
    @property
    def _constructor(self):
        return _Laps

    def pick_drivers(self, drivers):
        return self[self["Driver"].isin(drivers)]

    def pick_lap(self, number):
        return self[self["LapNumber"] == number]

    def get_car_data(self):
        return _telemetry(self["Driver"].iloc[0])


def _telemetry(driver: str) -> pd.DataFrame:
    n = 90
    speed = np.linspace(0.0, 300.0, n) * (1 + 0.03 * DRIVERS.index(driver))
    return pd.DataFrame(
        {"Time": pd.to_timedelta(np.linspace(3.0, 11.0, n), unit="s"), "Speed": speed}
    )


def _session() -> Any:
    laps = _Laps(
        [
            {
                "Driver": driver,
                "Team": TEAMS[i % len(TEAMS)],
                "LapNumber": float(lap),
                "Compound": ("SOFT", "HARD", "MEDIUM")[i % 3],
            }
            for i, driver in enumerate(DRIVERS)
            for lap in (1, 2)
        ]
    )
    return SimpleNamespace(laps=laps, event=_Event(), drivers=DRIVERS)


@pytest.mark.parametrize("scheme", ["dark", "light"])
def test_chart_is_identical_and_never_draws(monkeypatch, scheme):
    monkeypatch.setattr(_common, "load_session", mock.Mock(return_value=_session()))
    draws = mock.Mock()
    canvas_draw = mpl.backends.backend_agg.FigureCanvasAgg.draw

    def counted(self):
        draws()
        return canvas_draw(self)

    monkeypatch.setattr(mpl.backends.backend_agg.FigureCanvasAgg, "draw", counted)

    def chart() -> tuple[Any, Any]:
        return performance.plot_race_launch_ratings(
            2024, "Italian Grand Prix", "R", color_scheme=scheme, figsize=(10, 10)
        )

    fig, ax = chart()
    assert draws.call_count == 0
    fitted = _state(fig, ax, ax.texts)

    monkeypatch.setattr(performance, "_fit_bar_labels", _reference_fit)
    monkeypatch.setattr(performance, "_measures_without_draw", lambda _fig: False)
    draws.reset_mock()
    fig, ax = chart()
    assert draws.call_count >= 3
    assert _state(fig, ax, ax.texts) == fitted


@pytest.fixture
def cdn(monkeypatch) -> _Cdn:
    return _Cdn(monkeypatch)


def _lap1(session: Any, driver: str) -> Any:
    return session.laps.pick_drivers([driver]).pick_lap(1).get_car_data()


def _telemetry_batches(cdn: _Cdn) -> list[list[str]]:
    return [batch for batch in cdn.batches if any("_tel" in path for path in batch)]


def test_lap1_batch_equals_the_per_driver_reads(cdn):
    batched = performance._lap1_telemetry(cdn.session("pandas"), ["VER", "HAM"])
    assert batched is not None
    assert list(batched) == ["VER", "HAM"]
    assert _telemetry_batches(cdn) == [["VER/1_tel.json", "HAM/1_tel.json"]]
    session = cdn.session("pandas")
    used = ["Time", "Speed"]  # what the chart reads (`Source` differs in dtype between the paths)
    for driver, frame in batched.items():
        expected = pd.DataFrame(_lap1(session, driver))[used]
        pd.testing.assert_frame_equal(pd.DataFrame(frame)[used], expected, check_exact=True)


def test_lap1_batch_leaves_out_unknown_and_missing_laps(cdn):
    cdn.payloads.pop("HAM/1_tel.json")
    cdn.transport._payloads.pop("HAM/1_tel.json", None)
    session = cdn.session("pandas")
    batched = performance._lap1_telemetry(session, ["VER", "HAM", "XXX"])
    assert batched is not None
    assert list(batched) == ["VER"]
    assert _lap1(cdn.session("pandas"), "HAM").empty


def test_lap1_batch_reads_memoized_payloads_without_the_driver_row(cdn, monkeypatch):
    session = cdn.session("pandas")
    for driver in ("VER", "HAM"):
        payload = cdn.payloads[f"{driver}/1_tel.json"]["tel"]
        session._remember_telemetry_payload(driver, 1, payload)
    monkeypatch.setattr(
        session, "_telemetry_frames_for_refs", mock.Mock(side_effect=AssertionError)
    )
    batched = performance._lap1_telemetry(session, ["VER", "HAM"])
    assert batched is not None
    assert list(batched) == ["VER", "HAM"]
    assert _telemetry_batches(cdn) == []


@pytest.mark.parametrize("tier", ["payloads", "frames"])
def test_lap1_batch_reads_a_warm_cache(cdn, monkeypatch, tmp_path, tier):
    """The two warm paths: the laps' payload rows, or only the built frames."""
    expected = {driver: _lap1(cdn.session("pandas"), driver) for driver in ("VER", "HAM")}
    cache = Cache(cache_dir=tmp_path)
    monkeypatch.setattr(core, "get_cache", lambda: cache)
    session = core.Session(2025, "Bahrain Grand Prix", "Race", enable_cache=True, lib="pandas")
    session._payload_loader.transport = cdn.transport
    key = (session.year, session.gp, session.session)
    if tier == "payloads":
        for driver in expected:
            cache.set_telemetry(*key, driver, 1, cdn.payloads[f"{driver}/1_tel.json"]["tel"])
    else:
        frames = performance._lap1_telemetry(cdn.session("pandas"), list(expected))
        batch = [(driver, 1, frame) for driver, frame in frames.items()]
        assert cache.set_telemetry_frames_batch(*key, batch) == len(batch)
    cache.conn.commit()
    monkeypatch.setattr(session, "_session_cache_available", lambda: True)
    cdn.batches.clear()
    batched = performance._lap1_telemetry(session, list(expected))
    assert _telemetry_batches(cdn) == []
    assert batched is not None
    assert set(batched) == set(expected)
    used = ["Time", "Speed"]
    for driver, frame in batched.items():
        pd.testing.assert_frame_equal(
            pd.DataFrame(frame)[used].reset_index(drop=True),
            pd.DataFrame(expected[driver])[used].reset_index(drop=True),
            check_exact=True,
        )
    cache.close()


def test_lap1_batch_declines_sessions_it_cannot_read(cdn):
    assert performance._lap1_telemetry(_session(), DRIVERS) is None
    ergast = cdn.session("pandas")
    ergast._ergast_only = True
    assert performance._lap1_telemetry(ergast, ["VER"]) is None
    twice = cdn.session("pandas")
    laps = twice.laps.pick_lap(1)
    twin = SimpleNamespace(
        laps=SimpleNamespace(pick_lap=lambda _n: pd.concat([laps, laps])),
        _ergast_only=False,
        _telemetry_frames_for_refs=None,
    )
    assert performance._lap1_telemetry(twin, ["VER"]) is None


def _reference_crossing(time_s: pd.Series, speed: pd.Series, threshold: float) -> float | None:
    """The frame-building version ``_speed_crossing_time`` replaced."""
    frame = pd.DataFrame({"t": time_s, "s": speed}).dropna()
    if len(frame) < 2:
        return None
    below = (frame["s"].to_numpy(dtype=float) <= float(threshold)).astype(bool)
    crossing = below[:-1] & ~below[1:]
    if not crossing.any():
        return None
    index = int(np.argmax(crossing))
    t0, t1 = float(frame["t"].iloc[index]), float(frame["t"].iloc[index + 1])
    s0, s1 = float(frame["s"].iloc[index]), float(frame["s"].iloc[index + 1])
    fraction = (float(threshold) - s0) / (s1 - s0) if s1 != s0 else 0.0
    return t0 + fraction * (t1 - t0)


@pytest.mark.parametrize("dtype", ["float64", "Float64", "Int64"])
@pytest.mark.parametrize("threshold", [50, 100, 150, 200])
def test_speed_crossing_equals_the_frame_version(dtype, threshold):
    rng = np.random.default_rng(threshold)
    crossed = 0
    for n in (0, 1, 2, 3, 40, 200):
        for gaps in (0.0, 0.2, 1.0):
            time_s = pd.Series(np.cumsum(rng.uniform(0.01, 0.3, n)), dtype="float64")
            speed = pd.Series(np.round(rng.uniform(0, 300, n)), dtype="float64")
            time_s[rng.random(n) < gaps / 2] = np.nan
            speed[rng.random(n) < gaps] = np.nan
            speed = speed.astype(dtype)
            expected = _reference_crossing(time_s, speed, threshold)
            assert performance._speed_crossing_time(time_s, speed, threshold) == expected
            crossed += expected is not None
    assert crossed >= 4
