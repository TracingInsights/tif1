"""Mycenae M2: the chart shortcuts draw what the call-per-item code drew."""

from __future__ import annotations

import math

import matplotlib as mpl

mpl.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pytest
from matplotlib.backends.backend_agg import FigureCanvasAgg

from tif1.charts import _acceleration, _common, performance, telemetry


@pytest.fixture(autouse=True)
def _close_figures():
    with mpl.rc_context():
        yield
    plt.close("all")


def _pixels(fig) -> bytes:
    fig.canvas.draw()
    return bytes(fig.canvas.buffer_rgba())


# --- fit_labels_inside_xlim -------------------------------------------------


def _fit_with_draws(ax, labels) -> None:
    """The former implementation: one full canvas draw per pass."""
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


def _bar_figure(widths, *, layout=None, fontsize=14):
    fig, ax = plt.subplots(figsize=(6, 4), layout=layout)
    ax.barh(range(len(widths)), widths)
    labels = [
        ax.text(width + 0.02, row, f"{width:.2f} km/h", va="center", fontsize=fontsize)
        for row, width in enumerate(widths)
    ]
    ax.set_title("Title", pad=20)
    ax.set_xlabel("Label")
    ax.invert_yaxis()
    ax.set_xlim(left=0)
    if layout is None:
        fig.tight_layout()
    return fig, ax, labels


@pytest.mark.parametrize("layout", [None, "constrained", "tight"])
@pytest.mark.parametrize(
    ("widths", "fontsize"),
    [
        ([3.0, 2.0, 1.0, 0.0], 14),
        ([0.0, 0.0, 0.0], 14),
        ([0.001, 0.0005, 0.0], 24),
        ([300.0, 1.0], 6),
        ([5.0], 40),
        ([], 14),
    ],
)
def test_label_fit_equals_the_redrawing_loop(widths, fontsize, layout):
    expected_fig, expected_ax, expected = _bar_figure(widths, layout=layout, fontsize=fontsize)
    _fit_with_draws(expected_ax, expected)
    fig, ax, labels = _bar_figure(widths, layout=layout, fontsize=fontsize)
    _common.fit_labels_inside_xlim(ax, labels)

    assert ax.get_xlim() == expected_ax.get_xlim()
    assert ax.get_position().bounds == expected_ax.get_position().bounds
    assert ax.title.get_position() == expected_ax.title.get_position()
    assert ax.xaxis.label.get_position() == expected_ax.xaxis.label.get_position()
    assert _pixels(fig) == _pixels(expected_fig)


def test_label_fit_renders_nothing_and_leaves_the_figure_stale(monkeypatch):
    fig, ax, labels = _bar_figure([0.001, 0.0])
    passes = []
    original = type(fig).draw_without_rendering
    monkeypatch.setattr(
        type(fig),
        "draw_without_rendering",
        lambda self: (passes.append(1), original(self))[1],
    )
    monkeypatch.setattr(
        fig.canvas, "draw", lambda: pytest.fail("the label fit rendered the canvas")
    )
    _common.fit_labels_inside_xlim(ax, labels)
    assert passes == [1]
    assert fig.stale
    assert isinstance(fig.canvas, FigureCanvasAgg)


# --- accelerations ----------------------------------------------------------


def _derivative_by_sample(t, v) -> np.ndarray:
    t, v = np.array(t), np.array(v)
    n = t.size
    out = np.zeros(n)
    out[0] = (v[1] - v[0]) / (t[1] - t[0])
    out[1] = (v[2] - v[0]) / (t[2] - t[0])
    out[2] = (v[3] - v[1]) / (t[3] - t[1])
    out[n - 1] = (v[n - 1] - v[n - 2]) / (t[n - 1] - t[n - 2])
    out[n - 2] = (v[n - 1] - v[n - 3]) / (t[n - 1] - t[n - 3])
    out[n - 3] = (v[n - 2] - v[n - 4]) / (t[n - 2] - t[n - 4])
    c = [5.0 / 32.0, 4.0 / 32.0, 1.0 / 32.0]
    for i in range(3, n - 3):
        for j in range(1, 4):
            out[i] += 2 * j * c[j - 1] * (v[i + j] - v[i - j]) / (t[i + j] - t[i - j])
    return out


def _heading_by_sample(dx, dy) -> np.ndarray:
    theta = np.zeros(dx.size)
    theta[0] = math.atan2(dy[0], dx[0])
    for i in range(dx.size):
        change = math.atan2(dy[i], dx[i]) - theta[i - 1]
        theta[i] = theta[i - 1] + _acceleration.transform_to_pipi(change)[0]
    return theta


@pytest.mark.parametrize("size", [4, 6, 7, 8, 700])
def test_derivative_equals_the_sample_loop(size):
    rng = np.random.default_rng(size)
    t = pd.Series(np.cumsum(rng.uniform(0.05, 0.4, size)))
    v = pd.Series(rng.normal(60, 20, size))
    expected = _derivative_by_sample(t, v)
    assert _acceleration.smooth_derivative(t, v).tobytes() == expected.tobytes()
    clock = pd.Series(pd.to_timedelta(np.round(t * 1000), unit="ms"))
    expected = _derivative_by_sample(clock.dt.total_seconds(), v)
    assert _acceleration.smooth_derivative(clock, v).tobytes() == expected.tobytes()


def test_derivative_with_repeated_and_missing_samples():
    t = pd.Series([0.0, 1, 2, 3, 3, 3, 3, 3, 3, 3, 4, 5, 6, 7, 8])
    v = pd.Series([1.0, 2, 4, 8, 9, 9, 3, np.nan, 1, 2, 3, 4, 5, 6, 7])
    with np.errstate(all="ignore"):
        expected = _derivative_by_sample(t, v)
        actual = _acceleration.smooth_derivative(t, v)
    np.testing.assert_array_equal(actual, expected)


@pytest.mark.parametrize("seed", range(4))
def test_heading_equals_the_sample_loop(seed):
    rng = np.random.default_rng(seed)
    dx, dy = rng.normal(size=(2, 500))
    assert _acceleration._unwrap_heading(dx, dy).tobytes() == _heading_by_sample(dx, dy).tobytes()


def test_heading_on_exact_half_turns_and_standing_still():
    dx = np.array([1.0, -1, 1, -1, -1, 0, 0, 0, 1, -1, 1, 0, 0, -1, 1, 0])
    dy = np.array([0.0, 0, 0, -0.0, 0, 1, -1, 1, 0, -0.0, 0, 0, -0.0, 0, -0.0, -1])
    assert _acceleration._unwrap_heading(dx, dy).tobytes() == _heading_by_sample(dx, dy).tobytes()


def test_heading_rejects_nan_as_before():
    dx, dy = np.array([1.0, np.nan, 1.0]), np.zeros(3)
    with pytest.raises(ValueError, match="NaN"):
        _heading_by_sample(dx, dy)
    with pytest.raises(ValueError, match="NaN"):
        _acceleration._unwrap_heading(dx, dy)


# --- action bars ------------------------------------------------------------


def _bars_by_call(ax, y_pos, actions) -> None:
    previous_end = 0
    for _, action in actions.iterrows():
        ax.barh(
            [y_pos],
            action["DistanceDelta"],
            left=previous_end,
            color=telemetry._ACTION_COLORS[action["Action"]],
            height=0.8,
        )
        previous_end += action["DistanceDelta"]


@pytest.mark.parametrize("count", [0, 1, 2, 60])
def test_action_bars_equal_one_call_per_segment(count):
    rng = np.random.default_rng(count)
    names = list(telemetry._ACTION_COLORS)
    actions = pd.DataFrame(
        {
            "Action": [names[i] for i in rng.integers(0, 3, count)],
            "DistanceDelta": rng.uniform(0.1, 90, count),
        }
    )
    figures = []
    for draw in (_bars_by_call, telemetry._draw_action_bars):
        fig, ax = plt.subplots()
        for row in (0, 1):
            draw(ax, row, actions)
        figures.append((fig, ax))
    (expected_fig, expected), (fig, ax) = figures

    def rectangles(axes):
        return [
            (*map(float, p.get_bbox().extents), p.get_facecolor(), p.get_label())
            for p in axes.patches
        ]

    def containers(axes):
        return [
            (c.get_label(), axes.patches.index(c[0]), len(c), c.orientation, list(c.datavalues))
            for c in axes.containers
        ]

    assert rectangles(ax) == rectangles(expected)
    assert containers(ax) == containers(expected)
    assert ax.dataLim.extents.tolist() == expected.dataLim.extents.tolist()
    assert (ax.get_xlim(), ax.get_ylim()) == (expected.get_xlim(), expected.get_ylim())
    assert _pixels(fig) == _pixels(expected_fig)


# --- the label fit on bar_label annotations, and the save format -------------


@pytest.mark.parametrize("layout", [True, False])
@pytest.mark.parametrize("padding", [8, -330])
def test_bar_label_annotations_fit_as_with_draws(padding, layout):
    def figure():
        fig, ax = plt.subplots(figsize=(6, 4))
        labels = ax.bar_label(ax.barh(range(4), [90.0, 60.0, 30.0, 1.0]), padding=padding)
        fig.tight_layout()
        return fig, ax, labels

    fig, ax, labels = figure()
    _common.fit_labels_inside_xlim(ax, labels, layout=layout)
    _common.keep_bar_labels_inside_axes(ax, labels, padding=padding, layout=layout)
    _common.fit_labels_inside_xlim(ax, labels, layout=layout)
    expected_fig, expected_ax, expected = figure()
    _fit_with_draws(expected_ax, expected)
    if padding < 0:  # the former keep_bar_labels_inside_axes
        expected_fig.canvas.draw()
        left = expected_ax.get_window_extent().x0
        for label in expected:
            if label.get_window_extent().x0 < left:
                label.xyann = (20.0, 0.0)
                label.set_horizontalalignment("left")
    _fit_with_draws(expected_ax, expected)
    assert ax.get_xlim() == expected_ax.get_xlim()
    assert _pixels(fig) == _pixels(expected_fig)


@pytest.mark.parametrize("save_format", ["pdf", "svg", "ps"])
def test_the_save_format_does_not_change_the_label_fit(save_format):
    _, expected_ax, expected = _bar_figure([3.0, 2.0, 1.0])
    _common.fit_labels_inside_xlim(expected_ax, expected)
    with mpl.rc_context({"savefig.format": save_format}):
        fig, ax, labels = _bar_figure([3.0, 2.0, 1.0])
        dpi = fig.dpi
        _common.fit_labels_inside_xlim(ax, labels)
        assert fig.dpi == dpi
        assert mpl.rcParams["savefig.format"] == save_format
    assert ax.get_xlim() == expected_ax.get_xlim()


# --- team colors --------------------------------------------------------------


@pytest.mark.parametrize("dtype", ["object", "category"])
def test_team_lookup_equals_one_filter_per_driver(monkeypatch, dtype):
    laps = pd.DataFrame(
        {
            "Driver": ["VER", "VER", "LEC", "LEC", "HAM", "HAM", "VER"],
            "Team": [None, "Red Bull", "Ferrari", "Sauber", None, None, "Ferrari"],
        }
    ).astype(dtype)

    class _Sess:
        pass

    session = _Sess()
    session.laps = laps
    asked = []
    monkeypatch.setattr(
        "tif1.plotting.get_team_color", lambda team, _s: asked.append(team) or f"#{team}"
    )
    drivers = ["LEC", "VER", "HAM", "XXX"]
    expected = []
    for driver in drivers:
        team = laps["Team"][laps["Driver"] == driver].dropna()
        expected.append("#ffffff" if team.empty else f"#{team.iloc[0]}")
    assert performance._team_colors_for_drivers(session, drivers) == expected
    assert expected == ["#Ferrari", "#Red Bull", "#ffffff", "#ffffff"]
    assert asked == ["Ferrari", "Red Bull"]


def test_laps_without_a_team_column_get_the_fallback_color():
    class _Sess:
        laps = pd.DataFrame({"Driver": ["VER", "LEC"]})

    assert performance._team_colors_for_drivers(_Sess(), ["VER"]) == ["#ffffff"]
