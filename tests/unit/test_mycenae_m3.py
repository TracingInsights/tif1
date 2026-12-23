"""The lap time distribution and heatmap draw seaborn's figures without seaborn (Mycenae M3).

``lap_times._draw_distribution`` and ``lap_times._draw_heatmap`` make the
matplotlib calls that ``sns.violinplot`` + ``sns.swarmplot`` and ``sns.heatmap``
make for those charts. The tests draw both on the same frames and compare the
artists, the axis state and the rendered pixels, also after a resize (the
swarms are laid out at every draw).
"""

from __future__ import annotations

import hashlib
import sys
import warnings

import matplotlib as mpl

mpl.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pytest

from tif1.charts import _common, lap_times

sns = pytest.importorskip("seaborn")

ORDER = ["NOR", "VER", "LEC", "HAM"]
DRIVERS = {
    "NOR": "#ff8000",
    "VER": "#3671c6",
    "LEC": "#e8002d",
    "HAM": "#e8002d",
    "ALB": "#64c4ff",
}
COMPOUNDS = {
    "SOFT": "#da291c",
    "MEDIUM": "#ffd12e",
    "HARD": "#f0f0ec",
    "INTERMEDIATE": "#43b02a",
    "UNKNOWN": "#00ffff",
}


def _laps(n: int = 120, seed: int = 3) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    return pd.DataFrame(
        {
            "Driver": rng.choice(ORDER, n),
            "LapNumber": np.arange(n) // 4 + 1.0,
            "LapTime(s)": (94 + rng.gamma(2.0, 0.8, n)).round(3),
            "Compound": rng.choice(["SOFT", "MEDIUM", "HARD"], n),
        }
    )


def _gaps() -> pd.DataFrame:
    laps = _laps(80, seed=4)
    laps.loc[[2, 11], "LapTime(s)"] = np.nan
    laps.loc[[5, 7, 30], "Compound"] = None
    return laps


def _one_lap() -> pd.DataFrame:
    laps = _laps(60, seed=5)
    keep = (laps["Driver"] != "LEC") | (laps.index == laps.index[laps["Driver"] == "LEC"][0])
    return laps[keep].reset_index(drop=True)


def _constant() -> pd.DataFrame:
    laps = _laps(40, seed=6)
    laps.loc[laps["Driver"] == "VER", "LapTime(s)"] = 95.5
    return laps


def _missing_driver() -> pd.DataFrame:
    laps = _laps(60, seed=7)
    return laps[laps["Driver"] != "HAM"].reset_index(drop=True)


def _crowded() -> pd.DataFrame:
    laps = _laps(700, seed=8)
    laps["LapTime(s)"] = laps["LapTime(s)"].round(1)
    return laps


def _categorical() -> pd.DataFrame:
    # A session's laps: unused categories must not narrow the violins.
    laps = _one_lap()
    laps["Driver"] = pd.Categorical(laps["Driver"], categories=["ALB", *sorted(ORDER)])
    return laps.astype({"Compound": "category"})


# Frames the port draws itself, and frames it hands to seaborn.
PORTED = {
    "plain": _laps,
    "gaps": _gaps,
    "one_lap": _one_lap,
    "constant": _constant,
    "missing_driver": _missing_driver,
    "crowded": _crowded,
    "categorical": _categorical,
}
DELEGATED = {
    "empty": lambda: _laps().iloc[0:0],
    "wet": lambda: _laps().replace({"Compound": {"SOFT": "INTERMEDIATE"}}),
    "no_compound": lambda: _laps().assign(Compound=None),
    "no_color": lambda: _laps().replace({"Driver": {"HAM": "XXX"}}),
    "no_color_unused": lambda: _laps().assign(
        Driver=lambda f: pd.Categorical(f["Driver"], categories=[*ORDER, "XXX"])
    ),
}


def _hash(values) -> str:
    array = np.ma.filled(values, np.nan) if np.ma.isMaskedArray(values) else np.asarray(values)
    if array.dtype == object:
        return repr(array.tolist())
    return f"{array.dtype}{array.shape}" + hashlib.sha1(np.ascontiguousarray(array)).hexdigest()


def _artists(fig) -> list:
    return [
        {
            "children": [type(artist).__name__ for artist in ax.get_children()],
            "collections": [
                (
                    type(c).__name__,
                    type(c.get_offsets()).__name__,
                    _hash(c.get_offsets().round(9)),
                    # rounded: the last bits of a density depend on the platform's BLAS
                    [_hash(path.vertices.round(9) + 0.0) for path in c.get_paths()][:20],
                    _hash(c.get_facecolors()),
                    _hash(c.get_edgecolors()),
                    _hash(c.get_linewidths()),
                    None if c.get_array() is None else _hash(c.get_array()),
                    c.get_cmap().name,
                    c.get_clim(),
                    c.get_label(),
                    c.get_zorder(),
                )
                for c in ax.collections
            ],
            "lines": [
                (
                    _hash(line.get_xdata()),
                    _hash(line.get_ydata()),
                    mpl.colors.to_rgba(line.get_color()),
                    line.get_label(),
                    str(line.get_marker()),
                    float(line.get_markersize()),
                    float(line.get_linewidth()),
                    mpl.colors.to_rgba(line.get_markerfacecolor()),
                    mpl.colors.to_rgba(line.get_markeredgecolor()),
                    float(line.get_markeredgewidth()),
                    line.get_zorder(),
                )
                for line in ax.get_children()
                if isinstance(line, mpl.lines.Line2D)
            ],
            "labels": [
                (label.get_text(), label.get_visible())
                for label in (ax.xaxis.label, ax.yaxis.label)
            ],
            "ticks": [
                (t.get_text(), t.get_rotation(), t.get_va(), t.get_position())
                for t in ax.get_xticklabels() + ax.get_yticklabels()
            ],
            "limits": _hash(np.round([ax.get_xlim(), ax.get_ylim(), *ax.dataLim.get_points()], 9)),
            "autoscale": (ax.get_autoscalex_on(), ax.get_autoscaley_on()),
            "units": [type(axis.get_converter()).__name__ for axis in (ax.xaxis, ax.yaxis)],
            "spines": {side: spine.get_visible() for side, spine in ax.spines.items()},
            "legend": None
            if ax.get_legend() is None
            else (
                ax.get_legend().get_title().get_text(),
                [text.get_text() for text in ax.get_legend().get_texts()],
            ),
            "next_color": ax._get_patches_for_fill.get_next_color(),
        }
        for ax in fig.axes
    ]


def _digest(draw, figsize=(5, 3)) -> dict:
    """Digest the figure ``draw(ax)`` makes: as returned, drawn, and resized."""
    fig, ax = plt.subplots(figsize=figsize, dpi=60)
    try:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            draw(ax)
            record = {"returned": _artists(fig)}
            for size in (figsize, (4, 4)):
                fig.set_size_inches(size)
                fig.canvas.draw()
                pixels = hashlib.sha1(bytes(fig.canvas.buffer_rgba())).hexdigest()
                record[size] = (pixels, _artists(fig))
        # seaborn draws the figure once more, so compare which warnings, not how many.
        record["warnings"] = {str(w.message) for w in caught}
        return record
    finally:
        plt.close(fig)


def _differences(ours: dict, theirs: dict) -> list:
    """The differing parts of two digests, for a readable failure."""
    out = []
    for stage, mine in ours.items():
        other = theirs[stage]
        if stage == "warnings" or mine == other:
            continue
        artists = (mine, other) if stage == "returned" else (mine[1], other[1])
        for left, right in zip(*artists, strict=True):
            out += [(stage, k, v, right[k]) for k, v in left.items() if v != right[k]]
    return out


def _seaborn_distribution(laps: pd.DataFrame):
    def draw(ax):
        sns.violinplot(
            data=laps, x="Driver", y="LapTime(s)", hue="Driver", inner=None,
            density_norm="area", order=ORDER, palette=DRIVERS, legend=False, dodge=False, ax=ax,
        )  # fmt: skip
        lap_times._fade_violins(ax)
        sns.swarmplot(
            data=laps, x="Driver", y="LapTime(s)", order=ORDER, hue="Compound",
            palette=COMPOUNDS, hue_order=lap_times._COMPOUND_ORDER, linewidth=0, size=4, ax=ax,
        )  # fmt: skip

    return draw


def _tif1_distribution(laps: pd.DataFrame):
    def draw(ax):
        assert lap_times._draw_distribution(ax, laps, ORDER, DRIVERS, COMPOUNDS)

    return draw


@pytest.mark.parametrize("frame", sorted(PORTED))
def test_distribution_matches_seaborn(frame):
    laps = PORTED[frame]()
    ours = _digest(_tif1_distribution(laps.copy()))
    theirs = _digest(_seaborn_distribution(laps.copy()))
    assert not _differences(ours, theirs)
    assert ours == theirs  # and the pixels and warnings
    # 700 points on 4 drivers do not fit: the warning is part of the answer.
    assert any("cannot be placed" in text for text in ours["warnings"]) == (frame == "crowded")


def test_distribution_matches_seaborn_under_the_theme():
    from tif1 import plotting

    with mpl.rc_context():
        plotting.setup_mpl(mpl_timedelta_support=False, color_scheme="dark")
        laps = _laps()
        assert _digest(_tif1_distribution(laps)) == _digest(_seaborn_distribution(laps))


@pytest.mark.parametrize("frame", sorted(DELEGATED))
def test_distribution_leaves_other_frames_to_seaborn(frame):
    fig, ax = plt.subplots()
    before = _artists(fig)
    assert not lap_times._draw_distribution(ax, DELEGATED[frame](), ORDER, DRIVERS, COMPOUNDS)
    assert _artists(fig)[0]["children"] == before[0]["children"]
    plt.close(fig)


@pytest.mark.parametrize("n", [2, 3, 17, 57])
def test_violin_outline_matches_scipy(n):
    stats = pytest.importorskip("scipy.stats")
    times = (90 + np.random.default_rng(n).gamma(2.0, 1.0, n)).round(3)
    support, density = lap_times._violin_outline(times)
    kde = stats.gaussian_kde(times, bw_method="scott", weights=np.ones(n))
    reach = 2 * np.sqrt(kde.covariance.squeeze())
    expected = np.linspace(times.min() - reach, times.max() + reach, 100)
    # The last bits depend on the platform's BLAS and compiler.
    np.testing.assert_allclose(support, expected, rtol=1e-14)
    np.testing.assert_allclose(density, kde(expected), rtol=1e-12)


def test_violin_outline_of_a_singular_sample():
    assert lap_times._violin_outline(np.array([91.0])) is None
    assert lap_times._violin_outline(np.array([91.5, 91.5, 91.5])) is None


def _matrix(rows: int = 12, laps: int = 40) -> pd.DataFrame:
    rng = np.random.default_rng(rows)
    values = 94 + rng.gamma(2.0, 1.0, (rows, laps))
    values[rng.random((rows, laps)) < 0.1] = np.nan
    return pd.DataFrame(
        values,
        index=pd.Index([f"D{i:02d}" for i in range(rows)], name="Driver"),
        columns=pd.Index(np.arange(1.0, laps + 1), name="LapNumber"),
    )


HEATMAPS = {
    "plain": (_matrix(), {}),
    "every_label": (_matrix(), {"xticklabels": 1}),
    "bool_labels": (_matrix(), {"xticklabels": True}),
    "no_labels": (_matrix(), {"xticklabels": 0}),
    "listed_labels": (_matrix(), {"xticklabels": [1, 2, 3]}),
    "one_cell": (_matrix(1, 1), {}),
    "many_rows": (_matrix(60, 10), {}),
    "colormap_object": (_matrix(), {"cmap": mpl.colormaps["viridis"]}),
    "seaborn_colormap": (_matrix(), {"cmap": "rocket"}),
    # left to seaborn
    "auto_labels": (_matrix(), {"xticklabels": "auto"}),
    "default_colormap": (_matrix(), {"cmap": None}),
    "listed_colormap": (_matrix(), {"cmap": ["red", "green", "blue"]}),
}


@pytest.mark.parametrize("case", sorted(HEATMAPS))
def test_heatmap_matches_seaborn(case):
    data, options = HEATMAPS[case]
    kwargs = {
        "cmap": "RdYlGn_r", "vmin": 94.0, "vmax": 98.0, "linecolor": "#222222", "xticklabels": 5,
    } | options  # fmt: skip

    def seaborn(ax):
        cbar_kws = {"label": "Lap Time (seconds)", "aspect": 40}
        sns.heatmap(data, cbar_kws=cbar_kws, linewidths=0.5, ax=ax, **kwargs)
        ax.set(xlabel="", ylabel="")

    def tif1(ax):
        lap_times._draw_heatmap(ax, data, **kwargs)
        ax.set(xlabel="", ylabel="")  # the chart sets its own labels

    assert _digest(tif1) == _digest(seaborn)


def test_heatmap_rejects_an_unknown_colormap_like_matplotlib():
    _, ax = plt.subplots()
    with pytest.raises(KeyError, match="nope"):
        lap_times._draw_heatmap(
            ax, _matrix(), cmap="nope", vmin=1, vmax=2, linecolor="k", xticklabels=5
        )
    plt.close("all")


class _Session:
    """The part of a session the two charts read."""

    def __init__(self) -> None:
        self.laps = _laps().rename(columns={"LapTime(s)": "LapTime"})
        self.laps["LapTime"] = pd.to_timedelta(self.laps["LapTime"], unit="s")
        self.event = pd.Series({"EventName": "Italian Grand Prix"})
        self.event.year = 2025


@pytest.mark.parametrize("chart", ["plot_laptimes_distribution", "plot_laptime_heatmap"])
def test_charts_do_not_import_seaborn(chart, monkeypatch):
    session = _Session()
    monkeypatch.setattr(_common, "load_session", lambda *_args, **_kwargs: session)
    monkeypatch.setattr(_common, "finishing_order", lambda *_args: ORDER)
    monkeypatch.setattr(lap_times, "_driver_colors", lambda _: DRIVERS)
    monkeypatch.setattr(lap_times, "_compound_mapping", lambda _: COMPOUNDS)
    # A None entry makes ``import seaborn`` raise ImportError.
    monkeypatch.setitem(sys.modules, "seaborn", None)
    with mpl.rc_context(), warnings.catch_warnings():
        warnings.simplefilter("ignore")
        fig, ax = getattr(lap_times, chart)(2025, "Italian Grand Prix", "R", color_scheme=None)
    assert len(ax.collections) == (8 if chart == "plot_laptimes_distribution" else 1)
    assert not any(spine.get_visible() for spine in ax.spines.values())
    plt.close(fig)


@pytest.mark.parametrize("save_format", ["pdf", "svg", "ps"])
@pytest.mark.parametrize("chart", ["distribution", "heatmap"])
def test_the_save_format_does_not_change_the_figure(chart, save_format):
    """matplotlib lays a figure out with the save format's renderer, at 72 dpi."""

    def digest():
        fig, ax = plt.subplots()
        if chart == "distribution":
            assert lap_times._draw_distribution(ax, _laps(), ORDER, DRIVERS, COMPOUNDS)
        else:
            lap_times._draw_heatmap(
                ax, _matrix(), cmap="RdYlGn_r", vmin=94, vmax=98, linecolor="k", xticklabels=5
            )
        result = fig.dpi, _artists(fig)
        plt.close(fig)
        return result

    expected = digest()
    with mpl.rc_context({"savefig.format": save_format}):
        assert digest() == expected
        assert mpl.rcParams["savefig.format"] == save_format


def test_a_real_sessions_categories_take_the_port(monkeypatch):
    """A session's Driver and Compound columns are categorical."""
    session = _Session()
    for column in ("Driver", "Compound"):
        session.laps[column] = session.laps[column].astype("category")
    monkeypatch.setattr(_common, "load_session", lambda *_args, **_kwargs: session)
    monkeypatch.setattr(_common, "finishing_order", lambda *_args: ORDER)
    monkeypatch.setattr(lap_times, "_driver_colors", lambda _: DRIVERS)
    monkeypatch.setattr(lap_times, "_compound_mapping", lambda _: COMPOUNDS)
    drawn = []
    draw = lap_times._draw_distribution
    monkeypatch.setattr(
        lap_times, "_draw_distribution", lambda *a: drawn.append(draw(*a)) or drawn[-1]
    )
    with mpl.rc_context(), warnings.catch_warnings():
        warnings.simplefilter("ignore")
        fig, ax = lap_times.plot_laptimes_distribution(2025, "Italian Grand Prix", "R")
    assert drawn == [True]
    assert len(ax.collections) == 8
    plt.close(fig)


RAIN = {
    "wet": {"SOFT": "INTERMEDIATE", "HARD": "WET"},
    "season_2018": {"SOFT": "HYPERSOFT", "HARD": "SUPERSOFT"},
    "no_color": {"SOFT": "TEST-UNKNOWN", "HARD": "SOMETHING"},
}


@pytest.mark.parametrize("laps", sorted(RAIN))
def test_other_compounds_match_seaborn(laps):
    frame = _laps().replace({"Compound": RAIN[laps]})
    order, palette = lap_times._compound_levels(frame, {**COMPOUNDS, "WET": "#0067ad"})
    assert set(frame["Compound"]) | set(lap_times._COMPOUND_ORDER) == set(order)

    def seaborn(ax):
        sns.violinplot(
            data=frame, x="Driver", y="LapTime(s)", hue="Driver", inner=None,
            density_norm="area", order=ORDER, palette=DRIVERS, legend=False, dodge=False, ax=ax,
        )  # fmt: skip
        lap_times._fade_violins(ax)
        sns.swarmplot(
            data=frame, x="Driver", y="LapTime(s)", order=ORDER, hue="Compound",
            palette=palette, hue_order=order, linewidth=0, size=4, ax=ax,
        )  # fmt: skip

    def tif1(ax):
        assert lap_times._draw_distribution(ax, frame, ORDER, DRIVERS, palette, order)

    ours, theirs = _digest(tif1), _digest(seaborn)
    assert not _differences(ours, theirs)
    assert ours == theirs


@pytest.mark.parametrize("compound", ["INTERMEDIATE", "WET", "UNKNOWN", "SOMETHING", None])
@pytest.mark.parametrize("dtype", ["object", "category"])
def test_the_distribution_draws_every_compound(monkeypatch, compound, dtype):
    """A race with rain raised ``ValueError: 'INTERMEDIATE' is not in list``."""
    session = _Session()
    laps = session.laps
    if compound is None:
        laps["Compound"] = None  # a season without compounds
    else:
        laps.loc[laps["LapNumber"] < 5, "Compound"] = compound
    laps["Compound"] = laps["Compound"].astype(dtype)
    monkeypatch.setattr(_common, "load_session", lambda *_args, **_kwargs: session)
    monkeypatch.setattr(_common, "finishing_order", lambda *_args: ORDER)
    monkeypatch.setattr(lap_times, "_driver_colors", lambda _: DRIVERS)
    with mpl.rc_context(), warnings.catch_warnings():
        warnings.simplefilter("ignore")
        fig, ax = lap_times.plot_laptimes_distribution(2025, "Italian Grand Prix", "R")
        fig.canvas.draw()
    legend = ax.get_legend()
    names = [] if legend is None else [text.get_text() for text in legend.get_texts()]
    if compound is not None:
        assert set(names) == {"SOFT", "MEDIUM", "HARD", compound}
    plt.close(fig)


@pytest.mark.parametrize("frame", ["plain", "categorical"])
def test_violins_are_centered_full_width_and_see_through(frame):
    """A session's violins were 1/20 as wide as intended and beside the dots."""
    fig, ax = plt.subplots()
    assert lap_times._draw_distribution(ax, PORTED[frame](), ORDER, DRIVERS, COMPOUNDS)
    violins = [c for c in ax.collections if type(c).__name__ == "FillBetweenPolyCollection"]
    # the last driver of "categorical" has one lap: a line instead of a violin
    assert len(violins) == len(ORDER) - (frame == "categorical")
    positions = [round(np.mean(v.get_paths()[0].get_extents().intervalx)) for v in violins]
    assert len(set(positions)) == len(violins)
    for position, violin in zip(positions, violins, strict=True):
        x = violin.get_paths()[0].vertices[:, 0]
        assert (x.min(), x.max()) == pytest.approx((position - 0.4, position + 0.4))
        assert violin.get_facecolor()[0, 3] == lap_times._VIOLIN_ALPHA < 1
        assert violin.get_edgecolor()[0, 3] == 1
    dots = [c for c in ax.collections if c not in violins]
    assert all((c.get_facecolor()[:, 3] == 1).all() for c in dots)
    assert min(c.get_zorder() for c in dots) > max(c.get_zorder() for c in violins)
    plt.close(fig)
